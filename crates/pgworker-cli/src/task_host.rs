//! Runs tasks written in TypeScript or JavaScript: a [`TaskHost`] starts Node.js or Bun on the
//! embedded `task_host.js`, which loads the task directory, and hands it the jobs to run.
//!
//! Every task shares that one process. If a task brings it down, the jobs it was running fail (and
//! are retried like after any other error), and the next job starts a new process.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use pgworker::{Job, JobKeyMode, JobSpec, TaskList, TaskResult, WorkerUtils};
use rand::RngExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const SCRIPT: &str = include_str!("task_host.js");

/// How many times a job tries to replace a process that stopped, before failing.
const RESTART_ATTEMPTS: u32 = 4;
/// How long the process gets to exit by itself once the worker is done with it.
const EXIT_TIMEOUT: Duration = Duration::from_secs(2);

/// A message from the process.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Message {
    Ready { tasks: Vec<String> },
    LoadFailed { error: String },
    Done { call: u64, error: Option<String> },
    AddJob { request: u64, job: NewJob },
}

/// What a task passes to `addJob`, with the option names of graphile-worker's `TaskSpec`. Kept as
/// JSON at first, so that a mistake in it is reported to the task.
type NewJob = Value;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NewJobSpec {
    identifier: String,
    payload: Value,
    queue_name: Option<String>,
    run_at: Option<DateTime<Utc>>,
    max_attempts: Option<i16>,
    job_key: Option<String>,
    job_key_mode: Option<String>,
    priority: Option<i16>,
    flags: Option<Vec<String>>,
}

impl TryFrom<NewJobSpec> for JobSpec {
    type Error = String;

    fn try_from(job: NewJobSpec) -> Result<Self, String> {
        let job_key_mode = match job.job_key_mode {
            Some(mode) => JobKeyMode::parse(&mode)
                .ok_or_else(|| pgworker::WorkerError::InvalidJobKeyMode(mode).to_string())?,
            None => JobKeyMode::default(),
        };
        Ok(Self {
            identifier: job.identifier,
            payload: job.payload,
            queue_name: job.queue_name,
            run_at: job.run_at,
            max_attempts: job.max_attempts,
            job_key: job.job_key,
            priority: job.priority,
            flags: job.flags,
            job_key_mode,
        })
    }
}

/// A job as the tasks see it. The id is a string, as in graphile-worker: it may not fit a number.
fn job_to_json(job: &Job) -> Value {
    json!({
        "id": job.id.to_string(),
        "task_identifier": job.task_identifier,
        "payload": job.payload,
        "queue_name": job.queue_name,
        "run_at": job.run_at,
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "last_error": job.last_error,
        "created_at": job.created_at,
        "key": job.key,
        "priority": job.priority,
        "flags": job.flags,
    })
}

/// A directory of tasks and the process running them.
pub struct TaskHost {
    runtime: String,
    directory: PathBuf,
    /// The tasks found when starting.
    identifiers: Vec<String>,
    utils: Arc<WorkerUtils>,
    process: tokio::sync::Mutex<Process>,
}

impl TaskHost {
    /// Starts `runtime` (a name to look up in `PATH`, or a path) and loads the tasks of
    /// `directory`.
    pub async fn start(
        runtime: String,
        directory: &Path,
        utils: WorkerUtils,
    ) -> Result<Arc<Self>, String> {
        let directory = std::path::absolute(directory)
            .map_err(|e| format!("invalid task directory '{}': {e}", directory.display()))?;
        if !directory.is_dir() {
            return Err(format!(
                "the task directory '{}' does not exist",
                directory.display()
            ));
        }
        let utils = Arc::new(utils);
        let (process, identifiers) =
            Process::start(&runtime, &directory, Arc::clone(&utils)).await?;
        Ok(Arc::new(Self {
            runtime,
            directory,
            identifiers,
            utils,
            process: tokio::sync::Mutex::new(process),
        }))
    }

    pub fn identifiers(&self) -> &[String] {
        &self.identifiers
    }

    /// A [`TaskList`] that runs every task in this host.
    pub fn task_list(self: &Arc<Self>) -> TaskList {
        self.identifiers
            .iter()
            .fold(TaskList::new(), |tasks, identifier| {
                let host = Arc::clone(self);
                tasks.task(identifier, move |job| {
                    let host = Arc::clone(&host);
                    async move { host.run(&job).await }
                })
            })
    }

    async fn run(&self, job: &Job) -> TaskResult {
        let mut attempt = 0;
        let outcome = loop {
            match self.dispatch(job).await {
                Ok(outcome) => break outcome,
                Err(e) if attempt == RESTART_ATTEMPTS => return Err(e),
                Err(e) => tracing::error!("failed to restart {}: {e}; retrying", self.runtime),
            }
            tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
            attempt += 1;
        };
        // The sender is only dropped without an answer when the process is gone.
        outcome.await.unwrap_or_else(|_| {
            Err(format!(
                "the {} process running this task exited",
                self.runtime
            ))
        })
    }

    /// Hands `job` to the process, after replacing it if it has stopped.
    async fn dispatch(&self, job: &Job) -> Result<oneshot::Receiver<TaskResult>, String> {
        let mut process = self.process.lock().await;
        if let Some(outcome) = process.link.run(job) {
            return Ok(outcome);
        }
        let utils = Arc::clone(&self.utils);
        (*process, _) = Process::start(&self.runtime, &self.directory, utils).await?;
        process
            .link
            .run(job)
            .ok_or_else(|| format!("{} exited right after starting", self.runtime))
    }

    /// Stops the process. Only call it once no job is running.
    pub async fn stop(&self) {
        let mut process = self.process.lock().await;
        process.link.close();
        if tokio::time::timeout(EXIT_TIMEOUT, &mut process.reader)
            .await
            .is_err()
        {
            // Drops the child, which kills it.
            process.reader.abort();
        }
    }
}

struct Process {
    link: Arc<Link>,
    /// Owns the child, and ends after it.
    reader: JoinHandle<()>,
}

/// The way to a process, emptied once it cannot take jobs any more.
struct Link(Mutex<Option<OpenLink>>);

struct OpenLink {
    outgoing: mpsc::UnboundedSender<Value>,
    last_call: u64,
    calls: HashMap<u64, oneshot::Sender<TaskResult>>,
}

impl Link {
    fn with<T>(&self, f: impl FnOnce(&mut OpenLink) -> T) -> Option<T> {
        let mut link = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        link.as_mut().map(f)
    }

    /// Returns `None`, without having started the job, if the process is gone.
    fn run(&self, job: &Job) -> Option<oneshot::Receiver<TaskResult>> {
        self.with(|link| {
            link.last_call += 1;
            let call = link.last_call;
            let message = json!({ "type": "run", "call": call, "job": job_to_json(job) });
            link.outgoing.send(message).ok()?;
            let (sender, receiver) = oneshot::channel();
            link.calls.insert(call, sender);
            Some(receiver)
        })?
    }

    fn finish(&self, call: u64, result: TaskResult) {
        if let Some(Some(sender)) = self.with(|link| link.calls.remove(&call)) {
            // Nobody listens any more if a forceful shutdown interrupted the job.
            let _ = sender.send(result);
        }
    }

    fn close(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

impl Process {
    async fn start(
        runtime: &str,
        directory: &Path,
        utils: Arc<WorkerUtils>,
    ) -> Result<(Self, Vec<String>), String> {
        let failed = |e: std::io::Error| format!("failed to set up the task process: {e}");
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.map_err(failed)?;
        // Any local process can connect to the port, so ours proves itself with a secret.
        let token = format!("{:032x}", rand::rng().random::<u128>());
        let settings = json!({
            "port": listener.local_addr().map_err(failed)?.port(),
            "token": token,
            "directory": directory,
        });
        let mut child = Command::new(runtime)
            .args(["-e", SCRIPT])
            .env("PGWORKER_TASK_HOST", settings.to_string())
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                format!("failed to start '{runtime}', needed to run the task directory: {e}")
            })?;

        let connected = async {
            let (mut lines, stream) = accept(&listener, &token).await.map_err(failed)?;
            match next_message(&mut lines).await {
                Some(Message::Ready { tasks }) => Ok(Some((lines, stream, tasks))),
                Some(Message::LoadFailed { error }) => Err(error),
                _ => Ok(None),
            }
        };
        let connected = tokio::select! {
            connected = connected => connected?,
            _ = child.wait() => None,
        };
        let Some((lines, mut stream, tasks)) = connected else {
            let status = child.wait().await.map_err(failed)?;
            return Err(format!(
                "{runtime} stopped while loading the tasks ({status})"
            ));
        };

        let (outgoing, mut messages) = mpsc::unbounded_channel::<Value>();
        tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if stream
                    .write_all(format!("{message}\n").as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
            // Dropping the stream closes the connection, which tells the process to exit.
        });

        let link = Arc::new(Link(Mutex::new(Some(OpenLink {
            outgoing,
            last_call: 0,
            calls: HashMap::new(),
        }))));
        let reader = tokio::spawn(read(
            lines,
            child,
            Arc::clone(&link),
            utils,
            runtime.to_string(),
        ));
        Ok((Self { link, reader }, tasks))
    }
}

type Incoming = Lines<BufReader<OwnedReadHalf>>;

/// Waits for the connection that starts with `token`, ignoring any other.
async fn accept(
    listener: &TcpListener,
    token: &str,
) -> std::io::Result<(Incoming, tokio::net::tcp::OwnedWriteHalf)> {
    loop {
        let (stream, _) = listener.accept().await?;
        if let Ok(Some(connection)) =
            tokio::time::timeout(Duration::from_secs(5), authenticate(stream, token)).await
        {
            return Ok(connection);
        }
    }
}

async fn authenticate(
    stream: TcpStream,
    token: &str,
) -> Option<(Incoming, tokio::net::tcp::OwnedWriteHalf)> {
    stream.set_nodelay(true).ok()?;
    let (read, write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    let hello: Value = serde_json::from_str(&lines.next_line().await.ok()??).ok()?;
    (hello["token"] == token).then_some((lines, write))
}

/// `None` once the connection is closed.
async fn next_message(lines: &mut Incoming) -> Option<Message> {
    let line = lines.next_line().await.ok()??;
    serde_json::from_str(&line)
        .inspect_err(|e| tracing::error!("unexpected message from the task process: {e}"))
        .ok()
}

/// Handles what the process sends until it exits.
async fn read(
    mut lines: Incoming,
    mut child: Child,
    link: Arc<Link>,
    utils: Arc<WorkerUtils>,
    runtime: String,
) {
    while let Some(message) = next_message(&mut lines).await {
        match message {
            Message::Done { call, error } => link.finish(call, error.map_or(Ok(()), Err)),
            Message::AddJob { request, job } => {
                let (link, utils) = (Arc::clone(&link), Arc::clone(&utils));
                tokio::spawn(async move {
                    let answer = match add_job(&utils, job).await {
                        Ok(job) => {
                            json!({ "type": "job_added", "request": request, "job": job_to_json(&job) })
                        }
                        Err(error) => {
                            json!({ "type": "job_added", "request": request, "error": error })
                        }
                    };
                    link.with(|link| link.outgoing.send(answer));
                });
            }
            Message::Ready { .. } | Message::LoadFailed { .. } => {}
        }
    }

    // Still open means that this is not our doing. Closing drops the senders of the running jobs,
    // which fails them.
    let unexpected = link.with(|_| ()).is_some();
    link.close();
    let status = child.wait().await;
    if unexpected {
        let status = status.map_or_else(|e| e.to_string(), |status| status.to_string());
        tracing::error!("the {runtime} process running the tasks exited unexpectedly ({status})");
    }
}

async fn add_job(utils: &WorkerUtils, job: NewJob) -> Result<Job, String> {
    let job: NewJobSpec =
        serde_json::from_value(job).map_err(|e| format!("invalid arguments for addJob: {e}"))?;
    utils
        .add_job(&job.try_into()?)
        .await
        .map_err(|e| e.to_string())
}
