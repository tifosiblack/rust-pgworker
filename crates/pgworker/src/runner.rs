//! The main entry points: [`run`] (long-running), [`run_once`] (drain and exit), and the
//! [`Runner`] handle `run` returns. See `PLAN.md` §8.

use chrono::Utc;
use pgworker_db::FailedJobSpec;
use pgworker_runtime::{RuntimeOptions, TaskList, WorkerEvent, WorkerPool};
use pgworker_types::{Job, JobSpec, WorkerError};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::WorkerOptions;
use crate::connection::{build_pool, connect, parse_config};

/// The `CronRunner` background task and the means to stop it, kept separate from the worker
/// pool's own shutdown signal so cron can be started independently of whether a crontab was
/// actually provided.
struct CronHandle {
    shutdown_tx: watch::Sender<bool>,
    join: JoinHandle<()>,
}

/// A running worker, returned by [`run`]. Equivalent to graphile-worker's `Runner` object
/// (`.stop()`, `.addJob()`, `.events`, `.promise`).
pub struct Runner {
    pool: Option<WorkerPool>,
    cron: Option<CronHandle>,
    admin_pool: deadpool_postgres::Pool,
    schema: String,
}

impl Runner {
    /// Subscribes to the pool's event stream (see `PLAN.md` §10). Panics if called after
    /// [`Runner::stop`]/[`Runner::wait`] (which consume the runner).
    pub fn events(&self) -> broadcast::Receiver<WorkerEvent> {
        self.pool
            .as_ref()
            .expect("Runner::events called after shutdown")
            .events()
    }

    /// Adds a job using a small dedicated connection pool (separate from the worker pool's own
    /// polling connections), matching graphile-worker's `runner.addJob()`.
    pub async fn add_job(&self, spec: &JobSpec) -> Result<Job, WorkerError> {
        let client = self
            .admin_pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::add_job(&client, &self.schema, spec).await
    }

    /// Stops claiming new jobs, waits for in-flight jobs (up to the configured graceful-shutdown
    /// timeout) and for the cron loop (if any) to notice and exit, then returns.
    pub async fn stop(self) {
        self.stop_unless(std::future::pending()).await;
    }

    /// [`Runner::stop`], cut short by a forceful shutdown if `escalate` completes first.
    async fn stop_unless(mut self, escalate: impl Future<Output = ()>) {
        if let Some(cron) = self.cron.take() {
            let _ = cron.shutdown_tx.send(true);
            let _ = cron.join.await;
        }
        if let Some(pool) = self.pool.take() {
            pool.graceful_shutdown_unless(escalate).await;
        }
    }

    /// Blocks until the process is asked to exit, by Ctrl-C (SIGINT) or, on Unix, SIGTERM (what
    /// `docker stop`, Kubernetes and systemd send), then performs a graceful [`Runner::stop`]. A
    /// second signal cuts that short: in-flight jobs are returned to the queue uncounted.
    ///
    /// Equivalent to graphile-worker's `runner.promise` in the common "run until the process is
    /// asked to exit" usage pattern.
    pub async fn wait(self) {
        match ShutdownSignals::listen() {
            Ok(mut signals) => {
                signals.recv().await;
                self.stop_unless(signals.recv()).await;
            }
            Err(e) => {
                tracing::warn!("failed to listen for shutdown signals: {e}; stopping immediately");
                self.stop().await;
            }
        }
    }
}

/// The signals asking the process to exit. Listening starts in [`ShutdownSignals::listen`] and
/// lasts across calls to [`ShutdownSignals::recv`], so no signal is missed between two of them.
struct ShutdownSignals {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(windows)]
    ctrl_c: tokio::signal::windows::CtrlC,
}

impl ShutdownSignals {
    #[cfg(unix)]
    fn listen() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    #[cfg(windows)]
    fn listen() -> std::io::Result<Self> {
        Ok(Self {
            ctrl_c: tokio::signal::windows::ctrl_c()?,
        })
    }

    #[cfg(unix)]
    async fn recv(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }

    #[cfg(windows)]
    async fn recv(&mut self) {
        self.ctrl_c.recv().await;
    }
}

/// Starts migrations, the worker pool, and (if configured) cron scheduling, returning a
/// [`Runner`] handle immediately — equivalent to graphile-worker's `run()`.
pub async fn run(options: WorkerOptions) -> Result<Runner, WorkerError> {
    let pg_config = parse_config(&options.connection_string)?;
    // Everything that can fail comes before the worker pool starts: returning an error once it
    // is running would leave it processing jobs with no handle to stop it.
    let cron_runner = match &options.crontab {
        Some(crontab_text) => Some(pgworker_cron::CronRunner::new(
            options.schema.clone(),
            pgworker_cron::parse_crontab(crontab_text)?,
        )?),
        None => None,
    };

    let mut migrate_client = connect(&pg_config).await?;
    pgworker_migrate::run_migrations(&mut migrate_client, &options.schema).await?;
    drop(migrate_client);

    let cron = match cron_runner {
        Some(cron_runner) => Some((cron_runner, connect(&pg_config).await?)),
        None => None,
    };
    let admin_pool = build_pool(pg_config.clone(), 2)?;

    let runtime_options: RuntimeOptions = (&options).into();
    let pool = WorkerPool::spawn(pg_config, options.tasks, runtime_options).await?;
    let cron = cron.map(|(cron_runner, client)| start_cron(cron_runner, client));

    Ok(Runner {
        pool: Some(pool),
        cron,
        admin_pool,
        schema: options.schema,
    })
}

fn start_cron(
    cron_runner: pgworker_cron::CronRunner,
    client: tokio_postgres::Client,
) -> CronHandle {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let join = tokio::spawn(async move {
        cron_runner.run(&client, shutdown_rx).await;
    });
    CronHandle { shutdown_tx, join }
}

/// Runs every currently-available job to completion, then returns — equivalent to
/// graphile-worker's `runOnce()`.
///
/// Unlike [`run`], this does not start the `LISTEN` wake-up connection or the stale-lock sweep
/// (there is no point waiting for notifications about jobs scheduled for a process that is about
/// to exit); `concurrency` slots each loop claiming and running one job at a time until a claim
/// finds nothing, so distinct slots never duplicate work (the same `SELECT ... FOR UPDATE SKIP
/// LOCKED` claim used by [`run`]'s pool), but a job inserted *after* every slot has already seen
/// an empty claim will not be picked up — matching upstream's "run whatever is currently
/// available" semantics.
pub async fn run_once(options: WorkerOptions) -> Result<(), WorkerError> {
    if options.tasks.is_empty() {
        return Err(WorkerError::Config(
            "no runnable tasks: TaskList must not be empty".to_string(),
        ));
    }

    let pg_config = parse_config(&options.connection_string)?;
    let mut client = connect(&pg_config).await?;
    pgworker_migrate::run_migrations(&mut client, &options.schema).await?;

    let identifiers = options.tasks.identifiers();
    let task_ids: Vec<i32> = pgworker_db::register_tasks(&client, &options.schema, &identifiers)
        .await?
        .into_keys()
        .collect();

    if let Some(crontab_text) = &options.crontab {
        let items = pgworker_cron::parse_crontab(crontab_text)?;
        pgworker_cron::register_and_backfill(&client, &options.schema, &items, Utc::now()).await?;
    }
    drop(client);

    let concurrency = options.concurrency.max(1);
    let pool = pgworker_db::job_pool(pg_config, concurrency as usize)?;
    let mut handles = Vec::with_capacity(concurrency as usize);
    for _ in 0..concurrency {
        let pool = pool.clone();
        let schema = options.schema.clone();
        let tasks = options.tasks.clone();
        let task_ids = task_ids.clone();
        let forbidden_flags = options.forbidden_flags.clone();
        handles.push(tokio::spawn(async move {
            drain_until_empty(pool, schema, tasks, task_ids, forbidden_flags).await
        }));
    }

    for handle in handles {
        handle
            .await
            .map_err(|e| WorkerError::Config(format!("worker task panicked: {e}")))??;
    }
    Ok(())
}

async fn drain_until_empty(
    pool: deadpool_postgres::Pool,
    schema: String,
    tasks: TaskList,
    task_ids: Vec<i32>,
    forbidden_flags: pgworker_runtime::ForbiddenFlags,
) -> Result<(), WorkerError> {
    use rand::RngExt;

    let worker_id = format!("worker-{:016x}", rand::rng().random::<u64>());
    loop {
        let client = pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        let flags = forbidden_flags.resolve().await;
        let mut jobs =
            pgworker_db::fetch_jobs(&client, &schema, &worker_id, &task_ids, 1, &flags).await?;
        let Some(job) = jobs.pop() else {
            return Ok(());
        };

        let Some(handler) = tasks.get(&job.task_identifier).cloned() else {
            // Shouldn't happen: fetch_jobs filters on task_ids built from this same TaskList.
            pgworker_db::fail_jobs(
                &client,
                &schema,
                &worker_id,
                &[FailedJobSpec {
                    job_id: job.id,
                    attempts: job.attempts,
                    message: format!("no handler registered for task '{}'", job.task_identifier),
                    replacement_payload: None,
                }],
            )
            .await?;
            continue;
        };

        let job_id = job.id;
        let attempts = job.attempts;
        let in_queue = job.queue_name.is_some();
        match handler(job).await {
            Ok(()) if !in_queue => {
                pgworker_db::complete_unqueued_job(&client, &schema, job_id).await?;
            }
            Ok(()) => {
                pgworker_db::batch_complete_jobs(&client, &schema, &worker_id, &[job_id]).await?;
            }
            Err(message) => {
                pgworker_db::fail_jobs(
                    &client,
                    &schema,
                    &worker_id,
                    &[FailedJobSpec {
                        job_id,
                        attempts,
                        message,
                        replacement_payload: None,
                    }],
                )
                .await?;
            }
        }
    }
}
