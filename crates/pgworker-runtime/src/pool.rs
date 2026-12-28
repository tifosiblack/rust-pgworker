//! The worker pool: `concurrency` polling slots, a dedicated `LISTEN` connection that wakes idle
//! slots immediately on `jobs:insert`/`<schema>:migration`, a periodic stale-lock sweep, and
//! graceful/forceful shutdown. See `PLAN.md` §6.

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::{Object, Pool};
use futures_util::StreamExt;
use pgworker_db::FailedJobSpec;
use pgworker_types::{Job, WorkerError};
use rand::RngExt;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_postgres::{AsyncMessage, NoTls};

use crate::completion::{self, CompletedJob, Completer};
use crate::events::{WorkerEvent, WorkerEvents};
use crate::forbidden_flags::ForbiddenFlags;
use crate::local_queue::{LocalQueue, LocalQueueOptions};
use crate::task::TaskList;

/// Configuration for a running worker pool.
#[derive(Debug, Clone)]
pub struct RuntimeOptions {
    pub schema: String,
    /// Number of polling slots running concurrently, each processing at most one job at a time
    /// (graphile-worker's `concurrentJobs`).
    pub concurrency: u32,
    /// How long an idle slot waits before polling again if no `LISTEN` wake-up arrives first.
    pub poll_interval: Duration,
    pub forbidden_flags: ForbiddenFlags,
    /// When set, enables the local-queue performance feature (see `crate::local_queue`): a
    /// single shared batch fetch claims `size` jobs at once and hands them out to idle slots
    /// from memory, instead of every slot claiming one job at a time directly from Postgres.
    /// `None` (the default) disables it, matching upstream's opt-in behaviour.
    pub local_queue: Option<LocalQueueOptions>,
    /// How long to wait after a job succeeds for others to complete along with it, in one query
    /// (graphile-worker's `completeJobBatchDelay`). Slots go on to their next job meanwhile. Zero
    /// still groups the jobs that finish while the previous query runs. `None` (the default)
    /// completes each job with its own query, before its slot takes another one.
    pub complete_job_batch_delay: Option<Duration>,
    /// How long [`WorkerPool::graceful_shutdown`] waits for in-flight jobs to finish before
    /// escalating to a forceful shutdown. Matches upstream's `gracefulShutdownAbortTimeout`
    /// (default 5s).
    pub graceful_shutdown_timeout: Duration,
    /// Lower/upper bounds for the jittered stale-lock sweep interval. Matches upstream's
    /// `minResetLockedInterval`/`maxResetLockedInterval` (defaults 8/10 minutes).
    pub stale_lock_min_interval: Duration,
    pub stale_lock_max_interval: Duration,
    /// Maximum number of pooled connections (should be at least `concurrency + 1` to leave room
    /// for the stale-lock sweep; the dedicated `LISTEN` connection is outside this pool).
    pub max_pool_size: usize,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            schema: pgworker_types::DEFAULT_SCHEMA.to_string(),
            concurrency: 1,
            poll_interval: Duration::from_millis(2000),
            forbidden_flags: ForbiddenFlags::default(),
            local_queue: None,
            complete_job_batch_delay: None,
            graceful_shutdown_timeout: Duration::from_secs(5),
            stale_lock_min_interval: Duration::from_secs(8 * 60),
            stale_lock_max_interval: Duration::from_secs(10 * 60),
            max_pool_size: 10,
        }
    }
}

/// A running worker pool. Dropping this without calling [`WorkerPool::graceful_shutdown`] or
/// [`WorkerPool::forceful_shutdown`] abandons its background tasks (they keep running detached;
/// prefer an explicit shutdown).
pub struct WorkerPool {
    events: WorkerEvents,
    graceful_tx: watch::Sender<bool>,
    forceful_tx: watch::Sender<bool>,
    shared: Arc<SlotContext>,
    /// The polling slots, and the task completing their jobs if that is batched.
    slot_handles: Vec<JoinHandle<()>>,
    aux_handles: Vec<JoinHandle<()>>,
    graceful_shutdown_timeout: Duration,
}

impl WorkerPool {
    /// Starts the pool: registers every identifier in `tasks`, then spawns `concurrency` polling
    /// slots, a `LISTEN` task, and the stale-lock sweep task.
    pub async fn spawn(
        pg_config: tokio_postgres::Config,
        tasks: TaskList,
        options: RuntimeOptions,
    ) -> Result<Self, WorkerError> {
        if tasks.is_empty() {
            return Err(WorkerError::Config(
                "no runnable tasks: TaskList must not be empty".to_string(),
            ));
        }

        let pool = pgworker_db::job_pool(pg_config.clone(), options.max_pool_size)?;

        let identifiers = tasks.identifiers();
        let task_ids: Vec<i32> = {
            let client = pool
                .get()
                .await
                .map_err(|e| WorkerError::Database(e.to_string()))?;
            pgworker_db::register_tasks(&client, &options.schema, &identifiers)
                .await?
                .into_keys()
                .collect()
        };

        let (events, _) = broadcast::channel(256);
        let (graceful_tx, graceful_rx) = watch::channel(false);
        let (forceful_tx, forceful_rx) = watch::channel(false);
        let (wake_tx, wake_rx) = watch::channel(());

        let mut aux_handles = vec![tokio::spawn(run_listener(
            pg_config,
            options.schema.clone(),
            wake_tx.clone(),
            graceful_rx.clone(),
        ))];
        aux_handles.push(tokio::spawn(run_stale_lock_sweep(
            pool.clone(),
            options.schema.clone(),
            options.stale_lock_min_interval,
            options.stale_lock_max_interval,
            graceful_rx.clone(),
            events.clone(),
        )));

        // With the local queue or batched completion, every job claimed by the pool is locked under
        // this single shared id (not each slot's own id), since one query claims or completes the
        // jobs of several slots.
        let shared_id = (options.local_queue.is_some()
            || options.complete_job_batch_delay.is_some())
        .then(random_worker_id);
        let local_queue = options
            .local_queue
            .as_ref()
            .and(shared_id.clone())
            .map(|id| Arc::new(LocalQueue::new(id)));
        let completer =
            options
                .complete_job_batch_delay
                .zip(shared_id.clone())
                .map(|(delay, worker_id)| Completer {
                    pool: pool.clone(),
                    schema: options.schema.clone(),
                    worker_id,
                    delay,
                    contended: options.local_queue.is_none(),
                    events: events.clone(),
                    wake_tx,
                    graceful_rx: graceful_rx.clone(),
                    forceful_rx: forceful_rx.clone(),
                });

        let concurrency = options.concurrency.max(1);
        let graceful_shutdown_timeout = options.graceful_shutdown_timeout;
        let shared = Arc::new(SlotContext {
            pool,
            tasks,
            task_ids,
            options,
            local_queue,
            events: events.clone(),
        });
        let (completed_tx, completer) = match completer {
            Some(completer) => {
                let (tx, rx) = completion::channel();
                (Some(tx), Some(tokio::spawn(completer.run(rx))))
            }
            None => (None, None),
        };
        let slot_handles = (0..concurrency)
            .map(|_| {
                let slot = Slot {
                    worker_id: shared_id.clone().unwrap_or_else(random_worker_id),
                    completed_tx: completed_tx.clone(),
                    finished: None,
                    shared: Arc::clone(&shared),
                    wake_rx: wake_rx.clone(),
                    graceful_rx: graceful_rx.clone(),
                    forceful_rx: forceful_rx.clone(),
                };
                tokio::spawn(slot.run())
            })
            // It stops after the slots, so waiting for them all includes it.
            .chain(completer)
            .collect();

        let _ = events.send(WorkerEvent::PoolCreated);

        Ok(Self {
            events,
            graceful_tx,
            forceful_tx,
            shared,
            slot_handles,
            aux_handles,
            graceful_shutdown_timeout,
        })
    }

    /// Subscribes to the pool's event stream (see `PLAN.md` §10).
    pub fn events(&self) -> broadcast::Receiver<WorkerEvent> {
        self.events.subscribe()
    }

    /// Tells every slot to stop claiming jobs, including one waiting on a local-queue refill.
    fn stop_claiming(&self) {
        let _ = self.graceful_tx.send(true);
        if let Some(queue) = &self.shared.local_queue {
            queue.close();
        }
    }

    /// Stops claiming new jobs and waits for every in-flight job to finish, up to
    /// `graceful_shutdown_timeout`; if that elapses, escalates to a forceful shutdown (aborting
    /// in-flight jobs and returning them to the queue uncounted) and waits for that to complete.
    pub async fn graceful_shutdown(self) {
        self.graceful_shutdown_unless(std::future::pending()).await;
    }

    /// Like [`WorkerPool::graceful_shutdown`], but also escalates to a forceful shutdown as soon
    /// as `escalate` completes, if that comes before `graceful_shutdown_timeout`.
    pub async fn graceful_shutdown_unless(self, escalate: impl Future<Output = ()>) {
        let _ = self.events.send(WorkerEvent::GracefulShutdownStarted);
        self.stop_claiming();

        let timeout = self.graceful_shutdown_timeout;
        let forceful_tx = self.forceful_tx.clone();
        let events = self.events.clone();
        let join_fut = futures_util::future::join_all(self.slot_handles);
        tokio::pin!(join_fut);

        let finished = tokio::select! {
            _ = &mut join_fut => true,
            () = tokio::time::sleep(timeout) => false,
            () = escalate => false,
        };
        if !finished {
            let _ = events.send(WorkerEvent::ForcefulShutdownStarted);
            let _ = forceful_tx.send(true);
            join_fut.await;
        }

        self.shared.return_queued_jobs().await;
        for handle in self.aux_handles {
            handle.abort();
        }
        let _ = self.events.send(WorkerEvent::GracefulShutdownComplete);
    }

    /// Immediately aborts every in-flight job (returning it to the queue uncounted) and stops the
    /// pool, without waiting for graceful completion first.
    pub async fn forceful_shutdown(self) {
        let _ = self.events.send(WorkerEvent::ForcefulShutdownStarted);
        self.stop_claiming();
        let _ = self.forceful_tx.send(true);
        futures_util::future::join_all(self.slot_handles).await;
        self.shared.return_queued_jobs().await;
        for handle in self.aux_handles {
            handle.abort();
        }
        let _ = self.events.send(WorkerEvent::GracefulShutdownComplete);
    }
}

fn random_worker_id() -> String {
    format!("worker-{:016x}", rand::rng().random::<u64>())
}

/// What every slot of a pool has in common.
struct SlotContext {
    pool: Pool,
    tasks: TaskList,
    task_ids: Vec<i32>,
    options: RuntimeOptions,
    local_queue: Option<Arc<LocalQueue>>,
    events: WorkerEvents,
}

impl SlotContext {
    fn emit(&self, event: WorkerEvent) {
        let _ = self.events.send(event);
    }

    fn emit_error(&self, context: &'static str, error: impl std::fmt::Display) {
        self.emit(WorkerEvent::Error {
            context,
            message: error.to_string(),
        });
    }

    /// Returns the jobs claimed into the local queue that no slot got to run, so that another
    /// worker can. Only call it once every slot has stopped.
    async fn return_queued_jobs(&self) {
        if let Some(queue) = &self.local_queue {
            queue
                .return_all(&self.pool, &self.options.schema, &self.events)
                .await;
        }
    }

    /// Checks out a pooled connection, reporting a failure as an event.
    async fn client(&self) -> Option<Object> {
        self.pool
            .get()
            .await
            .inspect_err(|e| self.emit_error("pool.get", e))
            .ok()
    }
}

/// The outcome of one attempt at claiming a job.
enum Claim {
    Job(Job),
    /// Nothing is claimable: wait for a wake-up or the next poll.
    Empty,
    /// The attempt failed (already reported): wait for the next poll before retrying.
    Failed,
}

/// One polling slot, processing at most one job at a time.
struct Slot {
    shared: Arc<SlotContext>,
    /// The id this slot's jobs are locked under: its own, or the one shared by the pool.
    worker_id: String,
    /// Where successful jobs go if completing them is batched.
    completed_tx: Option<mpsc::Sender<CompletedJob>>,
    /// A successful job to complete along with the next claim, which always follows right away.
    finished: Option<i64>,
    wake_rx: watch::Receiver<()>,
    graceful_rx: watch::Receiver<bool>,
    forceful_rx: watch::Receiver<bool>,
}

impl Slot {
    async fn run(mut self) {
        let poll_interval = self.shared.options.poll_interval;
        loop {
            if *self.graceful_rx.borrow() {
                self.complete_finished().await;
                return;
            }
            // The claim below sees every job announced so far, so only a notification arriving
            // from here on should cut the wait short. However many arrived while this slot was
            // busy, they cost it no extra poll.
            self.wake_rx.mark_unchanged();
            match self.claim().await {
                Claim::Job(job) => {
                    if self.process(job).await.is_break() {
                        return;
                    }
                }
                Claim::Empty => {
                    tokio::select! {
                        Ok(()) = self.wake_rx.changed() => {}
                        () = tokio::time::sleep(poll_interval) => {}
                        _ = self.graceful_rx.changed() => {}
                    }
                }
                Claim::Failed => {
                    tokio::select! {
                        () = tokio::time::sleep(poll_interval) => {}
                        _ = self.graceful_rx.changed() => {}
                    }
                }
            }
        }
    }

    /// Whether a job can be completed by the query claiming the next one, which must thus always
    /// happen, and without delay: a function computing the forbidden flags could take a while.
    fn completes_with_next_claim(&self) -> bool {
        let options = &self.shared.options;
        options.local_queue.is_none()
            && matches!(options.forbidden_flags, ForbiddenFlags::Static(_))
    }

    /// Completes the job waiting for the next claim, if any, on its own.
    async fn complete_finished(&mut self) {
        if let Some(job_id) = self.finished.take() {
            let job = CompletedJob {
                id: job_id,
                in_queue: false,
            };
            self.complete(&job).await;
        }
    }

    async fn claim(&mut self) -> Claim {
        let shared = Arc::clone(&self.shared);
        let options = &shared.options;

        if let (Some(queue), Some(queue_options)) = (&shared.local_queue, &options.local_queue) {
            let taken = queue
                .take_job(
                    &shared.pool,
                    &options.schema,
                    &shared.task_ids,
                    &options.forbidden_flags,
                    queue_options,
                    &shared.events,
                )
                .await;
            return match taken {
                Ok(Some(job)) => Claim::Job(job),
                Ok(None) => Claim::Empty,
                Err(e) => {
                    shared.emit_error("local_queue.take_job", e);
                    Claim::Failed
                }
            };
        }

        let flags = options.forbidden_flags.resolve().await;
        if let Some(job_id) = self.finished
            && let Some(client) = shared.client().await
        {
            let claimed = pgworker_db::complete_and_fetch_job(
                &client,
                &options.schema,
                &self.worker_id,
                job_id,
                &shared.task_ids,
                &flags,
            )
            .await;
            if let Ok(claimed) = claimed {
                self.finished = None;
                shared.emit(WorkerEvent::JobSuccess { job_id });
                return self.claimed(claimed);
            }
        }
        // If doing both at once failed, do them separately: one may still work without the other.
        self.complete_finished().await;

        let Some(client) = shared.client().await else {
            return Claim::Failed;
        };
        let fetched = pgworker_db::fetch_jobs(
            &client,
            &options.schema,
            &self.worker_id,
            &shared.task_ids,
            1,
            &flags,
        )
        .await;
        match fetched {
            Ok(mut jobs) => self.claimed(jobs.pop()),
            Err(e) => {
                shared.emit_error("fetch_jobs", e);
                Claim::Failed
            }
        }
    }

    /// The outcome of a query claiming at most one job.
    fn claimed(&self, job: Option<Job>) -> Claim {
        job.map_or_else(
            || {
                self.shared.emit(WorkerEvent::PollEmpty {
                    worker_id: self.worker_id.clone(),
                });
                Claim::Empty
            },
            Claim::Job,
        )
    }

    /// Runs `job` and records its outcome. Breaks if a forceful shutdown interrupted it.
    async fn process(&mut self, job: Job) -> ControlFlow<()> {
        let job_id = job.id;
        let attempts = job.attempts;
        let max_attempts = job.max_attempts;
        let completed = CompletedJob::from(&job);
        self.shared.emit(WorkerEvent::JobClaimed {
            job_id,
            task_identifier: job.task_identifier.clone(),
        });

        let Some(handler) = self.shared.tasks.get(&job.task_identifier) else {
            // Shouldn't happen: fetch_jobs filters on this pool's own task_ids. Handled
            // defensively in case the TaskList and the registered ids ever disagree.
            let message = format!("no handler registered for task '{}'", job.task_identifier);
            self.fail(job_id, attempts, message).await;
            self.shared.emit(WorkerEvent::JobFailed {
                job_id,
                error: "no handler registered".to_string(),
            });
            return ControlFlow::Continue(());
        };

        let result = tokio::select! {
            result = handler(job) => result,
            _ = self.forceful_rx.changed() => {
                // Forceful shutdown interrupted the task: release the job uncounted and stop.
                self.release(job_id).await;
                return ControlFlow::Break(());
            }
        };

        match result {
            Ok(()) => {
                if let Some(completed_tx) = &self.completed_tx {
                    // The receiver outlives every slot, so this cannot fail.
                    let _ = completed_tx.send(completed).await;
                } else if !completed.in_queue && self.completes_with_next_claim() {
                    self.finished = Some(job_id);
                } else {
                    self.complete(&completed).await;
                }
            }
            Err(error) => {
                if self.fail(job_id, attempts, error.clone()).await {
                    self.shared.emit(if attempts >= max_attempts {
                        WorkerEvent::JobPermanentlyFailed { job_id, error }
                    } else {
                        WorkerEvent::JobFailed { job_id, error }
                    });
                }
            }
        }
        ControlFlow::Continue(())
    }

    /// Records a success, and reports whether that worked.
    async fn complete(&self, job: &CompletedJob) {
        let shared = &*self.shared;
        let Some(client) = shared.client().await else {
            return;
        };
        let schema = &shared.options.schema;
        let result = if job.in_queue {
            pgworker_db::batch_complete_jobs(&client, schema, &self.worker_id, &[job.id]).await
        } else {
            pgworker_db::complete_unqueued_job(&client, schema, job.id).await
        };
        match result {
            Ok(()) => shared.emit(WorkerEvent::JobSuccess { job_id: job.id }),
            Err(e) => shared.emit_error("batch_complete_jobs", e),
        }
    }

    /// Records a failure; returns whether it reached the database (if not, that is reported).
    async fn fail(&self, job_id: i64, attempts: i16, message: String) -> bool {
        let shared = &*self.shared;
        let Some(client) = shared.client().await else {
            return false;
        };
        pgworker_db::fail_jobs(
            &client,
            &shared.options.schema,
            &self.worker_id,
            &[FailedJobSpec {
                job_id,
                attempts,
                message,
                replacement_payload: None,
            }],
        )
        .await
        .inspect_err(|e| shared.emit_error("fail_jobs", e))
        .is_ok()
    }

    /// Returns an interrupted job to the queue without counting the attempt.
    async fn release(&self, job_id: i64) {
        let shared = &*self.shared;
        if let Some(client) = shared.client().await {
            let schema = &shared.options.schema;
            let _ = pgworker_db::return_jobs(&client, schema, &self.worker_id, &[job_id]).await;
        }
        shared.emit(WorkerEvent::JobReturned { job_id });
    }
}

/// Connects a dedicated (non-pooled) `LISTEN` connection and forwards every `jobs:insert` or
/// `<schema>:migration` notification into `wake_tx`, so idle slots stop waiting for
/// `poll_interval` and poll immediately. Reconnects with a short back-off if the connection drops.
async fn run_listener(
    pg_config: tokio_postgres::Config,
    schema: String,
    wake_tx: watch::Sender<()>,
    mut graceful_rx: watch::Receiver<bool>,
) {
    loop {
        if *graceful_rx.borrow() {
            return;
        }

        let (client, connection) = match pg_config.connect(NoTls).await {
            Ok(pair) => pair,
            Err(e) => {
                tracing::warn!("LISTEN connection failed: {e}; retrying shortly");
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_secs(2)) => {}
                    _ = graceful_rx.changed() => return,
                }
                continue;
            }
        };
        let mut connection = Box::pin(connection);
        let mut stream =
            futures_util::stream::poll_fn(move |cx| connection.as_mut().poll_message(cx));

        // `connection` has to be polled for `LISTEN` itself to be sent, so both run in this loop.
        let listen_sql = format!("listen \"jobs:insert\"; listen \"{schema}:migration\";");
        let listen = client.batch_execute(&listen_sql);
        tokio::pin!(listen);
        let mut listening = false;
        loop {
            tokio::select! {
                result = &mut listen, if !listening => {
                    if let Err(e) = result {
                        tracing::warn!("LISTEN failed: {e}; reconnecting");
                        break;
                    }
                    listening = true;
                    // Cover any job added before `LISTEN` took effect, whose notification was
                    // missed.
                    wake_tx.send_replace(());
                }
                msg = stream.next() => {
                    match msg {
                        Some(Ok(AsyncMessage::Notification(_))) => {
                            wake_tx.send_replace(());
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            tracing::warn!("LISTEN connection error: {e}; reconnecting");
                            break;
                        }
                        None => break,
                    }
                }
                _ = graceful_rx.changed() => return,
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Periodically (every `stale_lock_min_interval`..`stale_lock_max_interval`, jittered to avoid
/// every instance sweeping at once) unlocks jobs/queues whose lock is more than 4 hours old.
async fn run_stale_lock_sweep(
    pool: Pool,
    schema: String,
    min_interval: Duration,
    max_interval: Duration,
    mut graceful_rx: watch::Receiver<bool>,
    events: WorkerEvents,
) {
    loop {
        let jitter_range = max_interval.saturating_sub(min_interval).as_millis().max(1) as u64;
        let jitter = rand::rng().random_range(0..jitter_range);
        let delay = min_interval + Duration::from_millis(jitter);

        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            _ = graceful_rx.changed() => return,
        }
        if *graceful_rx.borrow() {
            return;
        }

        match pool.get().await {
            Ok(client) => match pgworker_db::reset_locked_at(&client, &schema).await {
                Ok(()) => {
                    let _ = events.send(WorkerEvent::StaleLockSweepComplete);
                }
                Err(e) => {
                    let _ = events.send(WorkerEvent::Error {
                        context: "reset_locked_at",
                        message: e.to_string(),
                    });
                }
            },
            Err(e) => {
                let _ = events.send(WorkerEvent::Error {
                    context: "pool.get",
                    message: e.to_string(),
                });
            }
        }
    }
}
