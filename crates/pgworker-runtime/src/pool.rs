//! The worker pool: `concurrency` polling slots, a dedicated `LISTEN` connection that wakes idle
//! slots immediately on `jobs:insert`/`<schema>:migration`, a periodic stale-lock sweep, and
//! graceful/forceful shutdown. See `PLAN.md` §6.

use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::{Manager, Pool};
use futures_util::StreamExt;
use pgworker_db::FailedJobSpec;
use pgworker_types::WorkerError;
use rand::RngExt;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio_postgres::{AsyncMessage, NoTls};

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

        let manager = Manager::new(pg_config.clone(), NoTls);
        let pool = Pool::builder(manager)
            .max_size(options.max_pool_size.max(1))
            .build()
            .map_err(|e| WorkerError::Config(format!("failed to build connection pool: {e}")))?;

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
        let (wake_tx, _) = broadcast::channel::<()>(64);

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

        // When local-queue mode is enabled, every job claimed by the pool is locked under this
        // single shared id (not each slot's own id), since the claim itself happens in one
        // shared batch fetch rather than per slot.
        let local_queue = options.local_queue.as_ref().map(|lq_options| {
            (
                Arc::new(LocalQueue::new(format!(
                    "worker-{:016x}",
                    rand::rng().random::<u64>()
                ))),
                lq_options.clone(),
            )
        });

        let mut slot_handles = Vec::with_capacity(options.concurrency as usize);
        for _ in 0..options.concurrency.max(1) {
            let worker_id = format!("worker-{:016x}", rand::rng().random::<u64>());
            slot_handles.push(tokio::spawn(run_slot(
                pool.clone(),
                options.schema.clone(),
                worker_id,
                tasks.clone(),
                task_ids.clone(),
                options.forbidden_flags.clone(),
                options.poll_interval,
                local_queue.clone(),
                wake_tx.subscribe(),
                graceful_rx.clone(),
                forceful_rx.clone(),
                events.clone(),
            )));
        }

        let _ = events.send(WorkerEvent::PoolCreated);

        Ok(Self {
            events,
            graceful_tx,
            forceful_tx,
            slot_handles,
            aux_handles,
            graceful_shutdown_timeout: options.graceful_shutdown_timeout,
        })
    }

    /// Subscribes to the pool's event stream (see `PLAN.md` §10).
    pub fn events(&self) -> broadcast::Receiver<WorkerEvent> {
        self.events.subscribe()
    }

    /// Stops claiming new jobs and waits for every in-flight job to finish, up to
    /// `graceful_shutdown_timeout`; if that elapses, escalates to a forceful shutdown (aborting
    /// in-flight jobs and returning them to the queue uncounted) and waits for that to complete.
    pub async fn graceful_shutdown(self) {
        let _ = self.events.send(WorkerEvent::GracefulShutdownStarted);
        let _ = self.graceful_tx.send(true);

        let timeout = self.graceful_shutdown_timeout;
        let forceful_tx = self.forceful_tx.clone();
        let events = self.events.clone();
        let join_fut = futures_util::future::join_all(self.slot_handles);
        tokio::pin!(join_fut);

        tokio::select! {
            _ = &mut join_fut => {}
            () = tokio::time::sleep(timeout) => {
                let _ = events.send(WorkerEvent::ForcefulShutdownStarted);
                let _ = forceful_tx.send(true);
                join_fut.await;
            }
        }

        for handle in self.aux_handles {
            handle.abort();
        }
        let _ = self.events.send(WorkerEvent::GracefulShutdownComplete);
    }

    /// Immediately aborts every in-flight job (returning it to the queue uncounted) and stops the
    /// pool, without waiting for graceful completion first.
    pub async fn forceful_shutdown(self) {
        let _ = self.events.send(WorkerEvent::ForcefulShutdownStarted);
        let _ = self.graceful_tx.send(true);
        let _ = self.forceful_tx.send(true);
        futures_util::future::join_all(self.slot_handles).await;
        for handle in self.aux_handles {
            handle.abort();
        }
        let _ = self.events.send(WorkerEvent::GracefulShutdownComplete);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_slot(
    pool: Pool,
    schema: String,
    worker_id: String,
    tasks: TaskList,
    task_ids: Vec<i32>,
    forbidden_flags: ForbiddenFlags,
    poll_interval: Duration,
    local_queue: Option<(Arc<LocalQueue>, LocalQueueOptions)>,
    mut wake_rx: broadcast::Receiver<()>,
    mut graceful_rx: watch::Receiver<bool>,
    mut forceful_rx: watch::Receiver<bool>,
    events: WorkerEvents,
) {
    loop {
        if *graceful_rx.borrow() {
            return;
        }

        // In local-queue mode, every job is claimed (and therefore locked) under the queue's own
        // shared id, not this slot's; `worker_id` below tracks whichever id actually holds the
        // lock on `job`, so complete/fail/return always target the right rows.
        let (job, worker_id) = if let Some((queue, lq_options)) = &local_queue {
            match queue
                .take_job(
                    &pool,
                    &schema,
                    &task_ids,
                    &forbidden_flags,
                    lq_options,
                    &events,
                )
                .await
            {
                Ok(Some(job)) => (job, queue.worker_id().to_string()),
                Ok(None) => {
                    tokio::select! {
                        _ = wake_rx.recv() => {}
                        () = tokio::time::sleep(poll_interval) => {}
                        _ = graceful_rx.changed() => {}
                    }
                    continue;
                }
                Err(e) => {
                    let _ = events.send(WorkerEvent::Error {
                        context: "local_queue.take_job",
                        message: e.to_string(),
                    });
                    tokio::time::sleep(poll_interval).await;
                    continue;
                }
            }
        } else {
            let client = match pool.get().await {
                Ok(client) => client,
                Err(e) => {
                    let _ = events.send(WorkerEvent::Error {
                        context: "pool.get",
                        message: e.to_string(),
                    });
                    tokio::time::sleep(poll_interval).await;
                    continue;
                }
            };

            let flags = forbidden_flags.resolve().await;
            let fetched =
                pgworker_db::fetch_jobs(&client, &schema, &worker_id, &task_ids, 1, &flags).await;
            drop(client);

            match fetched {
                Ok(mut jobs) if !jobs.is_empty() => (jobs.remove(0), worker_id.clone()),
                Ok(_) => {
                    let _ = events.send(WorkerEvent::PollEmpty {
                        worker_id: worker_id.clone(),
                    });
                    tokio::select! {
                        _ = wake_rx.recv() => {}
                        () = tokio::time::sleep(poll_interval) => {}
                        _ = graceful_rx.changed() => {}
                    }
                    continue;
                }
                Err(e) => {
                    let _ = events.send(WorkerEvent::Error {
                        context: "fetch_jobs",
                        message: e.to_string(),
                    });
                    tokio::time::sleep(poll_interval).await;
                    continue;
                }
            }
        };

        let _ = events.send(WorkerEvent::JobClaimed {
            job_id: job.id,
            task_identifier: job.task_identifier.clone(),
        });

        let Some(handler) = tasks.get(&job.task_identifier).cloned() else {
            // Shouldn't happen: fetch_jobs filters on this slot's own task_ids. Handled
            // defensively in case the TaskList and the registered ids ever disagree.
            if let Ok(client) = pool.get().await {
                let _ = pgworker_db::fail_jobs(
                    &client,
                    &schema,
                    &worker_id,
                    &[FailedJobSpec {
                        job_id: job.id,
                        attempts: job.attempts,
                        message: format!(
                            "no handler registered for task '{}'",
                            job.task_identifier
                        ),
                        replacement_payload: None,
                    }],
                )
                .await;
            }
            let _ = events.send(WorkerEvent::JobFailed {
                job_id: job.id,
                error: "no handler registered".to_string(),
            });
            continue;
        };

        let job_id = job.id;
        let attempts = job.attempts;
        let max_attempts = job.max_attempts;
        let task_future = handler(job);
        tokio::pin!(task_future);

        let outcome = tokio::select! {
            result = &mut task_future => Some(result),
            _ = forceful_rx.changed() => None,
        };

        match outcome {
            None => {
                // Forceful shutdown interrupted the task: release the job uncounted and stop.
                if let Ok(client) = pool.get().await {
                    let _ = pgworker_db::return_jobs(&client, &schema, &worker_id, &[job_id]).await;
                }
                let _ = events.send(WorkerEvent::JobReturned { job_id });
                return;
            }
            Some(Ok(())) => {
                let client = pool.get().await;
                match client {
                    Ok(client) => {
                        match pgworker_db::batch_complete_jobs(
                            &client,
                            &schema,
                            &worker_id,
                            &[job_id],
                        )
                        .await
                        {
                            Ok(()) => {
                                let _ = events.send(WorkerEvent::JobSuccess { job_id });
                            }
                            Err(e) => {
                                let _ = events.send(WorkerEvent::Error {
                                    context: "batch_complete_jobs",
                                    message: e.to_string(),
                                });
                            }
                        }
                    }
                    Err(e) => {
                        let _ = events.send(WorkerEvent::Error {
                            context: "pool.get",
                            message: e.to_string(),
                        });
                    }
                }
            }
            Some(Err(message)) => {
                let client = pool.get().await;
                match client {
                    Ok(client) => {
                        let fail_result = pgworker_db::fail_jobs(
                            &client,
                            &schema,
                            &worker_id,
                            &[FailedJobSpec {
                                job_id,
                                attempts,
                                message: message.clone(),
                                replacement_payload: None,
                            }],
                        )
                        .await;
                        match fail_result {
                            Ok(()) if attempts >= max_attempts => {
                                let _ = events.send(WorkerEvent::JobPermanentlyFailed {
                                    job_id,
                                    error: message,
                                });
                            }
                            Ok(()) => {
                                let _ = events.send(WorkerEvent::JobFailed {
                                    job_id,
                                    error: message,
                                });
                            }
                            Err(e) => {
                                let _ = events.send(WorkerEvent::Error {
                                    context: "fail_jobs",
                                    message: e.to_string(),
                                });
                            }
                        }
                    }
                    Err(e) => {
                        let _ = events.send(WorkerEvent::Error {
                            context: "pool.get",
                            message: e.to_string(),
                        });
                    }
                }
            }
        }
    }
}

/// Connects a dedicated (non-pooled) `LISTEN` connection and forwards every `jobs:insert` or
/// `<schema>:migration` notification into `wake_tx`, so idle slots stop waiting for
/// `poll_interval` and poll immediately. Reconnects with a short back-off if the connection drops.
async fn run_listener(
    pg_config: tokio_postgres::Config,
    schema: String,
    wake_tx: broadcast::Sender<()>,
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

        if let Err(e) = client
            .batch_execute(&format!(
                "listen \"jobs:insert\"; listen \"{schema}:migration\";"
            ))
            .await
        {
            tracing::warn!("LISTEN failed: {e}; retrying shortly");
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = graceful_rx.changed() => return,
            }
            continue;
        }

        loop {
            tokio::select! {
                msg = stream.next() => {
                    match msg {
                        Some(Ok(AsyncMessage::Notification(_))) => {
                            let _ = wake_tx.send(());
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
