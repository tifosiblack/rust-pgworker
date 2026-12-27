//! The optional local-queue performance feature (graphile-worker's `worker.localQueue`): a
//! single shared queue claims a batch of jobs in one round trip and hands them out to idle slots
//! from memory, instead of every slot claiming one job at a time directly from Postgres. See
//! `PLAN.md` §6.

use std::collections::VecDeque;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use deadpool_postgres::Pool;
use pgworker_types::{Job, WorkerError};
use tokio::sync::{Mutex as AsyncMutex, watch};

use crate::events::{WorkerEvent, WorkerEvents};
use crate::forbidden_flags::ForbiddenFlags;

/// Configuration for the local queue. `size` is how many jobs to claim per refill; `ttl` bounds
/// how long a claimed-but-not-yet-run job may sit in the queue before it is released back to the
/// database uncounted; `refetch_delay` is the minimum time between two refills that both found
/// nothing to claim, so an idle worker doesn't hammer the database.
#[derive(Debug, Clone)]
pub struct LocalQueueOptions {
    pub size: i32,
    pub ttl: Duration,
    pub refetch_delay: Duration,
}

impl Default for LocalQueueOptions {
    /// Mirrors upstream's local-queue defaults: a batch the size of `concurrency` would be the
    /// typical caller choice, but since this struct has no access to `concurrency`, `size`
    /// defaults to a conservative 10; `ttl` 5 minutes; `refetch_delay` 1 second.
    fn default() -> Self {
        Self {
            size: 10,
            ttl: Duration::from_secs(5 * 60),
            refetch_delay: Duration::from_secs(1),
        }
    }
}

struct QueuedJob {
    job: Job,
    fetched_at: Instant,
}

/// Shared state for the local queue: one instance per [`crate::WorkerPool`] (not one per slot).
/// Every slot that has local-queue mode enabled calls [`LocalQueue::take_job`] instead of calling
/// `pgworker_db::fetch_jobs` directly; jobs claimed through the queue are locked under
/// [`LocalQueue::worker_id`], so completing/failing/returning them must use that same id rather
/// than the calling slot's own id.
pub struct LocalQueue {
    worker_id: String,
    queue: AsyncMutex<VecDeque<QueuedJob>>,
    refill: AsyncMutex<()>,
    last_empty_refetch: StdMutex<Option<Instant>>,
    closed: watch::Sender<bool>,
}

impl LocalQueue {
    pub fn new(worker_id: String) -> Self {
        Self {
            worker_id,
            queue: AsyncMutex::new(VecDeque::new()),
            refill: AsyncMutex::new(()),
            last_empty_refetch: StdMutex::new(None),
            closed: watch::Sender::new(false),
        }
    }

    /// The single worker id under which every job claimed through this queue is locked,
    /// regardless of which slot ends up running it.
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Stops any further refill and wakes callers waiting out `refetch_delay`, so shutdown never
    /// has to wait for it.
    pub(crate) fn close(&self) {
        self.closed.send_replace(true);
    }

    /// Empties the queue, returning every job still in it to the database uncounted. Only call it
    /// once no slot is using the queue any more, or a refill in progress could be missed.
    pub(crate) async fn return_all(&self, pool: &Pool, schema: &str, events: &WorkerEvents) {
        let job_ids: Vec<i64> = self
            .queue
            .lock()
            .await
            .drain(..)
            .map(|queued| queued.job.id)
            .collect();
        if job_ids.is_empty() {
            return;
        }
        let returned = match pool.get().await {
            Ok(client) => {
                pgworker_db::return_jobs(&client, schema, &self.worker_id, &job_ids).await
            }
            Err(e) => Err(WorkerError::Database(e.to_string())),
        };
        match returned {
            Ok(()) => {
                for job_id in job_ids {
                    let _ = events.send(WorkerEvent::JobReturned { job_id });
                }
            }
            Err(e) => {
                let _ = events.send(WorkerEvent::Error {
                    context: "local_queue.return_all",
                    message: e.to_string(),
                });
            }
        }
    }

    /// Returns the next job to run, refilling from the database if the in-memory queue is empty
    /// (subject to `refetch_delay`), or `None` if the database has nothing claimable right now.
    pub async fn take_job(
        &self,
        pool: &Pool,
        schema: &str,
        task_ids: &[i32],
        forbidden_flags: &ForbiddenFlags,
        options: &LocalQueueOptions,
        events: &WorkerEvents,
    ) -> Result<Option<Job>, WorkerError> {
        loop {
            if let Some(job) = self.pop_fresh(pool, schema, options, events).await? {
                return Ok(Some(job));
            }

            // The queue is empty: only one caller actually hits the database to refill it at a
            // time; everyone else waits for the lock, then re-checks the (hopefully now
            // refilled) queue before trying to refill again themselves.
            let last_empty_before = *self.last_empty_refetch.lock().unwrap();
            let _refill_guard = self.refill.lock().await;
            if !self.queue.lock().await.is_empty() {
                continue;
            }

            let last_empty = *self.last_empty_refetch.lock().unwrap();
            if last_empty.is_some() && last_empty != last_empty_before {
                // The refill we were waiting for found nothing: repeating it straight away would
                // only make every idle slot take its own turn at the same empty fetch.
                return Ok(None);
            }
            if let Some(last_empty) = last_empty {
                let elapsed = last_empty.elapsed();
                if elapsed < options.refetch_delay {
                    let remaining = options.refetch_delay - elapsed;
                    let _ = events.send(WorkerEvent::LocalQueueRefetchDelayed {
                        delay_ms: remaining.as_millis() as u64,
                    });
                    let mut closed = self.closed.subscribe();
                    tokio::select! {
                        () = tokio::time::sleep(remaining) => {}
                        _ = closed.wait_for(|closed| *closed) => {}
                    }
                }
            }
            if *self.closed.borrow() {
                return Ok(None);
            }

            let flags = forbidden_flags.resolve().await;
            let client = pool
                .get()
                .await
                .map_err(|e| WorkerError::Database(e.to_string()))?;
            let fetched = pgworker_db::fetch_jobs(
                &client,
                schema,
                &self.worker_id,
                task_ids,
                options.size,
                &flags,
            )
            .await?;
            drop(client);

            if fetched.is_empty() {
                *self.last_empty_refetch.lock().unwrap() = Some(Instant::now());
                let _ = events.send(WorkerEvent::LocalQueueEmpty);
                return Ok(None);
            }

            *self.last_empty_refetch.lock().unwrap() = None;
            let _ = events.send(WorkerEvent::LocalQueueRefilled {
                count: fetched.len(),
            });
            let now = Instant::now();
            let mut queue = self.queue.lock().await;
            queue.extend(fetched.into_iter().map(|job| QueuedJob {
                job,
                fetched_at: now,
            }));
        }
    }

    /// Pops jobs off the front of the queue, releasing (and skipping) any that have exceeded
    /// `ttl`, until it finds a fresh one or the queue is empty.
    async fn pop_fresh(
        &self,
        pool: &Pool,
        schema: &str,
        options: &LocalQueueOptions,
        events: &WorkerEvents,
    ) -> Result<Option<Job>, WorkerError> {
        loop {
            let candidate = self.queue.lock().await.pop_front();
            let Some(queued) = candidate else {
                return Ok(None);
            };
            if queued.fetched_at.elapsed() < options.ttl {
                return Ok(Some(queued.job));
            }
            let job_id = queued.job.id;
            if let Ok(client) = pool.get().await {
                let _ = pgworker_db::return_jobs(&client, schema, &self.worker_id, &[job_id]).await;
            }
            let _ = events.send(WorkerEvent::LocalQueueJobExpired { job_id });
        }
    }
}
