//! Batched completion (graphile-worker's `completeJobBatchDelay`): slots hand their successful jobs
//! to a single [`Completer`], which deletes many of them with one query, and go on to their next
//! job without waiting for it.

use std::time::Duration;

use deadpool_postgres::Pool;
use pgworker_types::Job;
use tokio::sync::{mpsc, watch};

use crate::events::{WorkerEvent, WorkerEvents};

/// The most jobs completed by one query. Each emits an event once recorded, so this stays well under
/// the capacity of the event channel.
const MAX_BATCH: usize = 100;
/// How many times a batch is tried before giving up on it, which is about 25 seconds.
const MAX_ATTEMPTS: u32 = 10;
const MIN_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);

/// A job whose task succeeded, but which is still in the database.
pub(crate) struct CompletedJob {
    pub id: i64,
    /// Whether completing it lets another job of its named queue run.
    pub in_queue: bool,
}

impl From<&Job> for CompletedJob {
    fn from(job: &Job) -> Self {
        Self {
            id: job.id,
            in_queue: job.queue_name.is_some(),
        }
    }
}

/// The channel from the slots to the [`Completer`]. It is bounded so that slots stop running jobs
/// if the database cannot keep up with, or accept, their completions.
pub(crate) fn channel() -> (mpsc::Sender<CompletedJob>, mpsc::Receiver<CompletedJob>) {
    mpsc::channel(MAX_BATCH)
}

pub(crate) struct Completer {
    pub pool: Pool,
    pub schema: String,
    /// The id that every job of the pool is locked under.
    pub worker_id: String,
    /// How long to wait for more jobs after the first one of a batch.
    pub delay: Duration,
    /// Whether slots claim jobs one at a time, rather than through the local queue.
    pub contended: bool,
    pub events: WorkerEvents,
    /// Wakes idle slots.
    pub wake_tx: watch::Sender<()>,
    pub graceful_rx: watch::Receiver<bool>,
    pub forceful_rx: watch::Receiver<bool>,
}

impl Completer {
    /// Runs until every slot has stopped and all their jobs are dealt with.
    pub async fn run(mut self, mut completed: mpsc::Receiver<CompletedJob>) {
        let mut batch = Vec::with_capacity(MAX_BATCH);
        while completed.recv_many(&mut batch, MAX_BATCH).await > 0 {
            if !self.delay.is_zero() {
                self.fill(&mut batch, &mut completed).await;
            }
            self.record(&batch).await;
            batch.clear();
        }
    }

    /// Adds the jobs completed within `delay` to `batch`, or fewer if it is full or on shutdown.
    async fn fill(
        &mut self,
        batch: &mut Vec<CompletedJob>,
        completed: &mut mpsc::Receiver<CompletedJob>,
    ) {
        let delay = tokio::time::sleep(self.delay);
        tokio::pin!(delay);
        while batch.len() < MAX_BATCH {
            let room = MAX_BATCH - batch.len();
            tokio::select! {
                received = completed.recv_many(batch, room) => {
                    if received == 0 {
                        return;
                    }
                }
                () = &mut delay => return,
                Ok(_) = self.graceful_rx.wait_for(|stopping| *stopping) => return,
            }
        }
    }

    /// Completes `batch`, retrying on errors: these jobs did run, and would run again if they
    /// stayed in the database. A forceful shutdown only leaves time for one last attempt.
    async fn record(&mut self, batch: &[CompletedJob]) {
        let mut retry_delay = MIN_RETRY_DELAY;
        for _ in 0..MAX_ATTEMPTS {
            let last_attempt = *self.forceful_rx.borrow();
            if self.complete(batch).await || last_attempt {
                return;
            }
            tokio::select! {
                () = tokio::time::sleep(retry_delay) => {}
                Ok(_) = self.forceful_rx.wait_for(|stopping| *stopping) => {}
            }
            retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
        }
        // A single job may be what the database refuses: don't let it hold back the others.
        if batch.len() > 1 {
            for job in batch {
                self.complete(std::slice::from_ref(job)).await;
            }
        }
    }

    /// Tries to complete `jobs` with one query, and reports the outcome.
    async fn complete(&self, jobs: &[CompletedJob]) -> bool {
        let ids: Vec<i64> = jobs.iter().map(|job| job.id).collect();
        let result = match self.pool.get().await {
            Ok(client) => {
                let (schema, worker_id) = (&self.schema, &self.worker_id);
                if self.contended {
                    pgworker_db::batch_complete_contended_jobs(&client, schema, worker_id, &ids)
                        .await
                } else {
                    pgworker_db::batch_complete_jobs(&client, schema, worker_id, &ids).await
                }
                .map_err(|e| ("batch_complete_jobs", e.to_string()))
            }
            Err(e) => Err(("pool.get", e.to_string())),
        };
        if let Err((context, message)) = result {
            let _ = self.events.send(WorkerEvent::Error { context, message });
            return false;
        }
        if jobs.iter().any(|job| job.in_queue) {
            // The slots may have gone idle while the named queue was still locked.
            self.wake_tx.send_replace(());
        }
        for job_id in ids {
            let _ = self.events.send(WorkerEvent::JobSuccess { job_id });
        }
        true
    }
}
