//! The `WorkerEvent` type and channel used for observability, replacing graphile-worker's
//! `EventEmitter`-based `WorkerEvents` (see `PLAN.md` §10 and upstream `docs/worker-events.md`).

/// A subset of graphile-worker's `WorkerEventMap`, expanded as each milestone lands. Kept as a
/// plain enum (rather than one type per event) so a single `tokio::sync::broadcast` channel can
/// carry all of them.
#[derive(Debug, Clone)]
pub enum WorkerEvent {
    PoolCreated,
    PoolReleased,
    JobClaimed {
        job_id: i64,
        task_identifier: String,
    },
    JobSuccess {
        job_id: i64,
    },
    JobFailed {
        job_id: i64,
        error: String,
    },
    JobPermanentlyFailed {
        job_id: i64,
        error: String,
    },
    /// A claimed job was returned to the queue uncounted at shutdown: either forceful shutdown
    /// interrupted it, or it was still waiting in the local queue.
    JobReturned {
        job_id: i64,
    },
    /// A poll found no runnable job.
    PollEmpty {
        worker_id: String,
    },
    /// A poll, complete, fail, or stale-lock-sweep query failed; the worker will retry after a
    /// short delay rather than crash the whole pool.
    Error {
        context: &'static str,
        message: String,
    },
    StaleLockSweepComplete,
    GracefulShutdownStarted,
    GracefulShutdownComplete,
    ForcefulShutdownStarted,
    /// The local queue refilled from the database, claiming `count` jobs in one round trip
    /// (graphile-worker's `localQueue:getJobs:complete`).
    LocalQueueRefilled {
        count: usize,
    },
    /// The local queue tried to refill but the database had nothing claimable right now
    /// (graphile-worker's `localQueue:getJobs:complete` with zero jobs).
    LocalQueueEmpty,
    /// A job sitting in the local queue exceeded its `ttl` before any slot ran it, and was
    /// released back to the database uncounted (graphile-worker's `localQueue:returnJobs`).
    LocalQueueJobExpired {
        job_id: i64,
    },
    /// The local queue is waiting out the remainder of `refetch_delay` before trying another
    /// refill, because the previous refill found nothing (graphile-worker's
    /// `localQueue:refetchDelay:started`/`...:elapsed`).
    LocalQueueRefetchDelayed {
        delay_ms: u64,
    },
}

/// A broadcast sender/receiver pair for `WorkerEvent`s, handed out via `Runner::events()`.
pub type WorkerEvents = tokio::sync::broadcast::Sender<WorkerEvent>;
