//! Configuration for a worker run, equivalent to graphile-worker's `RunnerOptions`.

use std::time::Duration;

use pgworker_runtime::{ForbiddenFlags, ForbiddenFlagsFn, LocalQueueOptions, TaskList};

/// Options accepted by [`crate::run`], [`crate::run_once`] and [`crate::run_migrations`].
///
/// Field names/defaults mirror [`pgworker_runtime::RuntimeOptions`] (see `PLAN.md` §6) plus the
/// pieces only the library/CLI layer needs: the connection string, the task list, and an
/// optional crontab.
#[derive(Debug, Clone)]
pub struct WorkerOptions {
    pub connection_string: String,
    pub schema: String,
    pub tasks: TaskList,
    /// Number of jobs run concurrently (graphile-worker's `concurrentJobs`).
    pub concurrency: u32,
    pub poll_interval: Duration,
    pub forbidden_flags: ForbiddenFlags,
    /// Enables the local-queue performance feature; see
    /// [`pgworker_runtime::RuntimeOptions::local_queue`]. `None` (the default) disables it.
    pub local_queue: Option<LocalQueueOptions>,
    /// Completes jobs in batches; see
    /// [`pgworker_runtime::RuntimeOptions::complete_job_batch_delay`]. `None` (the default)
    /// disables it.
    pub complete_job_batch_delay: Option<Duration>,
    pub graceful_shutdown_timeout: Duration,
    pub stale_lock_min_interval: Duration,
    pub stale_lock_max_interval: Duration,
    pub max_pool_size: usize,
    /// The contents of a crontab file (not a path — callers embedding `pgworker` as a library
    /// typically have the schedule as a string literal or read it themselves); parsed when
    /// [`crate::run`]/[`crate::run_once`] starts. `None` means no cron scheduling.
    pub crontab: Option<String>,
}

impl WorkerOptions {
    /// Starts from graphile-worker's documented defaults (`concurrency: 1`, 2s poll interval, a
    /// 5s graceful-shutdown grace period, an 8-10 minute jittered stale-lock sweep, pool size 10).
    pub fn new(connection_string: impl Into<String>, tasks: TaskList) -> Self {
        Self {
            connection_string: connection_string.into(),
            schema: pgworker_types::DEFAULT_SCHEMA.to_string(),
            tasks,
            concurrency: 1,
            poll_interval: Duration::from_millis(2000),
            forbidden_flags: ForbiddenFlags::default(),
            local_queue: None,
            complete_job_batch_delay: None,
            graceful_shutdown_timeout: Duration::from_secs(5),
            stale_lock_min_interval: Duration::from_secs(8 * 60),
            stale_lock_max_interval: Duration::from_secs(10 * 60),
            max_pool_size: 10,
            crontab: None,
        }
    }

    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = schema.into();
        self
    }

    pub fn concurrency(mut self, concurrency: u32) -> Self {
        self.concurrency = concurrency;
        self
    }

    pub fn poll_interval(mut self, poll_interval: Duration) -> Self {
        self.poll_interval = poll_interval;
        self
    }

    /// Sets a fixed list of flags that are never claimable. See [`Self::forbidden_flags_fn`] for
    /// a list re-evaluated before every poll.
    pub fn forbidden_flags(mut self, forbidden_flags: Vec<String>) -> Self {
        self.forbidden_flags = ForbiddenFlags::Static(forbidden_flags);
        self
    }

    /// Sets an async closure called fresh before every poll (and before every local-queue
    /// refill) to compute the current list of forbidden flags.
    pub fn forbidden_flags_fn(mut self, forbidden_flags_fn: ForbiddenFlagsFn) -> Self {
        self.forbidden_flags = ForbiddenFlags::Dynamic(forbidden_flags_fn);
        self
    }

    /// Enables the local-queue performance feature with the given configuration.
    pub fn local_queue(mut self, local_queue: LocalQueueOptions) -> Self {
        self.local_queue = Some(local_queue);
        self
    }

    /// Completes jobs in batches, waiting `delay` after the first one for others to join it. Slots
    /// don't wait for their job to be completed, so jobs that succeeded just before a crash run
    /// again. Like the local queue, it has no effect on [`crate::run_once`].
    pub fn complete_job_batch_delay(mut self, delay: Duration) -> Self {
        self.complete_job_batch_delay = Some(delay);
        self
    }

    pub fn max_pool_size(mut self, max_pool_size: usize) -> Self {
        self.max_pool_size = max_pool_size;
        self
    }

    /// Sets the crontab schedule from its file contents (see [`Self::crontab`]'s docs).
    pub fn crontab(mut self, crontab: impl Into<String>) -> Self {
        self.crontab = Some(crontab.into());
        self
    }
}

impl From<&WorkerOptions> for pgworker_runtime::RuntimeOptions {
    fn from(options: &WorkerOptions) -> Self {
        Self {
            schema: options.schema.clone(),
            concurrency: options.concurrency,
            poll_interval: options.poll_interval,
            forbidden_flags: options.forbidden_flags.clone(),
            local_queue: options.local_queue.clone(),
            complete_job_batch_delay: options.complete_job_batch_delay,
            graceful_shutdown_timeout: options.graceful_shutdown_timeout,
            stale_lock_min_interval: options.stale_lock_min_interval,
            stale_lock_max_interval: options.stale_lock_max_interval,
            max_pool_size: options.max_pool_size,
        }
    }
}
