//! Configuration for a worker run, equivalent to graphile-worker's `RunnerOptions`.

use std::time::Duration;

use pgworker_runtime::TaskList;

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
    pub forbidden_flags: Vec<String>,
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
            forbidden_flags: Vec::new(),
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

    pub fn forbidden_flags(mut self, forbidden_flags: Vec<String>) -> Self {
        self.forbidden_flags = forbidden_flags;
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
            graceful_shutdown_timeout: options.graceful_shutdown_timeout,
            stale_lock_min_interval: options.stale_lock_min_interval,
            stale_lock_max_interval: options.stale_lock_max_interval,
            max_pool_size: options.max_pool_size,
        }
    }
}
