//! Configuration for a worker run, equivalent to graphile-worker's `RunnerOptions`.

use crate::TaskList;

/// Options accepted by [`crate::run`], [`crate::run_once`] and [`crate::run_migrations`].
///
/// Filled in incrementally; see `PLAN.md` §8-§9 for the full set of options to add (forbidden
/// flags, events sink, local queue, prepared statements toggle, concurrency, poll interval).
#[derive(Debug, Clone)]
pub struct WorkerOptions {
    pub connection_string: String,
    pub schema: String,
    pub tasks: TaskList,
    pub concurrency: u32,
}

impl WorkerOptions {
    pub fn new(connection_string: impl Into<String>, tasks: TaskList) -> Self {
        Self {
            connection_string: connection_string.into(),
            schema: pgworker_types::DEFAULT_SCHEMA.to_string(),
            tasks,
            concurrency: 1,
        }
    }
}
