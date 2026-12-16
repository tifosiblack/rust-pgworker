//! The worker pool: polling loop, `LISTEN`-driven wake-ups, exponential back-off, the optional
//! local queue, forbidden-flags filtering, graceful/forceful shutdown, and the stale-lock sweep.
//! See `PLAN.md` §6 for the behaviour this must reproduce from graphile-worker.

pub mod backoff;
mod events;

pub use events::{WorkerEvent, WorkerEvents};

/// Configuration for a running worker pool. Filled in incrementally as milestones M2/M4/M5 land;
/// kept minimal during scaffolding (M0) so the workspace compiles.
#[derive(Debug, Clone)]
pub struct RuntimeOptions {
    pub schema: String,
    pub concurrency: u32,
    pub poll_interval_ms: u64,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            schema: pgworker_types::DEFAULT_SCHEMA.to_string(),
            concurrency: 1,
            poll_interval_ms: 2000,
        }
    }
}
