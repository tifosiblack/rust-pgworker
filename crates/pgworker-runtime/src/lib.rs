//! The worker pool: polling loop, `LISTEN`-driven wake-ups, exponential back-off, the optional
//! local queue, forbidden-flags filtering, graceful/forceful shutdown, and the stale-lock sweep.
//! See `PLAN.md` §6 for the behaviour this must reproduce from graphile-worker.

pub mod backoff;
mod events;
mod pool;
mod task;

pub use events::{WorkerEvent, WorkerEvents};
pub use pool::{RuntimeOptions, WorkerPool};
pub use task::{TaskFn, TaskList, TaskResult};
