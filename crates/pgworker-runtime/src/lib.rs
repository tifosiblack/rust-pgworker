//! The worker pool: polling loop, `LISTEN`-driven wake-ups, exponential back-off, the optional
//! local queue, forbidden-flags filtering, graceful/forceful shutdown, and the stale-lock sweep.
//! See `PLAN.md` §6 for the behaviour this must reproduce from graphile-worker.

pub mod backoff;
mod completion;
mod events;
mod forbidden_flags;
mod local_queue;
mod pool;
mod task;

pub use events::{WorkerEvent, WorkerEvents};
pub use forbidden_flags::{ForbiddenFlags, ForbiddenFlagsFn};
pub use local_queue::{LocalQueue, LocalQueueOptions};
pub use pool::{RuntimeOptions, WorkerPool};
pub use task::{BoxFuture, TaskFn, TaskList, TaskResult};
