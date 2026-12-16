//! `rust-pgworker`'s public library API.
//!
//! This is the crate a Rust application depends on to embed the worker, analogous to importing
//! `graphile-worker` in a Node.js app. It re-exports the entry points described in `PLAN.md` §8:
//! [`run`], [`run_once`], [`run_migrations`], a [`TaskList`] for registering task handlers, and
//! [`WorkerOptions`] to configure a run.
//!
//! ```no_run
//! # async fn example() -> Result<(), pgworker_types::WorkerError> {
//! use pgworker::{TaskList, WorkerOptions};
//!
//! let tasks = TaskList::new();
//! // tasks.task("send_email", |payload, _helpers| async move { Ok(()) });
//! let _options = WorkerOptions::new("postgres:///my_db", tasks);
//! # Ok(())
//! # }
//! ```

pub use pgworker_types::{Job, JobKeyMode, JobSpec, WorkerError};

mod options;
mod task_list;

pub use options::WorkerOptions;
pub use task_list::TaskList;

/// Runs a worker pool until stopped (by a signal or by calling the returned handle's `stop()`).
/// Equivalent to graphile-worker's `run()`. See `PLAN.md` milestone M4.
pub async fn run(_options: WorkerOptions) -> Result<(), WorkerError> {
    unimplemented!("see PLAN.md milestone M4")
}

/// Runs until there are no runnable jobs left, then returns. Equivalent to `runOnce()`.
pub async fn run_once(_options: WorkerOptions) -> Result<(), WorkerError> {
    unimplemented!("see PLAN.md milestone M4")
}

/// Installs/upgrades the schema and returns. Equivalent to `runMigrations()` / `--schema-only`.
pub async fn run_migrations(_options: WorkerOptions) -> Result<(), WorkerError> {
    unimplemented!("see PLAN.md milestone M1")
}
