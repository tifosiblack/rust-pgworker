//! `rust-pgworker`'s public library API.
//!
//! This is the crate a Rust application depends on to embed the worker, analogous to importing
//! `graphile-worker` in a Node.js app. It re-exports the entry points described in `PLAN.md` §8:
//! [`run`], [`run_once`], [`run_migrations`], a [`TaskList`] for registering task handlers,
//! [`WorkerOptions`] to configure a run, [`WorkerUtils`]/[`quick_add_job`] for admin-only access
//! (no polling loop), and the [`Runner`] handle `run` returns.
//!
//! ```no_run
//! # async fn example() -> Result<(), pgworker_types::WorkerError> {
//! use pgworker::{TaskList, WorkerOptions};
//!
//! let tasks = TaskList::new().task("send_email", |job| async move {
//!     println!("sending email for job {}", job.id);
//!     Ok(())
//! });
//! let options = WorkerOptions::new("postgres:///my_db", tasks);
//! let runner = pgworker::run(options).await?;
//! runner.wait().await;
//! # Ok(())
//! # }
//! ```

pub use pgworker_db::{CleanupTask, RescheduleOptions};
pub use pgworker_runtime::{
    ForbiddenFlags, ForbiddenFlagsFn, LocalQueueOptions, TaskFn, TaskList, TaskResult, WorkerEvent,
};
pub use pgworker_types::{Job, JobKeyMode, JobSpec, WorkerError};

mod connection;
mod options;
mod runner;
mod worker_utils;

pub use options::WorkerOptions;
pub use runner::{Runner, run, run_once};
pub use worker_utils::{WorkerUtils, quick_add_job};

/// Installs/upgrades the schema and returns. Equivalent to `runMigrations()` / `--schema-only`.
pub async fn run_migrations(options: &WorkerOptions) -> Result<(), WorkerError> {
    let pg_config = connection::parse_config(&options.connection_string)?;
    let mut client = connection::connect(&pg_config).await?;
    pgworker_migrate::run_migrations(&mut client, &options.schema).await
}
