//! Shared types for rust-pgworker.
//!
//! This crate defines the core vocabulary used across the workspace (jobs, job keys, task
//! identifiers, errors and runtime events) with no dependency on Postgres or Tokio, so it can be
//! used by both the database layer and anything that only needs to describe a job (e.g. an admin
//! UI). See `PLAN.md` for the overall architecture.

mod error;
mod job;
mod job_key;

pub use error::WorkerError;
pub use job::{Job, JobSpec};
pub use job_key::JobKeyMode;

/// The default schema name rust-pgworker installs its tables and functions into, analogous to
/// graphile-worker's `graphile_worker` default. See `docs/deviations.md` once written.
pub const DEFAULT_SCHEMA: &str = "pgworker";

/// The default number of times a job is attempted before it is considered permanently failed.
pub const DEFAULT_MAX_ATTEMPTS: i16 = 25;
