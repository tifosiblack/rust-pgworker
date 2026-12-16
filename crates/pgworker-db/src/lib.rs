//! Postgres queries backing the job lifecycle: `add_job`/`add_jobs`, the `SKIP LOCKED` polling
//! query, the job-key state machine, and the admin functions (`complete_jobs`,
//! `permanently_fail_jobs`, `reschedule_jobs`, `force_unlock_workers`, `cleanup`).
//!
//! See `PLAN.md` §5 and §8 for the behaviour each function must reproduce from graphile-worker.

use pgworker_types::{Job, JobSpec, WorkerError};

/// Inserts or updates a job per the `job_key_mode` state machine described in `PLAN.md` §5.
///
/// TODO(M1): implement against `tokio_postgres::Client`, covering every branch of the documented
/// algorithm (no match / unsafe_dedupe / locked existing / previously failed / preserve_run_at /
/// replace) plus array-payload merging.
pub async fn add_job(
    _client: &tokio_postgres::Client,
    _schema: &str,
    _spec: &JobSpec,
) -> Result<Job, WorkerError> {
    unimplemented!("see PLAN.md milestone M1")
}

/// Removes the job with the given `job_key`, unless it is currently locked (running), in which
/// case only the key is cleared so it cannot be matched again. Matches upstream `remove_job`.
pub async fn remove_job(
    _client: &tokio_postgres::Client,
    _schema: &str,
    _job_key: &str,
) -> Result<(), WorkerError> {
    unimplemented!("see PLAN.md milestone M1")
}

/// Claims and returns up to `batch_size` runnable jobs using `SELECT ... FOR UPDATE SKIP LOCKED`,
/// respecting queue serialization, priority ordering and forbidden flags. See `PLAN.md` §6.
pub async fn fetch_jobs(
    _client: &tokio_postgres::Client,
    _schema: &str,
    _batch_size: i32,
    _forbidden_flags: &[String],
) -> Result<Vec<Job>, WorkerError> {
    unimplemented!("see PLAN.md milestone M2")
}
