//! [`WorkerUtils`]: a lightweight, pool-less handle for admin-style operations (adding jobs,
//! removing jobs, and the `complete_jobs`/`permanently_fail_jobs`/`reschedule_jobs`/
//! `force_unlock_workers`/`cleanup` admin functions) without running a polling loop —
//! graphile-worker's `WorkerUtils`.

use pgworker_db::{CleanupTask, RescheduleOptions};
use pgworker_types::{Job, JobSpec, WorkerError};

use crate::connection::{build_pool, parse_config};

/// A small connection pool plus the schema name, for issuing occasional admin queries.
pub struct WorkerUtils {
    pool: deadpool_postgres::Pool,
    schema: String,
}

impl WorkerUtils {
    /// Opens a small connection pool (not a polling worker) against `connection_string`.
    pub async fn connect(
        connection_string: impl AsRef<str>,
        schema: impl Into<String>,
    ) -> Result<Self, WorkerError> {
        let pg_config = parse_config(connection_string.as_ref())?;
        let pool = build_pool(pg_config, 4)?;
        Ok(Self {
            pool,
            schema: schema.into(),
        })
    }

    pub async fn add_job(&self, spec: &JobSpec) -> Result<Job, WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::add_job(&client, &self.schema, spec).await
    }

    pub async fn add_jobs(
        &self,
        specs: &[JobSpec],
        job_key_preserve_run_at: bool,
    ) -> Result<Vec<Job>, WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::add_jobs(&client, &self.schema, specs, job_key_preserve_run_at).await
    }

    pub async fn remove_job(&self, job_key: &str) -> Result<Option<Job>, WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::remove_job(&client, &self.schema, job_key).await
    }

    /// Marks the given jobs as completed (deletes them), even if they previously failed, as
    /// long as they are not currently locked (or have been locked for more than 4 hours).
    /// Returns only the jobs actually deleted.
    pub async fn complete_jobs(&self, job_ids: &[i64]) -> Result<Vec<Job>, WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::complete_jobs(&client, &self.schema, job_ids).await
    }

    /// Marks the given jobs as permanently failed (no further retries), recording
    /// `error_message` (defaulting to `"Manually marked as failed"`) as long as they are not
    /// currently locked.
    pub async fn permanently_fail_jobs(
        &self,
        job_ids: &[i64],
        error_message: Option<&str>,
    ) -> Result<Vec<Job>, WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::permanently_fail_jobs(&client, &self.schema, job_ids, error_message).await
    }

    /// Updates the given jobs' `run_at`/`priority`/`attempts`/`max_attempts` (any field left
    /// `None` in `options` is left unmodified), as long as they are not currently locked.
    pub async fn reschedule_jobs(
        &self,
        job_ids: &[i64],
        options: &RescheduleOptions,
    ) -> Result<Vec<Job>, WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::reschedule_jobs(&client, &self.schema, job_ids, options).await
    }

    /// Immediately releases every job and named queue locked by any of `worker_ids`, bypassing
    /// the usual 4-hour wait. Only pass ids of workers you are certain are no longer running.
    pub async fn force_unlock_workers(&self, worker_ids: &[String]) -> Result<(), WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::force_unlock_workers(&client, &self.schema, worker_ids).await
    }

    /// Runs the given cleanup tasks; see [`CleanupTask`] for what each one does and
    /// [`docs/admin-functions.md#cleanup`](https://github.com/tifosiblack/rust-pgworker/blob/main/docs/admin-functions.md#cleanup).
    pub async fn cleanup(
        &self,
        tasks: &[CleanupTask],
        task_identifiers_to_keep: &[String],
    ) -> Result<(), WorkerError> {
        let client = self
            .pool
            .get()
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
        pgworker_db::cleanup(&client, &self.schema, tasks, task_identifiers_to_keep).await
    }
}

/// Opens a connection, adds one job, and closes the connection — graphile-worker's
/// `quickAddJob()`. Prefer [`WorkerUtils`] (or a [`crate::Runner`]) if you're adding more than a
/// handful of jobs, to avoid paying for a fresh connection every time.
pub async fn quick_add_job(
    connection_string: impl AsRef<str>,
    schema: impl AsRef<str>,
    spec: &JobSpec,
) -> Result<Job, WorkerError> {
    let pg_config = parse_config(connection_string.as_ref())?;
    let client = crate::connection::connect(&pg_config).await?;
    pgworker_db::add_job(&client, schema.as_ref(), spec).await
}
