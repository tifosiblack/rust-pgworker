//! [`WorkerUtils`]: a lightweight, pool-less handle for admin-style operations (adding jobs,
//! removing jobs) without running a polling loop — graphile-worker's `WorkerUtils`.
//!
//! `complete_jobs`/`permanently_fail_jobs`/`reschedule_jobs`/`force_unlock_workers`/`cleanup`
//! (the remaining `WorkerUtils` methods, which operate on arbitrary job ids bypassing the normal
//! lock) land in milestone M6 alongside their `pgworker-db` bindings; see `PLAN.md` §8/§16.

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
