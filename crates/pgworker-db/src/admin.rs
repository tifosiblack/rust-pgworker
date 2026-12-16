//! Bindings for the `complete_jobs`/`permanently_fail_jobs`/`reschedule_jobs`/
//! `force_unlock_workers` SQL functions (installed by `0003_admin_functions.sql`) and the
//! `cleanup` tasks, reproducing upstream's `WorkerUtils` admin methods (`src/workerUtils.ts`,
//! `src/cleanup.ts`). Unlike [`crate::poll`], these operate on arbitrary job ids regardless of
//! which worker (if any) currently holds the lock on them — they bypass it only after it is more
//! than 4 hours old, exactly like [`crate::reset_locked_at`]'s sweep. Intended for admin tooling
//! (dashboards, one-off scripts), not the runtime's own polling loop.

use pgworker_types::{Job, WorkerError};

use crate::{resolve_names_bulk, row_to_raw_job};

/// Marks the given jobs as completed (deletes them), even if they previously failed or
/// permanently failed, as long as they are not currently locked (or have been locked for more
/// than 4 hours). Returns only the jobs that were actually deleted, which may be fewer than
/// `job_ids` if some were locked or didn't exist. Wraps the SQL `complete_jobs` function.
pub async fn complete_jobs(
    client: &tokio_postgres::Client,
    schema: &str,
    job_ids: &[i64],
) -> Result<Vec<Job>, WorkerError> {
    if job_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = client
        .query(
            &format!("select * from \"{schema}\".complete_jobs($1)"),
            &[&job_ids],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    resolve_jobs(client, schema, rows).await
}

/// Marks the given jobs as permanently failed (`attempts = max_attempts`, so they will not be
/// retried) and records `error_message` (defaulting to `"Manually marked as failed"`) as their
/// `last_error`, as long as they are not currently locked. Wraps the SQL
/// `permanently_fail_jobs` function.
pub async fn permanently_fail_jobs(
    client: &tokio_postgres::Client,
    schema: &str,
    job_ids: &[i64],
    error_message: Option<&str>,
) -> Result<Vec<Job>, WorkerError> {
    if job_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = client
        .query(
            &format!("select * from \"{schema}\".permanently_fail_jobs($1, $2)"),
            &[&job_ids, &error_message],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    resolve_jobs(client, schema, rows).await
}

/// Optional overrides for [`reschedule_jobs`]; fields left `None` leave that column unchanged.
#[derive(Debug, Clone, Default)]
pub struct RescheduleOptions {
    pub run_at: Option<chrono::DateTime<chrono::Utc>>,
    pub priority: Option<i16>,
    pub attempts: Option<i16>,
    pub max_attempts: Option<i16>,
}

/// Updates the given jobs' scheduling fields (any combination of `run_at`/`priority`/`attempts`/
/// `max_attempts`, each left unmodified if `None`), as long as they are not currently locked.
/// Wraps the SQL `reschedule_jobs` function.
pub async fn reschedule_jobs(
    client: &tokio_postgres::Client,
    schema: &str,
    job_ids: &[i64],
    options: &RescheduleOptions,
) -> Result<Vec<Job>, WorkerError> {
    if job_ids.is_empty() {
        return Ok(Vec::new());
    }
    let priority = options.priority.map(i32::from);
    let attempts = options.attempts.map(i32::from);
    let max_attempts = options.max_attempts.map(i32::from);
    let rows = client
        .query(
            &format!("select * from \"{schema}\".reschedule_jobs($1, $2, $3, $4, $5)"),
            &[
                &job_ids,
                &options.run_at,
                &priority,
                &attempts,
                &max_attempts,
            ],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    resolve_jobs(client, schema, rows).await
}

/// Immediately releases every job and named queue locked by any of `worker_ids`, bypassing the
/// usual 4-hour wait. Intended for operators with their own external detection of a dead worker
/// (e.g. a heartbeat) — only pass ids of workers you are certain are no longer running. Wraps the
/// SQL `force_unlock_workers` function.
pub async fn force_unlock_workers(
    client: &tokio_postgres::Client,
    schema: &str,
    worker_ids: &[String],
) -> Result<(), WorkerError> {
    if worker_ids.is_empty() {
        return Ok(());
    }
    client
        .execute(
            &format!("select \"{schema}\".force_unlock_workers($1)"),
            &[&worker_ids],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(())
}

/// One of the `--cleanup` tasks graphile-worker's `cleanup()` supports; see
/// `docs/admin-functions.md#cleanup`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CleanupTask {
    /// Delete job queues that have no remaining jobs. Safe to run at any time.
    GcJobQueues,
    /// Delete task identifiers that have no remaining jobs (except any listed in
    /// `cleanup`'s `task_identifiers_to_keep`). **Unsafe while any worker referencing an
    /// about-to-be-deleted identifier might still be running** (matching upstream's warning):
    /// such a worker's `register_tasks` call would otherwise have to recreate it mid-run.
    GcTaskIdentifiers,
    /// Delete jobs that have permanently failed (`attempts = max_attempts`) and are not
    /// currently locked. Safe to run at any time.
    DeletePermafailedJobs,
}

impl CleanupTask {
    /// Parses one comma-separated-list element, matching upstream's `assertCleanupTasks`
    /// literal spellings (`GC_JOB_QUEUES`, `GC_TASK_IDENTIFIERS`, `DELETE_PERMAFAILED_JOBS`).
    pub fn parse(value: &str) -> Result<Self, WorkerError> {
        match value {
            "GC_JOB_QUEUES" => Ok(Self::GcJobQueues),
            "GC_TASK_IDENTIFIERS" => Ok(Self::GcTaskIdentifiers),
            "DELETE_PERMAFAILED_JOBS" => Ok(Self::DeletePermafailedJobs),
            other => Err(WorkerError::Config(format!(
                "invalid cleanup task {other:?}; allowed values: \
                 'GC_TASK_IDENTIFIERS', 'GC_JOB_QUEUES', 'DELETE_PERMAFAILED_JOBS'"
            ))),
        }
    }
}

/// Runs the given cleanup tasks (in a fixed, safe order — permafailed jobs, then task
/// identifiers, then job queues — regardless of the order they're listed in), each as its own
/// statement against `schema`. `task_identifiers_to_keep` is only consulted by
/// [`CleanupTask::GcTaskIdentifiers`]: those identifiers are never deleted even if currently
/// unused (e.g. tasks a not-yet-started deployment will register). Reproduces upstream's
/// `cleanup()` (`src/cleanup.ts`) query-for-query.
pub async fn cleanup(
    client: &tokio_postgres::Client,
    schema: &str,
    tasks: &[CleanupTask],
    task_identifiers_to_keep: &[String],
) -> Result<(), WorkerError> {
    if tasks.contains(&CleanupTask::DeletePermafailedJobs) {
        client
            .execute(
                &format!(
                    "delete from \"{schema}\"._private_jobs as jobs
                     where attempts = max_attempts and locked_at is null"
                ),
                &[],
            )
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
    }
    if tasks.contains(&CleanupTask::GcTaskIdentifiers) {
        client
            .execute(
                &format!(
                    "delete from \"{schema}\"._private_tasks as tasks
                     where tasks.id not in (
                       select jobs.task_id from \"{schema}\"._private_jobs as jobs
                     )
                     and tasks.identifier <> all ($1::text[])"
                ),
                &[&task_identifiers_to_keep],
            )
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
    }
    if tasks.contains(&CleanupTask::GcJobQueues) {
        client
            .execute(
                &format!(
                    "delete from \"{schema}\"._private_job_queues as job_queues
                     where locked_at is null and id not in (
                       select job_queue_id from \"{schema}\"._private_jobs as jobs
                       where job_queue_id is not null
                     )"
                ),
                &[],
            )
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
    }
    Ok(())
}

/// Shared tail of [`complete_jobs`]/[`permanently_fail_jobs`]/[`reschedule_jobs`]: all three are
/// declared `returns setof _private_jobs`, so each row needs the same `task_id`/`job_queue_id` ->
/// `task_identifier`/`queue_name` resolution [`crate::add_jobs`] already does for a batch.
async fn resolve_jobs(
    client: &tokio_postgres::Client,
    schema: &str,
    rows: Vec<tokio_postgres::Row>,
) -> Result<Vec<Job>, WorkerError> {
    let raws: Vec<_> = rows.iter().map(row_to_raw_job).collect();
    let (task_map, queue_map) = resolve_names_bulk(client, schema, &raws).await?;
    Ok(raws
        .into_iter()
        .map(|raw| {
            let task_identifier = task_map.get(&raw.task_id).cloned().unwrap_or_default();
            let queue_name = raw.job_queue_id.and_then(|id| queue_map.get(&id).cloned());
            crate::raw_job_into_job(raw, task_identifier, queue_name)
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_every_documented_cleanup_task_spelling() {
        assert_eq!(
            CleanupTask::parse("GC_JOB_QUEUES").unwrap(),
            CleanupTask::GcJobQueues
        );
        assert_eq!(
            CleanupTask::parse("GC_TASK_IDENTIFIERS").unwrap(),
            CleanupTask::GcTaskIdentifiers
        );
        assert_eq!(
            CleanupTask::parse("DELETE_PERMAFAILED_JOBS").unwrap(),
            CleanupTask::DeletePermafailedJobs
        );
    }

    #[test]
    fn rejects_an_unknown_cleanup_task() {
        let err = CleanupTask::parse("NOT_A_REAL_TASK").unwrap_err();
        assert!(matches!(err, WorkerError::Config(_)));
    }
}
