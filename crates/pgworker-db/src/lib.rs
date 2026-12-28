//! Postgres queries backing the job lifecycle: `add_job`/`add_jobs`, the `SKIP LOCKED` polling
//! query, the job-key state machine, and the admin functions (`complete_jobs`,
//! `permanently_fail_jobs`, `reschedule_jobs`, `force_unlock_workers`, `cleanup`).
//!
//! See `PLAN.md` §5 and §8 for the behaviour each function must reproduce from graphile-worker.
//! All functions here are thin wrappers around the SQL installed by `pgworker-migrate`: the
//! job-key state machine, array-payload merging, and the 4-hour stale-lock bypass are enforced by
//! the SQL functions themselves (see `crates/pgworker-migrate/sql/0002_add_job.sql`), not
//! reimplemented here.

mod admin;
mod connection;
mod poll;

pub use admin::{
    CleanupTask, RescheduleOptions, cleanup, complete_jobs, force_unlock_workers,
    permanently_fail_jobs, reschedule_jobs,
};
pub use connection::{JobConnection, Params, job_pool};
pub use poll::{
    FailedJobSpec, batch_complete_contended_jobs, batch_complete_jobs, complete_and_fetch_job,
    complete_unqueued_job, fail_jobs, fetch_jobs, register_tasks, reset_locked_at, return_jobs,
};

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use pgworker_types::{Job, JobSpec, WorkerError};
use serde_json::Value;
use tokio_postgres::Row;
use tokio_postgres::types::Type;

/// Mirrors the `<schema>.job_spec` composite type field-for-field so it can be bound as a
/// `job_spec[]` parameter to `add_jobs`. Kept separate from `pgworker_types::JobSpec` (which also
/// carries `job_key_mode`, not part of the SQL `job_spec` type) and because postgres-types'
/// `#[derive(ToSql)]` needs plain fields in the composite's declared column order.
#[derive(Debug, postgres_types::ToSql)]
#[postgres(name = "job_spec")]
struct PgJobSpec<'a> {
    identifier: &'a str,
    payload: &'a Value,
    queue_name: Option<&'a str>,
    run_at: Option<DateTime<Utc>>,
    max_attempts: Option<i16>,
    job_key: Option<&'a str>,
    priority: Option<i16>,
    flags: Option<&'a [String]>,
}

impl<'a> From<&'a JobSpec> for PgJobSpec<'a> {
    fn from(spec: &'a JobSpec) -> Self {
        Self {
            identifier: &spec.identifier,
            payload: &spec.payload,
            queue_name: spec.queue_name.as_deref(),
            run_at: spec.run_at,
            max_attempts: spec.max_attempts,
            job_key: spec.job_key.as_deref(),
            priority: spec.priority,
            flags: spec.flags.as_deref(),
        }
    }
}

/// A row as returned by `add_job`/`add_jobs`/`remove_job`, all three of which are declared
/// `returns <schema>._private_jobs` and so hand back `task_id`/`job_queue_id` rather than the
/// friendly `task_identifier`/`queue_name` names `Job` exposes. Resolving those names requires a
/// *separate* follow-up statement (see [`resolve_names`]): Postgres gives every part of one
/// multi-part statement (including a `WITH ... SELECT` CTE and its primary query) the same
/// snapshot, so a single combined query joining straight back to `_private_tasks`/
/// `_private_job_queues` would not see a task/queue the very same statement just inserted (this
/// was confirmed the hard way — see the `job_select_from` approach this replaced in git history).
pub(crate) struct RawJob {
    pub(crate) id: i64,
    pub(crate) task_id: i32,
    pub(crate) job_queue_id: Option<i32>,
    pub(crate) payload: Value,
    pub(crate) run_at: DateTime<Utc>,
    pub(crate) attempts: i16,
    pub(crate) max_attempts: i16,
    pub(crate) last_error: Option<String>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) key: Option<String>,
    pub(crate) priority: i16,
    pub(crate) flags: Option<Vec<String>>,
}

pub(crate) fn row_to_raw_job(row: &Row) -> RawJob {
    RawJob {
        id: row.get("id"),
        task_id: row.get("task_id"),
        job_queue_id: row.get("job_queue_id"),
        payload: row.get("payload"),
        run_at: row.get("run_at"),
        attempts: row.get("attempts"),
        max_attempts: row.get("max_attempts"),
        last_error: row.get("last_error"),
        created_at: row.get("created_at"),
        key: row.get("key"),
        priority: row.get("priority"),
        flags: flags_from_jsonb(row.get("flags")),
    }
}

/// Resolves a single `(task_id, job_queue_id)` pair to `(task_identifier, queue_name)` via one
/// round trip, run as its own statement (not part of the `add_job`/`remove_job` call) so it is
/// guaranteed to see rows that statement itself just inserted (read-committed gives every new
/// statement a fresh snapshot covering everything already committed earlier in the transaction,
/// including an autocommit connection's own immediately-preceding statement).
async fn resolve_names(
    client: &tokio_postgres::Client,
    schema: &str,
    task_id: i32,
    job_queue_id: Option<i32>,
) -> Result<(String, Option<String>), WorkerError> {
    let row = client
        .query_typed_one(
            &format!(
                "select
                   (select identifier from \"{schema}\"._private_tasks where id = $1) as task_identifier,
                   (select queue_name from \"{schema}\"._private_job_queues where id = $2) as queue_name"
            ),
            &[(&task_id, Type::INT4), (&job_queue_id, Type::INT4)],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok((row.get("task_identifier"), row.get("queue_name")))
}

pub(crate) fn raw_job_into_job(
    raw: RawJob,
    task_identifier: String,
    queue_name: Option<String>,
) -> Job {
    Job {
        id: raw.id,
        task_identifier,
        payload: raw.payload,
        queue_name,
        run_at: raw.run_at,
        attempts: raw.attempts,
        max_attempts: raw.max_attempts,
        last_error: raw.last_error,
        created_at: raw.created_at,
        key: raw.key,
        priority: raw.priority,
        flags: raw.flags,
    }
}

/// Converts a `jsonb` flag map (`{"flag1": true, ...}`, as produced by `jsonb_object_agg` in
/// `add_job`/`add_jobs`) back into the sorted list of set flag names used by `Job`/`JobSpec`.
pub(crate) fn flags_from_jsonb(value: Option<Value>) -> Option<Vec<String>> {
    let object = value?;
    let object = object.as_object()?;
    if object.is_empty() {
        return None;
    }
    let mut flags: Vec<String> = object
        .iter()
        .filter(|(_, v)| v.as_bool().unwrap_or(false))
        .map(|(k, _)| k.clone())
        .collect();
    flags.sort();
    Some(flags)
}

/// Maps a `tokio_postgres::Error` to a `WorkerError`, recognising the `GWBKM` error code the
/// `add_job` SQL function raises for an invalid `job_key_mode` (see upstream
/// `docs/error-handling.md#error-codes`). In practice `pgworker_types::JobKeyMode` makes this
/// unreachable through this crate's own API (only its 3 valid string forms are ever sent), but
/// the mapping is kept in case callers build the SQL call some other way.
fn map_pg_error(e: tokio_postgres::Error, job_key_mode: &str) -> WorkerError {
    if e.code().map(tokio_postgres::error::SqlState::code) == Some("GWBKM") {
        WorkerError::InvalidJobKeyMode(job_key_mode.to_string())
    } else {
        WorkerError::Database(e.to_string())
    }
}

/// Inserts or updates a job per the `job_key_mode` state machine described in `PLAN.md` §5
/// (`replace` / `preserve_run_at` / `unsafe_dedupe`), returning the resulting job as it now
/// stands. Wraps the SQL `add_job` function, then resolves `task_identifier`/`queue_name` in a
/// follow-up statement so they are always accurate even when `unsafe_dedupe` returns a
/// pre-existing job whose queue/task were not updated by this call.
pub async fn add_job(
    client: &tokio_postgres::Client,
    schema: &str,
    spec: &JobSpec,
) -> Result<Job, WorkerError> {
    let max_attempts = spec.max_attempts.map(i32::from);
    let priority = spec.priority.map(i32::from);
    let job_key_mode = spec.job_key_mode.as_str();

    let row = client
        .query_typed_one(
            &format!("select * from \"{schema}\".add_job($1, $2, $3, $4, $5, $6, $7, $8, $9)"),
            &[
                (&spec.identifier, Type::TEXT),
                (&spec.payload, Type::JSON),
                (&spec.queue_name, Type::TEXT),
                (&spec.run_at, Type::TIMESTAMPTZ),
                (&max_attempts, Type::INT4),
                (&spec.job_key, Type::TEXT),
                (&priority, Type::INT4),
                (&spec.flags, Type::TEXT_ARRAY),
                (&job_key_mode, Type::TEXT),
            ],
        )
        .await
        .map_err(|e| map_pg_error(e, job_key_mode))?;

    let raw = row_to_raw_job(&row);
    let (task_identifier, queue_name) =
        resolve_names(client, schema, raw.task_id, raw.job_queue_id).await?;
    let job = raw_job_into_job(raw, task_identifier, queue_name);
    tracing::debug!(job_id = job.id, task_identifier = %job.task_identifier, "added job");
    Ok(job)
}

/// Bulk variant of [`add_job`], inserting/updating many jobs in a single round trip via the SQL
/// `add_jobs` function (name resolution still takes at most 2 extra queries, regardless of
/// batch size). Unlike `add_job`, there is no bulk `unsafe_dedupe` mode (matching upstream):
/// every spec's `job_key_mode` is ignored here in favour of the single
/// `job_key_preserve_run_at` flag applied to the whole batch.
pub async fn add_jobs(
    client: &tokio_postgres::Client,
    schema: &str,
    specs: &[JobSpec],
    job_key_preserve_run_at: bool,
) -> Result<Vec<Job>, WorkerError> {
    let pg_specs: Vec<PgJobSpec<'_>> = specs.iter().map(PgJobSpec::from).collect();

    let rows = client
        .query(
            &format!("select * from \"{schema}\".add_jobs($1, $2)"),
            &[&pg_specs, &job_key_preserve_run_at],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;

    let raws: Vec<RawJob> = rows.iter().map(row_to_raw_job).collect();
    let (task_map, queue_map) = resolve_names_bulk(client, schema, &raws).await?;

    let jobs: Vec<Job> = raws
        .into_iter()
        .map(|raw| {
            let task_identifier = task_map.get(&raw.task_id).cloned().unwrap_or_default();
            let queue_name = raw.job_queue_id.and_then(|id| queue_map.get(&id).cloned());
            raw_job_into_job(raw, task_identifier, queue_name)
        })
        .collect();
    tracing::debug!(count = jobs.len(), "added jobs");
    Ok(jobs)
}

/// Batch equivalent of [`resolve_names`] for [`add_jobs`]: resolves every distinct
/// `task_id`/`job_queue_id` referenced by `raws` in at most 2 queries total (instead of 1 per job),
/// for the same read-committed-snapshot reason described on [`resolve_names`].
pub(crate) async fn resolve_names_bulk(
    client: &tokio_postgres::Client,
    schema: &str,
    raws: &[RawJob],
) -> Result<(HashMap<i32, String>, HashMap<i32, String>), WorkerError> {
    let task_ids: Vec<i32> = raws
        .iter()
        .map(|r| r.task_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let queue_ids: Vec<i32> = raws
        .iter()
        .filter_map(|r| r.job_queue_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();

    let task_rows = client
        .query(
            &format!("select id, identifier from \"{schema}\"._private_tasks where id = any($1)"),
            &[&task_ids],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    let task_map = task_rows
        .iter()
        .map(|row| (row.get("id"), row.get("identifier")))
        .collect();

    if queue_ids.is_empty() {
        return Ok((task_map, HashMap::new()));
    }

    let queue_rows = client
        .query(
            &format!(
                "select id, queue_name from \"{schema}\"._private_job_queues where id = any($1)"
            ),
            &[&queue_ids],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    let queue_map = queue_rows
        .iter()
        .map(|row| (row.get("id"), row.get("queue_name")))
        .collect();

    Ok((task_map, queue_map))
}

/// Removes the job with the given `job_key`, unless it is currently locked (running), in which
/// case only the key is cleared so it cannot be matched again (see upstream `remove_job`).
/// Returns `None` if no job has this key.
pub async fn remove_job(
    client: &tokio_postgres::Client,
    schema: &str,
    job_key: &str,
) -> Result<Option<Job>, WorkerError> {
    let row = client
        .query_one(
            &format!("select * from \"{schema}\".remove_job($1)"),
            &[&job_key],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;

    // `remove_job` is declared `returns <schema>._private_jobs` (not `setof`), so calling it in a
    // FROM clause always yields exactly one row — all-NULL when no job had this key.
    let id: Option<i64> = row.get("id");
    if id.is_none() {
        tracing::debug!(%job_key, "remove_job: no matching job");
        return Ok(None);
    }

    let raw = row_to_raw_job(&row);
    let (task_identifier, queue_name) =
        resolve_names(client, schema, raw.task_id, raw.job_queue_id).await?;
    let job = raw_job_into_job(raw, task_identifier, queue_name);
    tracing::debug!(job_id = job.id, %job_key, "removed/cleared job");
    Ok(Some(job))
}
