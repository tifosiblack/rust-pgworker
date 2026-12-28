//! The raw-SQL queries behind the worker runtime's polling loop: claiming jobs with
//! `SELECT ... FOR UPDATE SKIP LOCKED`, completing/failing/returning them, the stale-lock sweep,
//! and registering task identifiers. See `PLAN.md` §6.
//!
//! These are distinct from the `complete_jobs`/`permanently_fail_jobs`/`reschedule_jobs` *SQL
//! functions* (bound to Rust in [`crate::admin`] for the `WorkerUtils`-equivalent admin handle):
//! those operate on arbitrary job ids regardless of which worker (if any) holds the lock,
//! bypassing it only after 4 hours. The functions here are the runtime's own job-claiming/release
//! protocol: every statement is scoped to `locked_by = <worker_id>`, matching graphile-worker's
//! `getJobs`/`batchCompleteJobs`/`batchFailJobs`/`returnJobs`/`resetLockedAt` (see `src/sql/*.ts`
//! upstream) function-for-function.
//!
//! The statements run for every job go through [`JobConnection`], which prepares them once per pooled
//! connection.

use std::collections::{HashMap, HashSet};

use pgworker_types::{Job, WorkerError};
use serde_json::Value;
use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};

use crate::{JobConnection, raw_job_into_job, row_to_raw_job};

/// Ensures every identifier in `identifiers` has a row in `_private_tasks`, then returns the
/// full `task_id -> identifier` map for them (needed both to build the `task_id = any($..)` filter
/// for [`fetch_jobs`] and to resolve a claimed job's `task_id` back to a name without a further
/// round trip). Mirrors upstream's `getTaskDetails` (`src/taskIdentifiers.ts`).
pub async fn register_tasks(
    client: &tokio_postgres::Client,
    schema: &str,
    identifiers: &[String],
) -> Result<HashMap<i32, String>, WorkerError> {
    if identifiers.is_empty() {
        return Err(WorkerError::Config(
            "no runnable tasks: TaskList must not be empty".to_string(),
        ));
    }

    client
        .execute(
            &format!(
                "insert into \"{schema}\"._private_tasks as tasks (identifier)
                 select i from unnest($1::text[]) as u(i)
                 where not exists (
                   select 1 from \"{schema}\"._private_tasks as existing
                   where existing.identifier = u.i
                 )
                 on conflict do nothing"
            ),
            &[&identifiers],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;

    let rows = client
        .query(
            &format!(
                "select id, identifier from \"{schema}\"._private_tasks where identifier = any($1::text[])"
            ),
            &[&identifiers],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;

    Ok(rows
        .iter()
        .map(|row| (row.get("id"), row.get("identifier")))
        .collect())
}

/// Claims up to `batch_size` runnable jobs for `worker_id`, incrementing their `attempts` and
/// setting `locked_by`/`locked_at`. Reproduces upstream's `getJobs` "strategy 2" query (the
/// default and recommended strategy — see the upstream source for the full discussion of the
/// alternatives): named-queue jobs are claimed by first locking their `_private_job_queues` row,
/// jobs with no queue are claimed directly, and when `batch_size > 1` only the single
/// highest-priority job per queue (and per queue-less job) is kept, so a batch never claims two
/// jobs from the same serialized queue at once.
///
/// `task_ids` restricts the claim to jobs whose `task_id` is in the list (normally every id this
/// worker's [`register_tasks`] call returned); `forbidden_flags`, if non-empty, excludes jobs
/// whose `flags` intersect it.
pub async fn fetch_jobs(
    client: &impl JobConnection,
    schema: &str,
    worker_id: &str,
    task_ids: &[i32],
    batch_size: i32,
    forbidden_flags: &[String],
) -> Result<Vec<Job>, WorkerError> {
    let has_flags = !forbidden_flags.is_empty();
    let mut params: Vec<(&(dyn ToSql + Sync), Type)> =
        vec![(&worker_id, Type::TEXT), (&task_ids, Type::INT4_ARRAY)];
    if has_flags {
        params.push((&forbidden_flags, Type::TEXT_ARRAY));
    }
    let rows = client
        .query_job(&fetch_jobs_sql(schema, batch_size, has_flags), &params)
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(rows.iter().map(row_to_claimed_job).collect())
}

fn row_to_claimed_job(row: &Row) -> Job {
    let raw = row_to_raw_job(row);
    raw_job_into_job(raw, row.get("task_identifier"), row.get("queue_name"))
}

/// Completes a job that is not in a named queue, then claims the next one, in one transaction and
/// one round trip: this writes to disk once instead of twice. If it fails, neither happened.
pub async fn complete_and_fetch_job(
    client: &deadpool_postgres::Client,
    schema: &str,
    worker_id: &str,
    completed_id: i64,
    task_ids: &[i32],
    forbidden_flags: &[String],
) -> Result<Option<Job>, WorkerError> {
    let has_flags = !forbidden_flags.is_empty();
    let mut types = vec![Type::TEXT, Type::INT4_ARRAY];
    let mut params: Vec<&(dyn ToSql + Sync)> = vec![&worker_id, &task_ids];
    if has_flags {
        types.push(Type::TEXT_ARRAY);
        params.push(&forbidden_flags);
    }

    let result = async {
        // Prepared beforehand, so that the four statements below are sent at once, in order.
        let complete = client
            .prepare_typed_cached(&complete_unqueued_job_sql(schema), &[Type::INT8])
            .await?;
        let fetch = client
            .prepare_typed_cached(&fetch_jobs_sql(schema, 1, has_flags), &types)
            .await?;
        let completed_params: [&(dyn ToSql + Sync); 1] = [&completed_id];
        // These must remain two statements, in this order: see `batch_complete_contended_jobs`.
        let (begun, completed, fetched, committed) = tokio::join!(
            biased;
            client.batch_execute("begin"),
            client.execute(&complete, &completed_params),
            client.query_opt(&fetch, &params),
            client.batch_execute("commit"),
        );
        begun?;
        completed?;
        let fetched = fetched?;
        committed?;
        Ok(fetched)
    }
    .await;
    result
        .inspect_err(|_| client.statement_cache.clear())
        .map(|row| row.as_ref().map(row_to_claimed_job))
        .map_err(|e: tokio_postgres::Error| WorkerError::Database(e.to_string()))
}

fn fetch_jobs_sql(schema: &str, batch_size: i32, has_flags: bool) -> String {
    let flags_clause = if has_flags {
        "and ((flags ?| $3::text[]) is not true)"
    } else {
        ""
    };
    let dedupe_clause = if batch_size > 1 {
        "
, j as (
  select distinct on (job_queue_id, case when job_queue_id is null then id end)
      job_queue_id, priority, run_at, id
    from j_raw
    order by job_queue_id, case when job_queue_id is null then id end, priority asc, run_at asc
)"
    } else {
        ""
    };
    let j_cte_name = if batch_size > 1 { "j_raw" } else { "j" };

    // The columns are listed because a prepared statement stops working if its result changes, which
    // `select *` would do whenever a migration adds a column.
    format!(
        "with {j_cte_name} as (
  select jobs.job_queue_id, jobs.priority, jobs.run_at, jobs.id
    from \"{schema}\"._private_jobs as jobs
    where jobs.is_available = true
    and run_at <= now()
    and task_id = any($2::int[])
    and (
      jobs.job_queue_id is null
      or
      jobs.job_queue_id in (
        select id
        from \"{schema}\"._private_job_queues as job_queues
        where job_queues.is_available = true
        for update
        skip locked
      )
    )
    {flags_clause}
    order by priority asc, run_at asc
    limit {batch_size}
    for update
    skip locked
){dedupe_clause}
, q as (
  update \"{schema}\"._private_job_queues as job_queues
    set locked_by = $1::text, locked_at = now()
    from j
    where job_queues.id = j.job_queue_id
)
, locked as (
  update \"{schema}\"._private_jobs as jobs
    set attempts = jobs.attempts + 1, locked_by = $1::text, locked_at = now()
    from j
    where jobs.id = j.id
    returning jobs.*
)
select locked.id, locked.task_id, locked.job_queue_id, locked.payload, locked.run_at,
  locked.attempts, locked.max_attempts, locked.last_error, locked.created_at, locked.key,
  locked.priority, locked.flags,
  tasks.identifier as task_identifier, job_queues.queue_name as queue_name
from locked
left join \"{schema}\"._private_tasks as tasks on tasks.id = locked.task_id
left join \"{schema}\"._private_job_queues as job_queues on job_queues.id = locked.job_queue_id"
    )
}

/// Deletes one completed job that is not in a named queue. [`batch_complete_jobs`] works for any
/// job, but this is faster. Matches the queue-less case of upstream's `batchCompleteJobs`.
pub async fn complete_unqueued_job(
    client: &impl JobConnection,
    schema: &str,
    job_id: i64,
) -> Result<(), WorkerError> {
    client
        .execute_job(&complete_unqueued_job_sql(schema), &[(&job_id, Type::INT8)])
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(())
}

fn complete_unqueued_job_sql(schema: &str) -> String {
    format!("delete from \"{schema}\"._private_jobs where id = $1::bigint")
}

/// Deletes the given completed jobs (which must currently be locked by `worker_id`) and releases
/// any named queue they held. Reproduces upstream's `batchCompleteJobs`, except it always takes
/// the "has a queue" code path (a harmless no-op `update ... from j` for queue-less jobs) rather
/// than branching into two separate queries for queued/unqueued jobs purely as a performance
/// micro-optimisation — see `docs/deviations.md`.
///
/// Not to be confused with the `complete_jobs` *SQL function* (bound by
/// `pgworker_db::admin::complete_jobs`): that one operates on arbitrary job ids regardless of
/// which worker (if any) holds the lock, for admin tooling. This one is the runtime's own
/// claim-and-release protocol, scoped to the calling worker's own lock.
///
/// Given several jobs while other connections claim jobs one at a time, this may well wait until
/// Postgres detects a deadlock (1 second by default): use [`batch_complete_contended_jobs`] then.
pub async fn batch_complete_jobs(
    client: &impl JobConnection,
    schema: &str,
    worker_id: &str,
    job_ids: &[i64],
) -> Result<(), WorkerError> {
    if job_ids.is_empty() {
        return Ok(());
    }
    client
        .execute_job(
            &format!(
                "with j as (
  delete from \"{schema}\"._private_jobs as jobs
    using unnest($1::bigint[]) n(n)
    where id = n
    returning *
)
update \"{schema}\"._private_job_queues as job_queues
set locked_by = null, locked_at = null
from j
where job_queues.id = j.job_queue_id and job_queues.locked_by = $2::text"
            ),
            &[(&job_ids, Type::INT8_ARRAY), (&worker_id, Type::TEXT)],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(())
}

/// Like [`batch_complete_jobs`], without its risk of a deadlock, but slower.
///
/// Despite its `skip locked`, the query claiming jobs can wait for a transaction that deletes a job,
/// if that job was claimed after the query started, while it locks another job that was too. So a
/// transaction must not wait for the lock of a job once it has deleted or locked one, or it could be
/// waiting for a query that waits for it. Hence:
/// - this deletes several jobs without waiting for any, then those left one by one;
/// - [`complete_and_fetch_job`] deletes first, when it has no lock yet. Its claim is a separate
///   statement, which sees every job deleted before it started, so claims cannot form a cycle.
pub async fn batch_complete_contended_jobs(
    client: &impl JobConnection,
    schema: &str,
    worker_id: &str,
    job_ids: &[i64],
) -> Result<(), WorkerError> {
    let mut left = job_ids.to_vec();
    if left.len() > 1 {
        let deleted: HashSet<i64> = client
            .query_job(
                &format!(
                    "with completed as (
  select id from \"{schema}\"._private_jobs where id = any($1::bigint[])
    for update skip locked
), j as (
  delete from \"{schema}\"._private_jobs as jobs
    using completed
    where jobs.id = completed.id
    returning jobs.id, jobs.job_queue_id
), q as (
  update \"{schema}\"._private_job_queues as job_queues
    set locked_by = null, locked_at = null
    from j
    where job_queues.id = j.job_queue_id and job_queues.locked_by = $2::text
)
select id from j"
                ),
                &[(&job_ids, Type::INT8_ARRAY), (&worker_id, Type::TEXT)],
            )
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?
            .iter()
            .map(|row| row.get("id"))
            .collect();
        left.retain(|id| !deleted.contains(id));
    }
    for id in left {
        batch_complete_jobs(client, schema, worker_id, &[id]).await?;
    }
    Ok(())
}

/// One job's failure details, as passed to [`fail_jobs`].
#[derive(Debug, Clone)]
pub struct FailedJobSpec {
    pub job_id: i64,
    /// The job's `attempts` value *at the time it was claimed* (after `fetch_jobs` incremented
    /// it); used, like upstream, as an optimistic-concurrency check so a job that was somehow
    /// unlocked and reclaimed by someone else in the meantime isn't double-processed.
    pub attempts: i16,
    pub message: String,
    /// If set, replaces the job's payload (used by tasks that want to carry state into the next
    /// attempt); `None` leaves the payload untouched.
    pub replacement_payload: Option<Value>,
}

/// Marks the given jobs (which must currently be locked by `worker_id`) as failed: records
/// `last_error`, schedules the next attempt via the exponential back-off formula
/// `exp(least(attempts, 10))` seconds from `greatest(now(), run_at)`, releases the lock, and
/// releases any named queue the job held. If the job has now reached `max_attempts` it will
/// simply no longer be `is_available` (the generated column already accounts for this), matching
/// upstream's "permanently failed" semantics — there is no separate SQL path for that case.
/// Reproduces upstream's `batchFailJobs`.
pub async fn fail_jobs(
    client: &impl JobConnection,
    schema: &str,
    worker_id: &str,
    specs: &[FailedJobSpec],
) -> Result<(), WorkerError> {
    if specs.is_empty() {
        return Ok(());
    }
    let payload = serde_json::to_value(
        specs
            .iter()
            .map(|s| {
                let mut spec = serde_json::json!({
                    "jobId": s.job_id,
                    "attempts": s.attempts,
                    "message": s.message,
                });
                // Left out rather than sent as `null`: the query's `coalesce` only falls back to
                // the current payload when the key is missing (a JSON `null` is not an SQL one).
                if let Some(payload) = &s.replacement_payload {
                    spec["payload"] = payload.clone();
                }
                spec
            })
            .collect::<Vec<_>>(),
    )
    .map_err(|e| WorkerError::Database(e.to_string()))?;

    client
        .execute_job(
            &format!(
                "with j as (
update \"{schema}\"._private_jobs as jobs
set
last_error = (el->>'message'),
run_at = greatest(now(), run_at) + (exp(least(attempts, 10)) * interval '1 second'),
locked_by = null,
locked_at = null,
payload = coalesce(el->'payload', jobs.payload)
from json_array_elements($2::json) as els(el)
where id = (el->>'jobId')::bigint and locked_by = $1::text and attempts = (el->>'attempts')::int
returning *
)
update \"{schema}\"._private_job_queues as job_queues
set locked_by = null, locked_at = null
from j
where job_queues.id = j.job_queue_id and job_queues.locked_by = $1::text"
            ),
            &[(&worker_id, Type::TEXT), (&payload, Type::JSON)],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(())
}

/// Releases the given jobs (which must currently be locked by `worker_id`) back to the queue
/// *without* counting the attempt — `attempts` is decremented back to what it was before
/// `fetch_jobs` incremented it. Used only on forceful shutdown, when an in-flight task is aborted
/// before it could report success or failure, so the job can be picked up elsewhere without being
/// penalised. Reproduces upstream's `returnJobs`.
pub async fn return_jobs(
    client: &impl JobConnection,
    schema: &str,
    worker_id: &str,
    job_ids: &[i64],
) -> Result<(), WorkerError> {
    if job_ids.is_empty() {
        return Ok(());
    }
    client
        .execute_job(
            &format!(
                "with j as (
update \"{schema}\"._private_jobs as jobs
set attempts = greatest(0, attempts - 1), locked_by = null, locked_at = null
where id = any($2::bigint[]) and locked_by = $1::text
returning *
)
update \"{schema}\"._private_job_queues as job_queues
set locked_by = null, locked_at = null
from j
where job_queues.id = j.job_queue_id and job_queues.locked_by = $1::text"
            ),
            &[(&worker_id, Type::TEXT), (&job_ids, Type::INT8_ARRAY)],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(())
}

/// The stale-lock sweep: unlocks any job or named queue whose `locked_at` is more than 4 hours
/// old, matching the 4-hour bypass baked into the `complete_jobs`/`permanently_fail_jobs`/
/// `reschedule_jobs` SQL admin functions. Meant to be run periodically (every 8-10 minutes,
/// jittered across instances — see `PLAN.md` §6) by every running worker pool, so a killed
/// worker's jobs recover without manual intervention. Reproduces upstream's `resetLockedAt`.
pub async fn reset_locked_at(
    client: &tokio_postgres::Client,
    schema: &str,
) -> Result<(), WorkerError> {
    client
        .execute(
            &format!(
                "with j as (
update \"{schema}\"._private_jobs as jobs
set locked_at = null, locked_by = null, run_at = greatest(run_at, now())
where locked_at < now() - interval '4 hours'
)
update \"{schema}\"._private_job_queues as job_queues
set locked_at = null, locked_by = null
where locked_at < now() - interval '4 hours'"
            ),
            &[],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(())
}
