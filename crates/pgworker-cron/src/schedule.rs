//! Backfill-on-startup and the distributed-safe scheduling query, reproducing upstream
//! `cron.ts`'s `registerAndBackfillItems`/`scheduleCronJobs`/`runCron`.
//!
//! The key property these two pieces give us: **running N worker instances with the same
//! crontab schedules every job exactly once**, with no leader election or external locking.
//! [`schedule_cron_jobs`] gets this "for free" from a single `INSERT ... ON CONFLICT ... WHERE
//! ... RETURNING` on `_private_known_crontabs`'s primary key: whichever instance's row update
//! actually advances `last_execution` is the one that proceeds to call `add_job`, and Postgres's
//! row lock means only one of two concurrent callers for the same `(identifier, run_at)` can
//! ever win.

use std::collections::HashMap;

use chrono::{DateTime, Duration, Timelike, Utc};
use pgworker_types::WorkerError;
use serde_json::{Map, Value};
use tokio_postgres::Client;

use crate::matcher::TimestampDigest;
use crate::parse::{ParsedCronItem, merge_cron_payload};

/// One job to be scheduled via the distributed-safe path: either a live firing or a backfilled
/// one (`backfilled` only affects the `_cron.backfilled` payload flag, not the scheduling logic).
#[derive(Debug, Clone)]
struct CronJobEntry {
    identifier: String,
    task: String,
    payload: Value,
    queue_name: Option<String>,
    run_at: DateTime<Utc>,
    max_attempts: Option<i16>,
    priority: Option<i16>,
    job_key: Option<String>,
    job_key_mode: Option<String>,
}

fn build_entry(item: &ParsedCronItem, run_at: DateTime<Utc>, backfilled: bool) -> CronJobEntry {
    let ts = run_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    CronJobEntry {
        identifier: item.identifier.clone(),
        task: item.task.clone(),
        payload: merge_cron_payload(&item.payload, &ts, backfilled),
        queue_name: item.options.queue_name.clone(),
        run_at,
        max_attempts: item.options.max_attempts,
        priority: item.options.priority,
        job_key: item.options.job_key.clone(),
        job_key_mode: item.options.job_key_mode.map(|m| m.as_str().to_string()),
    }
}

fn entries_to_json(entries: &[CronJobEntry]) -> Value {
    Value::Array(
        entries
            .iter()
            .map(|e| {
                let mut map = Map::new();
                map.insert(
                    "identifier".to_string(),
                    Value::String(e.identifier.clone()),
                );
                map.insert("task".to_string(), Value::String(e.task.clone()));
                map.insert("payload".to_string(), e.payload.clone());
                map.insert(
                    "queue_name".to_string(),
                    e.queue_name
                        .clone()
                        .map(Value::String)
                        .unwrap_or(Value::Null),
                );
                map.insert("run_at".to_string(), Value::String(e.run_at.to_rfc3339()));
                map.insert(
                    "max_attempts".to_string(),
                    e.max_attempts.map(Value::from).unwrap_or(Value::Null),
                );
                map.insert(
                    "priority".to_string(),
                    e.priority.map(Value::from).unwrap_or(Value::Null),
                );
                map.insert(
                    "job_key".to_string(),
                    e.job_key.clone().map(Value::String).unwrap_or(Value::Null),
                );
                map.insert(
                    "job_key_mode".to_string(),
                    e.job_key_mode
                        .clone()
                        .map(Value::String)
                        .unwrap_or(Value::Null),
                );
                Value::Object(map)
            })
            .collect(),
    )
}

/// Schedules every entry in `entries` via a single distributed-safe statement, returning the
/// number of jobs actually created. See the module docs for how the safety works; in short, if
/// two instances call this concurrently for the same `(identifier, run_at)`, only one of them
/// will see its row in `returning identifier` and thus only one `add_job` call will happen.
async fn schedule_cron_jobs(
    client: &Client,
    schema: &str,
    entries: &[CronJobEntry],
) -> Result<u64, WorkerError> {
    if entries.is_empty() {
        return Ok(0);
    }
    let json = entries_to_json(entries);
    let rows = client
        .query(
            &format!(
                "with specs as (
                   select
                     rec->>'identifier' as identifier,
                     rec->>'task' as task,
                     (rec->'payload')::json as payload,
                     rec->>'queue_name' as queue_name,
                     (rec->>'run_at')::timestamptz as run_at,
                     (rec->>'max_attempts')::smallint as max_attempts,
                     (rec->>'priority')::smallint as priority,
                     rec->>'job_key' as job_key,
                     rec->>'job_key_mode' as job_key_mode
                   from json_array_elements($1::json) as rec
                 ),
                 locks as (
                   insert into \"{schema}\"._private_known_crontabs as known_crontabs (identifier, known_since, last_execution)
                   select identifier, run_at, run_at from specs
                   on conflict (identifier) do update set last_execution = excluded.last_execution
                   where known_crontabs.last_execution is null or known_crontabs.last_execution < excluded.last_execution
                   returning identifier
                 )
                 select \"{schema}\".add_job(
                   specs.task,
                   specs.payload,
                   specs.queue_name,
                   specs.run_at,
                   specs.max_attempts,
                   specs.job_key,
                   specs.priority,
                   null::text[],
                   specs.job_key_mode
                 )
                 from specs
                 inner join locks on locks.identifier = specs.identifier"
            ),
            &[&json],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(rows.len() as u64)
}

/// `(known_since, last_execution)` for one already-registered identifier, as stored in
/// `_private_known_crontabs`.
struct KnownCrontab {
    known_since: DateTime<Utc>,
    last_execution: Option<DateTime<Utc>>,
}

async fn load_known_crontabs(
    client: &Client,
    schema: &str,
    identifiers: &[String],
) -> Result<HashMap<String, KnownCrontab>, WorkerError> {
    let rows = client
        .query(
            &format!(
                "select identifier, known_since, last_execution
                 from \"{schema}\"._private_known_crontabs
                 where identifier = any($1::text[])"
            ),
            &[&identifiers],
        )
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let identifier: String = row.get("identifier");
            (
                identifier,
                KnownCrontab {
                    known_since: row.get("known_since"),
                    last_execution: row.get("last_execution"),
                },
            )
        })
        .collect())
}

/// Rounds `ts` up to the next whole minute (or returns it unchanged if already on a minute
/// boundary), matching upstream's `nextTick`/backfill start-time computation.
pub(crate) fn round_up_to_minute(ts: DateTime<Utc>) -> DateTime<Utc> {
    let truncated = ts
        .with_second(0)
        .and_then(|t| t.with_nanosecond(0))
        .unwrap_or(ts);
    if truncated == ts {
        truncated
    } else {
        truncated + Duration::minutes(1)
    }
}

/// Registers every item not yet present in `_private_known_crontabs` (with no backfill, matching
/// upstream: a cron item never backfills the very first time it's seen), then backfills every
/// already-known item whose `?fill=` period covers any missed minute between its
/// `last_execution`/`known_since` and `now`. Must run once, serially, before the main
/// [`CronRunner`] loop starts ticking live — see the module docs for why.
pub async fn register_and_backfill(
    client: &Client,
    schema: &str,
    items: &[ParsedCronItem],
    now: DateTime<Utc>,
) -> Result<(), WorkerError> {
    if items.is_empty() {
        return Ok(());
    }
    let identifiers: Vec<String> = items.iter().map(|i| i.identifier.clone()).collect();
    let known = load_known_crontabs(client, schema, &identifiers).await?;

    let newly_known: Vec<&String> = identifiers
        .iter()
        .filter(|id| !known.contains_key(id.as_str()))
        .collect();
    if !newly_known.is_empty() {
        client
            .execute(
                &format!(
                    "insert into \"{schema}\"._private_known_crontabs (identifier, known_since)
                     select u, $2 from unnest($1::text[]) as u
                     on conflict do nothing"
                ),
                &[&newly_known, &now],
            )
            .await
            .map_err(|e| WorkerError::Database(e.to_string()))?;
    }

    // `not_before`, per backfillable item: the earliest timestamp we're allowed to backfill from.
    let mut not_before: HashMap<&str, DateTime<Utc>> = HashMap::new();
    let mut largest_backfill = Duration::zero();
    for item in items {
        if item.options.backfill_period <= Duration::zero() {
            continue;
        }
        let Some(known_crontab) = known.get(item.identifier.as_str()) else {
            // Brand-new identifier: no backfill on first sight, matching upstream.
            continue;
        };
        let start = known_crontab
            .last_execution
            .unwrap_or(known_crontab.known_since);
        not_before.insert(item.identifier.as_str(), start);
        if item.options.backfill_period > largest_backfill {
            largest_backfill = item.options.backfill_period;
        }
    }

    let Some(earliest_start) = not_before.values().min().copied() else {
        return Ok(());
    };

    // Nothing is backfilled from before `earliest_start`, so a very long `?fill=` must not make
    // the loop below walk through (or the subtraction overflow on) all the time before it.
    let window_start = now
        .checked_sub_signed(largest_backfill)
        .map_or(earliest_start, |start| start.max(earliest_start));
    let mut ts = round_up_to_minute(window_start);
    // Schedule one minute's worth of entries at a time (rather than batching the whole backfill
    // window into a single statement): the same identifier legitimately recurs across multiple
    // backfilled minutes, and a single `INSERT ... ON CONFLICT DO UPDATE` cannot affect the same
    // row twice, so each minute must be its own statement. This also matches upstream's own
    // requirement that the loop run serially: each minute's call advances `last_execution` in
    // the database before the next minute is considered, which is what lets a concurrent
    // instance's own backfill pick up from the right point instead of racing ahead.
    while ts <= now {
        let digest = TimestampDigest::from_utc(ts);
        let mut entries = Vec::new();
        for item in items {
            let Some(start) = not_before.get(item.identifier.as_str()) else {
                continue;
            };
            if item.options.backfill_period > Duration::zero()
                && now - ts <= item.options.backfill_period
                && ts >= *start
                && item.cron_match.matches(&digest)
            {
                entries.push(build_entry(item, ts, true));
            }
        }
        schedule_cron_jobs(client, schema, &entries).await?;
        ts += Duration::minutes(1);
    }

    Ok(())
}

/// Computes every item whose pattern fires at exactly `ts` and schedules them (non-backfilled).
/// Called once per minute by [`crate::CronRunner::run`]; exposed separately for tests that need a
/// single deterministic tick.
pub async fn tick(
    client: &Client,
    schema: &str,
    items: &[ParsedCronItem],
    ts: DateTime<Utc>,
) -> Result<u64, WorkerError> {
    let digest = TimestampDigest::from_utc(ts);
    let entries: Vec<CronJobEntry> = items
        .iter()
        .filter(|item| item.cron_match.matches(&digest))
        .map(|item| build_entry(item, ts, false))
        .collect();
    schedule_cron_jobs(client, schema, &entries).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn rounds_up_to_minute_boundary() {
        let ts = Utc.with_ymd_and_hms(2024, 1, 1, 10, 30, 15).unwrap();
        let rounded = round_up_to_minute(ts);
        assert_eq!(
            rounded,
            Utc.with_ymd_and_hms(2024, 1, 1, 10, 31, 0).unwrap()
        );
    }

    #[test]
    fn leaves_exact_minute_unchanged() {
        let ts = Utc.with_ymd_and_hms(2024, 1, 1, 10, 31, 0).unwrap();
        assert_eq!(round_up_to_minute(ts), ts);
    }
}
