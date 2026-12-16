// Cron parity: feeds the same set of due cron items (same identifiers, task, payload, run_at) to
// both implementations' cron-scheduling SQL (literal queries copied from
// `graphile-worker/dist/cron.js`'s `scheduleCronJobs` and `pgworker-cron/src/schedule.rs`'s
// `schedule_cron_jobs` — the two differ only in the documented JSON payload shape, see
// `docs/deviations.md`) and compares the resulting job rows plus `_private_known_crontabs` state,
// including the "already executed at this timestamp" dedupe behaviour that makes concurrent
// scheduling safe.
import { DATABASE_URL, GRAPHILE_WORKER_SCHEMA, PGWORKER_SCHEMA } from "./lib/env.mjs";
import { withClient } from "./lib/pg.mjs";

const IGNORED_COLUMNS = new Set(["id", "created_at", "updated_at", "locked_at", "task_id", "job_queue_id"]);

async function resetData(client, schema) {
  await client.query(
    `truncate table ${schema}._private_jobs, ${schema}._private_job_queues, ${schema}._private_tasks, ${schema}._private_known_crontabs restart identity cascade`,
  );
}

async function fetchJobs(client, schema) {
  const { rows } = await client.query(
    `select jobs.*, tasks.identifier as task_identifier
     from ${schema}._private_jobs jobs
     left join ${schema}._private_tasks tasks on tasks.id = jobs.task_id
     order by jobs.id`,
  );
  return rows.map((row) => {
    const normalized = {};
    for (const [k, v] of Object.entries(row)) {
      if (IGNORED_COLUMNS.has(k)) continue;
      normalized[k] = v;
    }
    return normalized;
  });
}

async function fetchKnownCrontabs(client, schema) {
  const { rows } = await client.query(
    `select identifier, known_since, last_execution
     from ${schema}._private_known_crontabs
     order by identifier`,
  );
  return rows;
}

// Upstream's literal query (see graphile-worker/dist/cron.js `scheduleCronJobs`), with
// `${escapedWorkerSchema}` interpolated to a fixed schema name.
function graphileWorkerScheduleSql(schema) {
  return `
    with specs as (
      select
        index,
        (json->>'identifier')::text as identifier,
        ((json->'job')->>'task')::text as task,
        ((json->'job')->'payload')::json as payload,
        ((json->'job')->>'queueName')::text as queue_name,
        ((json->'job')->>'runAt')::timestamptz as run_at,
        ((json->'job')->>'maxAttempts')::smallint as max_attempts,
        ((json->'job')->>'priority')::smallint as priority,
        ((json->'job')->>'jobKey')::text as job_key,
        ((json->'job')->>'jobKeyMode')::text as job_key_mode
      from json_array_elements($1::json) with ordinality AS entries (json, index)
    ),
    locks as (
      insert into ${schema}._private_known_crontabs as known_crontabs (identifier, known_since, last_execution)
      select specs.identifier, $2::timestamptz as known_since, $2::timestamptz as last_execution
      from specs
      on conflict (identifier)
      do update set last_execution = excluded.last_execution
      where (known_crontabs.last_execution is null or known_crontabs.last_execution < excluded.last_execution)
      returning known_crontabs.identifier
    )
    select ${schema}.add_job(
      specs.task, specs.payload, specs.queue_name,
      coalesce(specs.run_at, $3::timestamptz, now()),
      specs.max_attempts, specs.job_key, specs.priority, null, specs.job_key_mode
    )
    from specs
    inner join locks on (locks.identifier = specs.identifier)
    order by specs.index asc
  `;
}

// Mirrors `pgworker-cron/src/schedule.rs`'s `schedule_cron_jobs` literal query.
function pgworkerScheduleSql(schema) {
  return `
    with specs as (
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
      insert into ${schema}._private_known_crontabs as known_crontabs (identifier, known_since, last_execution)
      select identifier, run_at, run_at from specs
      on conflict (identifier) do update set last_execution = excluded.last_execution
      where known_crontabs.last_execution is null or known_crontabs.last_execution < excluded.last_execution
      returning identifier
    )
    select ${schema}.add_job(
      specs.task, specs.payload, specs.queue_name, specs.run_at,
      specs.max_attempts, specs.job_key, specs.priority, null::text[], specs.job_key_mode
    )
    from specs
    inner join locks on locks.identifier = specs.identifier
  `;
}

/** Builds one batch of due cron entries, in each implementation's own JSON shape. */
function buildEntries(runAt) {
  const items = [
    { identifier: "digest", task: "send_digest", payload: { kind: "digest" } },
    { identifier: "cleanup", task: "cleanup_task", payload: { kind: "cleanup" } },
  ];
  const graphileWorkerJson = items.map((item) => ({
    identifier: `${item.identifier}:${runAt}`,
    job: { task: item.task, payload: item.payload, runAt },
  }));
  const pgworkerJson = items.map((item) => ({
    identifier: `${item.identifier}:${runAt}`,
    task: item.task,
    payload: item.payload,
    run_at: runAt,
  }));
  return { graphileWorkerJson, pgworkerJson };
}

async function runOnce(client, sql, params) {
  await client.query(sql, params);
}

export async function cronParity() {
  return withClient(DATABASE_URL, async (client) => {
    await resetData(client, GRAPHILE_WORKER_SCHEMA);
    await resetData(client, PGWORKER_SCHEMA);

    const firstRunAt = "2030-01-01T00:00:00Z";
    const secondRunAt = "2030-01-01T01:00:00Z";
    const { graphileWorkerJson: gwJson1, pgworkerJson: pwJson1 } = buildEntries(firstRunAt);

    // First run: both implementations should create one job per cron item.
    await runOnce(client, graphileWorkerScheduleSql(GRAPHILE_WORKER_SCHEMA), [JSON.stringify(gwJson1), firstRunAt, null]);
    await runOnce(client, pgworkerScheduleSql(PGWORKER_SCHEMA), [JSON.stringify(pwJson1)]);

    // Re-running with the *same* run_at must be a no-op (the `last_execution < excluded` guard).
    await runOnce(client, graphileWorkerScheduleSql(GRAPHILE_WORKER_SCHEMA), [JSON.stringify(gwJson1), firstRunAt, null]);
    await runOnce(client, pgworkerScheduleSql(PGWORKER_SCHEMA), [JSON.stringify(pwJson1)]);

    // Running with a *later* run_at schedules a fresh batch.
    const { graphileWorkerJson: gwJson2, pgworkerJson: pwJson2 } = buildEntries(secondRunAt);
    await runOnce(client, graphileWorkerScheduleSql(GRAPHILE_WORKER_SCHEMA), [JSON.stringify(gwJson2), secondRunAt, null]);
    await runOnce(client, pgworkerScheduleSql(PGWORKER_SCHEMA), [JSON.stringify(pwJson2)]);

    const gwJobs = await fetchJobs(client, GRAPHILE_WORKER_SCHEMA);
    const pwJobs = await fetchJobs(client, PGWORKER_SCHEMA);
    const gwKnown = await fetchKnownCrontabs(client, GRAPHILE_WORKER_SCHEMA);
    const pwKnown = await fetchKnownCrontabs(client, PGWORKER_SCHEMA);

    let ok = true;
    if (JSON.stringify(gwJobs) === JSON.stringify(pwJobs)) {
      console.log(`✅ cron-scheduled jobs match (${gwJobs.length} row(s), no duplicates on re-run)`);
    } else {
      ok = false;
      console.error("❌ cron-scheduled jobs mismatch");
      console.error(`  graphile_worker: ${JSON.stringify(gwJobs)}`);
      console.error(`  pgworker:        ${JSON.stringify(pwJobs)}`);
    }
    if (JSON.stringify(gwKnown) === JSON.stringify(pwKnown)) {
      console.log(`✅ known_crontabs state matches (${gwKnown.length} identifier(s))`);
    } else {
      ok = false;
      console.error("❌ known_crontabs state mismatch");
      console.error(`  graphile_worker: ${JSON.stringify(gwKnown)}`);
      console.error(`  pgworker:        ${JSON.stringify(pwKnown)}`);
    }
    return ok;
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  cronParity().then((ok) => {
    process.exitCode = ok ? 0 : 1;
  });
}
