// Admin function parity: seeds identical jobs into both schemas, then runs the same
// complete_jobs/permanently_fail_jobs/reschedule_jobs/force_unlock_workers scenarios against both
// and diffs the results.
import { DATABASE_URL, GRAPHILE_WORKER_SCHEMA, PGWORKER_SCHEMA } from "./lib/env.mjs";
import { withClient } from "./lib/pg.mjs";

const IGNORED_COLUMNS = new Set([
  "id",
  "created_at",
  "updated_at",
  "locked_at",
  "task_id",
  "job_queue_id",
  // run_at defaults to now() for jobs that were never explicitly rescheduled, which legitimately
  // differs by a few milliseconds between the two schemas; the rescheduled job's run_at (set to
  // an explicit literal timestamp) is asserted separately below instead.
  "run_at",
]);

async function resetData(client, schema) {
  await client.query(
    `truncate table ${schema}._private_jobs, ${schema}._private_job_queues, ${schema}._private_tasks restart identity cascade`,
  );
}

async function fetchJobs(client, schema) {
  const { rows } = await client.query(
    `select jobs.*, tasks.identifier as task_identifier
     from ${schema}._private_jobs jobs
     left join ${schema}._private_tasks tasks on tasks.id = jobs.task_id
     order by jobs.key nulls last, jobs.id`,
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

/** Seeds 4 jobs with distinct keys, returning `{ key -> id }` per schema. */
async function seedJobs(client, schema) {
  await resetData(client, schema);
  const ids = {};
  for (const key of ["to-complete", "to-permafail", "to-reschedule", "to-unlock"]) {
    const { rows } = await client.query(`select (${schema}.add_job($1, null, null, null, null, $2)).id as id`, [
      "admin_task",
      key,
    ]);
    ids[key] = rows[0].id;
  }
  // Simulate a worker holding a lock on the "to-unlock" job, as force_unlock_workers expects.
  await client.query(
    `update ${schema}._private_jobs set locked_at = now(), locked_by = 'stale-worker' where id = $1`,
    [ids["to-unlock"]],
  );
  return ids;
}

async function runAdminOps(client, schema, ids) {
  await client.query(`select ${schema}.complete_jobs($1::bigint[])`, [[ids["to-complete"]]]);
  await client.query(`select ${schema}.permanently_fail_jobs($1::bigint[], $2)`, [
    [ids["to-permafail"]],
    "conformance test failure",
  ]);
  await client.query(
    `select ${schema}.reschedule_jobs($1::bigint[], $2::timestamptz, $3::int, $4::int, $5::int)`,
    [[ids["to-reschedule"]], "2030-06-15T00:00:00Z", 7, null, null],
  );
  await client.query(`select ${schema}.force_unlock_workers($1::text[])`, [["stale-worker"]]);
}

export async function adminParity() {
  return withClient(DATABASE_URL, async (client) => {
    const gwIds = await seedJobs(client, GRAPHILE_WORKER_SCHEMA);
    const pwIds = await seedJobs(client, PGWORKER_SCHEMA);
    await runAdminOps(client, GRAPHILE_WORKER_SCHEMA, gwIds);
    await runAdminOps(client, PGWORKER_SCHEMA, pwIds);

    const gwJobs = await fetchJobs(client, GRAPHILE_WORKER_SCHEMA);
    const pwJobs = await fetchJobs(client, PGWORKER_SCHEMA);

    let ok = true;
    const pwRunAt = (
      await client.query(`select run_at from ${PGWORKER_SCHEMA}._private_jobs where key = 'to-reschedule'`)
    ).rows[0]?.run_at?.toISOString();
    const gwRunAt = (
      await client.query(`select run_at from ${GRAPHILE_WORKER_SCHEMA}._private_jobs where key = 'to-reschedule'`)
    ).rows[0]?.run_at?.toISOString();
    if (gwRunAt === pwRunAt && gwRunAt === "2030-06-15T00:00:00.000Z") {
      console.log(`✅ reschedule_jobs run_at matches (${gwRunAt})`);
    } else {
      ok = false;
      console.error(`❌ reschedule_jobs run_at mismatch: graphile_worker=${gwRunAt} pgworker=${pwRunAt}`);
    }

    if (JSON.stringify(gwJobs) === JSON.stringify(pwJobs)) {
      console.log(`✅ admin function results match (${gwJobs.length} remaining row(s))`);
      return ok;
    }
    console.error("❌ admin function results mismatch");
    console.error(`  graphile_worker: ${JSON.stringify(gwJobs)}`);
    console.error(`  pgworker:        ${JSON.stringify(pwJobs)}`);
    return false;
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  adminParity().then((ok) => {
    process.exitCode = ok ? 0 : 1;
  });
}
