// Cleanup parity: exercises graphile-worker's 3 raw cleanup DELETE statements (no SQL function
// exists for cleanup in either implementation — see `cleanup.js` upstream and
// `pgworker-db::admin::cleanup`) against seeded fixtures covering every task
// (DELETE_PERMAFAILED_JOBS, GC_TASK_IDENTIFIERS, GC_JOB_QUEUES) and diffs the resulting tables.
import { DATABASE_URL, GRAPHILE_WORKER_SCHEMA, PGWORKER_SCHEMA } from "./lib/env.mjs";
import { withClient } from "./lib/pg.mjs";

async function resetData(client, schema) {
  await client.query(
    `truncate table ${schema}._private_jobs, ${schema}._private_job_queues, ${schema}._private_tasks restart identity cascade`,
  );
}

/** Seeds: one permafailed+unlocked job (deletable), one locked permafailed job (kept, locked),
 * one orphan task (no jobs reference it, deletable), one referenced task (kept), one orphan queue
 * (deletable), one referenced queue (kept). */
async function seedFixture(client, schema) {
  await resetData(client, schema);
  await client.query(`select ${schema}.add_job('referenced_task', null, 'referenced_queue', null, 1, 'keep-me')`);
  await client.query(`select ${schema}.add_job('orphan_task', null, null, null, 1, 'permafail-unlocked')`);
  await client.query(
    `update ${schema}._private_jobs set attempts = max_attempts where key = 'permafail-unlocked'`,
  );
  await client.query(`select ${schema}.add_job('locked_permafail_task', null, null, null, 1, 'permafail-locked')`);
  await client.query(
    `update ${schema}._private_jobs set attempts = max_attempts, locked_at = now(), locked_by = 'w1'
     where key = 'permafail-locked'`,
  );
  // An orphan queue with no referencing job: insert directly since add_job always links one.
  await client.query(`insert into ${schema}._private_job_queues (queue_name) values ('orphan_queue')`);
}

async function runCleanup(client, schema) {
  await client.query(
    `delete from ${schema}._private_jobs as jobs where attempts = max_attempts and locked_at is null`,
  );
  await client.query(
    `delete from ${schema}._private_tasks as tasks
     where tasks.id not in (select jobs.task_id from ${schema}._private_jobs as jobs)
     and tasks.identifier <> all ($1::text[])`,
    [[]],
  );
  await client.query(
    `delete from ${schema}._private_job_queues as job_queues
     where locked_at is null and id not in (
       select job_queue_id from ${schema}._private_jobs as jobs where job_queue_id is not null
     )`,
  );
}

async function fetchState(client, schema) {
  const tasks = await client.query(`select identifier from ${schema}._private_tasks order by identifier`);
  const queues = await client.query(`select queue_name from ${schema}._private_job_queues order by queue_name`);
  const jobs = await client.query(`select key from ${schema}._private_jobs order by key`);
  return {
    tasks: tasks.rows.map((r) => r.identifier),
    queues: queues.rows.map((r) => r.queue_name),
    jobs: jobs.rows.map((r) => r.key),
  };
}

export async function cleanupParity() {
  return withClient(DATABASE_URL, async (client) => {
    await seedFixture(client, GRAPHILE_WORKER_SCHEMA);
    await seedFixture(client, PGWORKER_SCHEMA);
    await runCleanup(client, GRAPHILE_WORKER_SCHEMA);
    await runCleanup(client, PGWORKER_SCHEMA);

    const gwState = await fetchState(client, GRAPHILE_WORKER_SCHEMA);
    const pwState = await fetchState(client, PGWORKER_SCHEMA);

    if (JSON.stringify(gwState) === JSON.stringify(pwState)) {
      console.log(`✅ cleanup results match: ${JSON.stringify(gwState)}`);
      return true;
    }
    console.error("❌ cleanup results mismatch");
    console.error(`  graphile_worker: ${JSON.stringify(gwState)}`);
    console.error(`  pgworker:        ${JSON.stringify(pwState)}`);
    return false;
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  cleanupParity().then((ok) => {
    process.exitCode = ok ? 0 : 1;
  });
}
