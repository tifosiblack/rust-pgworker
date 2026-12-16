// Behavioural corpus: replays a scripted set of add_job/add_jobs/remove_job calls — covering
// every job_key_mode branch, array-payload merging, queue serialization, and priority ordering —
// identically against both schemas and asserts the resulting job rows match (modulo
// timestamps/ids, which are allowed to differ since each schema's jobs are physically distinct
// rows created at slightly different wall-clock instants).
import { DATABASE_URL, GRAPHILE_WORKER_SCHEMA, PGWORKER_SCHEMA } from "./lib/env.mjs";
import { withClient } from "./lib/pg.mjs";

/** Columns that are allowed to differ between the two schemas (physical identity/timing only). */
const IGNORED_COLUMNS = new Set(["id", "created_at", "updated_at", "locked_at"]);

async function resetData(client, schema) {
  await client.query(
    `truncate table ${schema}._private_jobs, ${schema}._private_job_queues, ${schema}._private_tasks restart identity cascade`,
  );
}

async function fetchJobs(client, schema, extraIgnored) {
  const { rows } = await client.query(
    `select jobs.*, tasks.identifier as task_identifier, queues.queue_name
     from ${schema}._private_jobs jobs
     left join ${schema}._private_tasks tasks on tasks.id = jobs.task_id
     left join ${schema}._private_job_queues queues on queues.id = jobs.job_queue_id
     order by jobs.key nulls last, jobs.id`,
  );
  return rows.map((row) => {
    const normalized = {};
    for (const [k, v] of Object.entries(row)) {
      if (IGNORED_COLUMNS.has(k) || extraIgnored.has(k) || k === "task_id" || k === "job_queue_id")
        continue;
      normalized[k] = v;
    }
    return normalized;
  });
}

async function runScenario(client, schema, calls, extraIgnored) {
  await resetData(client, schema);
  for (const call of calls) {
    await client.query(call.sql.replaceAll("SCHEMA", schema), call.params);
  }
  return fetchJobs(client, schema, extraIgnored);
}

const SCENARIOS = [
  {
    name: "add_job defaults",
    // run_at defaults to now(), called at slightly different instants per schema.
    ignoreRunAt: true,
    calls: [{ sql: "select SCHEMA.add_job($1)", params: ["task_a"] }],
  },
  {
    name: "add_job with explicit fields",
    calls: [
      {
        sql: "select SCHEMA.add_job($1, $2::json, $3, $4::timestamptz, $5, $6, $7, $8::text[])",
        params: [
          "task_b",
          JSON.stringify({ hello: "world" }),
          "my-queue",
          "2030-01-01T00:00:00Z",
          3,
          null,
          10,
          ["flag_a", "flag_b"],
        ],
      },
    ],
  },
  {
    name: "job_key_mode=replace overwrites payload and run_at (default mode)",
    calls: [
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, $3::timestamptz, null, $4)",
        params: ["task_c", JSON.stringify({ n: 1 }), "2030-01-01T00:00:00Z", "dedupe-key"],
      },
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, $3::timestamptz, null, $4)",
        params: ["task_c", JSON.stringify({ n: 2 }), "2031-01-01T00:00:00Z", "dedupe-key"],
      },
    ],
  },
  {
    name: "job_key_mode=preserve_run_at keeps first run_at, replaces payload",
    calls: [
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, $3::timestamptz, null, $4, null, null, $5)",
        params: [
          "task_d",
          JSON.stringify({ n: 1 }),
          "2030-01-01T00:00:00Z",
          "preserve-key",
          "preserve_run_at",
        ],
      },
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, $3::timestamptz, null, $4, null, null, $5)",
        params: [
          "task_d",
          JSON.stringify({ n: 2 }),
          "2031-01-01T00:00:00Z",
          "preserve-key",
          "preserve_run_at",
        ],
      },
    ],
  },
  {
    name: "job_key_mode=preserve_run_at merges array payloads",
    calls: [
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, $3::timestamptz, null, $4, null, null, $5)",
        params: [
          "task_e",
          JSON.stringify([{ id: 1 }]),
          "2030-01-01T00:00:00Z",
          "batch-key",
          "preserve_run_at",
        ],
      },
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, $3::timestamptz, null, $4, null, null, $5)",
        params: [
          "task_e",
          JSON.stringify([{ id: 2 }]),
          "2099-01-01T00:00:00Z",
          "batch-key",
          "preserve_run_at",
        ],
      },
    ],
  },
  {
    name: "job_key_mode=unsafe_dedupe is a no-op when the job already exists",
    ignoreRunAt: true,
    calls: [
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, null, null, $3, null, null, $4)",
        params: ["task_f", JSON.stringify({ n: 1 }), "unsafe-key", "unsafe_dedupe"],
      },
      {
        sql: "select SCHEMA.add_job($1, $2::json, null, null, null, $3, null, null, $4)",
        params: ["task_f", JSON.stringify({ n: 2 }), "unsafe-key", "unsafe_dedupe"],
      },
    ],
  },
  {
    name: "add_jobs batch insert with mixed queues and priorities",
    ignoreRunAt: true,
    calls: [
      {
        sql: `select SCHEMA.add_jobs(array[
          row('task_g', '{"i":1}'::json, 'queue-1', null, null, null, 5, null)::SCHEMA.job_spec,
          row('task_h', '{"i":2}'::json, null, null, null, null, -5, null)::SCHEMA.job_spec
        ])`,
        params: [],
      },
    ],
  },
  {
    name: "remove_job deletes an unlocked job by key",
    calls: [
      {
        sql: "select SCHEMA.add_job($1, null, null, null, null, $2)",
        params: ["task_i", "removable-key"],
      },
      { sql: "select SCHEMA.remove_job($1)", params: ["removable-key"] },
    ],
  },
];

function deepEqualJson(a, b) {
  return JSON.stringify(a) === JSON.stringify(b);
}

export async function behavioralCorpus() {
  return withClient(DATABASE_URL, async (client) => {
    let allOk = true;
    for (const scenario of SCENARIOS) {
      const extraIgnored = new Set(scenario.ignoreRunAt ? ["run_at"] : []);
      const gwRows = await runScenario(client, GRAPHILE_WORKER_SCHEMA, scenario.calls, extraIgnored);
      const pwRows = await runScenario(client, PGWORKER_SCHEMA, scenario.calls, extraIgnored);
      const ok = deepEqualJson(gwRows, pwRows);
      allOk &&= ok;
      if (ok) {
        console.log(`✅ ${scenario.name} (${gwRows.length} row(s))`);
      } else {
        console.error(`❌ ${scenario.name}`);
        console.error(`  graphile_worker: ${JSON.stringify(gwRows)}`);
        console.error(`  pgworker:        ${JSON.stringify(pwRows)}`);
      }
    }
    return allOk;
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  behavioralCorpus().then((ok) => {
    process.exitCode = ok ? 0 : 1;
  });
}
