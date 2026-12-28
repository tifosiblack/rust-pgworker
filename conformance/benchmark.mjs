// Compares the performance of graphile-worker and rust-pgworker on the same PostgreSQL server:
// jobs per second, latency from add_job to the start of the task, CPU time and memory. The method
// and the results are in ../docs/benchmarks.md. It is not part of `npm run compare`, as its output
// depends on the machine.
//
//   node benchmark.mjs [--runs 5] [--scale 1] [--json results.json]
//
// It empties the job tables of both schemas: run it on a database of its own.
import { spawn } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";

import {
  CONFORMANCE_DIR,
  DATABASE_URL,
  GRAPHILE_WORKER_SCHEMA,
  PGWORKER_SCHEMA,
  REPO_ROOT,
} from "./lib/env.mjs";
import { withClient } from "./lib/pg.mjs";

const { values: args } = parseArgs({
  options: {
    runs: { type: "string", default: "5" },
    scale: { type: "string", default: "1" },
    json: { type: "string" },
  },
});
const RUNS = Number(args.runs);
const LATENCY_SAMPLES = 500;
const TIMEOUT_MS = 120_000;

const release = (...file) => path.join(REPO_ROOT, "target", "release", ...file);
const BENCH_DIR = path.join(CONFORMANCE_DIR, "bench");

const WORKERS = {
  "graphile-worker": {
    schema: GRAPHILE_WORKER_SCHEMA,
    command: () => [process.execPath, path.join(BENCH_DIR, "graphile-worker.mjs")],
  },
  "rust-pgworker, Rust tasks": {
    schema: PGWORKER_SCHEMA,
    command: () => [release("examples", "bench_worker")],
  },
  "rust-pgworker, Node.js tasks": {
    schema: PGWORKER_SCHEMA,
    noLocalQueue: true, // the CLI has no option for it
    command: ({ concurrency }) => [
      release("pgworker"),
      ...["--task-directory", path.join(BENCH_DIR, "tasks")],
      ...["--runtime", process.execPath],
      ...["--jobs", concurrency, "--max-pool-size", concurrency + 1],
    ],
  },
};

// "4 × 10" is 4 processes with 10 concurrent jobs each. Together, the pools (concurrency + 1) have to
// fit in the 100 connections that PostgreSQL accepts by default.
const THROUGHPUT = [
  { name: "1 job at a time", concurrency: 1, jobs: 5_000 },
  { name: "10 concurrent jobs", concurrency: 10, jobs: 20_000 },
  { name: "24 concurrent jobs", concurrency: 24, jobs: 20_000 },
  { name: "24, batching", concurrency: 24, localQueue: 500, jobs: 50_000 },
  { name: "4 × 10, batching", concurrency: 10, localQueue: 500, processes: 4, jobs: 200_000 },
];
const LATENCY = [
  { name: "10 concurrent jobs", concurrency: 10 },
  { name: "10, batching", concurrency: 10, localQueue: 500 },
];

/** CPU time (ms) and peak memory (MiB) of a process and its children, on Linux only. */
function usage(pid) {
  if (process.platform !== "linux") return { cpu: NaN, memory: NaN };
  const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
  // utime and stime, in ticks of 10 ms, are fields 14 and 15. The name (field 2) may have spaces.
  const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
  const total = {
    cpu: (Number(fields[11]) + Number(fields[12])) * 10,
    memory: Number(readFileSync(`/proc/${pid}/status`, "utf8").match(/VmHWM:\s+(\d+)/)[1]) / 1024,
  };
  for (const thread of readdirSync(`/proc/${pid}/task`)) {
    const children = readFileSync(`/proc/${pid}/task/${thread}/children`, "utf8");
    for (const child of children.split(" ").filter(Boolean)) {
      const { cpu, memory } = usage(child);
      total.cpu += cpu;
      total.memory += memory;
    }
  }
  return total;
}

/** Starts the worker processes, calls `during`, stops them, and returns what they reported. */
async function withWorkers(worker, { concurrency, localQueue, processes = 1 }, during) {
  const out = mkdtempSync(path.join(os.tmpdir(), "pgworker-bench-"));
  const [command, ...commandArgs] = worker.command({ concurrency }).map(String);
  const children = Array.from({ length: processes }, () =>
    spawn(command, commandArgs, {
      stdio: ["ignore", "ignore", "inherit"],
      env: {
        ...process.env,
        DATABASE_URL,
        BENCH_OUT: out,
        BENCH_CONCURRENCY: concurrency,
        ...(localQueue && { BENCH_LOCAL_QUEUE: localQueue }),
      },
    }),
  );
  let stopping = false;
  const exits = children.map(
    (child) =>
      new Promise((resolve, reject) => {
        child.on("error", reject);
        child.on("exit", (code, signal) => {
          if (stopping) resolve();
          else reject(new Error(`${command} stopped early (${signal ?? code})`));
        });
      }),
  );
  try {
    await Promise.race([during(), ...exits]);
    const used = children.map((child) => usage(child.pid));
    stopping = true;
    for (const child of children) child.kill("SIGTERM");
    await Promise.all(exits);
    const reports = readdirSync(out).map((file) => JSON.parse(readFileSync(path.join(out, file))));
    const sum = (key) => used.reduce((total, one) => total + one[key], 0);
    return { reports, cpu: sum("cpu"), memory: sum("memory") };
  } finally {
    stopping = true;
    for (const child of children) child.kill("SIGKILL");
    rmSync(out, { recursive: true, force: true });
  }
}

async function drained(client, schema) {
  const deadline = Date.now() + TIMEOUT_MS;
  while (Date.now() < deadline) {
    const { rows } = await client.query(
      `select exists (select 1 from ${schema}._private_jobs) as remaining`,
    );
    if (!rows[0].remaining) return;
    await sleep(100);
  }
  throw new Error(`jobs still remain in ${schema} after ${TIMEOUT_MS / 1000} s`);
}

/** Leaves exactly `jobs` jobs in the queue, and the server with no work left over from before. */
async function prepare(client, schema, jobs) {
  await client.query(`truncate ${schema}._private_jobs`);
  // Not through add_job: one call per job takes longer than running the jobs.
  await client.query(
    `insert into ${schema}._private_tasks (identifier) values ('bench') on conflict do nothing`,
  );
  await client.query(
    `insert into ${schema}._private_jobs (task_id, payload)
     select tasks.id, json_build_object('id', i)
     from ${schema}._private_tasks as tasks, generate_series(1, $1::int) i
     where tasks.identifier = 'bench'`,
    [jobs],
  );
  await client.query(`vacuum analyze ${schema}._private_jobs`);
  await client.query("checkpoint");
}

async function measureThroughput(client, worker, scenario) {
  const jobs = Math.round(scenario.jobs * Number(args.scale));
  await prepare(client, worker.schema, jobs);
  const { reports, cpu, memory } = await withWorkers(worker, scenario, () =>
    drained(client, worker.schema),
  );
  const count = reports.reduce((total, report) => total + report.count, 0);
  if (count !== jobs) throw new Error(`${jobs} jobs were added, but ${count} ran`);
  const active = reports.filter((report) => report.count > 0);
  const elapsed =
    Math.max(...active.map((report) => report.last)) -
    Math.min(...active.map((report) => report.first));
  return { jobsPerSecond: (jobs / elapsed) * 1000, cpuPerJob: (cpu / jobs) * 1000, memory };
}

async function measureLatency(client, worker, scenario) {
  await prepare(client, worker.schema, 100); // warms the worker up
  const { reports } = await withWorkers(worker, scenario, async () => {
    await drained(client, worker.schema);
    await sleep(500);
    for (let i = 0; i < LATENCY_SAMPLES; i++) {
      await client.query(`select ${worker.schema}.add_job('bench', $1::json)`, [
        { addedAt: performance.timeOrigin + performance.now() },
      ]);
      await sleep(5 + Math.random() * 10);
    }
    await drained(client, worker.schema);
  });
  const latencies = reports.flatMap((report) => report.latencies).sort((a, b) => a - b);
  if (latencies.length !== LATENCY_SAMPLES) throw new Error(`${latencies.length} latencies`);
  const percentile = (p) => latencies[Math.ceil(p * latencies.length) - 1];
  return { p50: percentile(0.5), p95: percentile(0.95), p99: percentile(0.99) };
}

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = sorted.length >> 1;
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

/** Runs every worker in turn, `RUNS` times, so that a slow moment of the machine hits them all. */
async function compare(client, scenario, measure) {
  const workers = Object.entries(WORKERS).filter(
    ([, worker]) => !(scenario.localQueue && worker.noLocalQueue),
  );
  const runs = Object.fromEntries(workers.map(([name]) => [name, []]));
  for (let run = 0; run < RUNS; run++) {
    // Each worker goes first in turn.
    const order = workers.map((_, i) => workers[(i + run) % workers.length]);
    for (const [name, worker] of order) {
      const result = await measure(client, worker, scenario);
      console.error(`${scenario.name}, run ${run + 1}/${RUNS}, ${name}:`, result);
      runs[name].push(result);
    }
  }
  return Object.entries(runs).map(([worker, results]) => ({
    scenario: scenario.name,
    worker,
    runs: results,
    ...Object.fromEntries(
      Object.keys(results[0]).map((key) => [key, median(results.map((result) => result[key]))]),
    ),
  }));
}

function printTable(headers, rows) {
  console.log(`| ${headers.join(" | ")} |`);
  console.log(`|${headers.map((_, i) => (i < 2 ? "---|" : "---:|")).join("")}`);
  for (const row of rows) console.log(`| ${row.join(" | ")} |`);
  console.log();
}

const integer = (value) => Math.round(value).toLocaleString("en-US");

await withClient(DATABASE_URL, async (client) => {
  const { rows } = await client.query("show server_version");
  console.log(
    `PostgreSQL ${rows[0].server_version}, Node.js ${process.version}, ` +
      `${os.availableParallelism()} CPUs (${os.cpus()[0].model}), median of ${RUNS} runs\n`,
  );

  const throughput = [];
  for (const scenario of THROUGHPUT) {
    throughput.push(...(await compare(client, scenario, measureThroughput)));
  }
  printTable(
    ["Scenario", "Worker", "Jobs/s", "min–max", "CPU per job (µs)", "Peak memory (MiB)"],
    throughput.map(({ scenario, worker, runs, jobsPerSecond, cpuPerJob, memory }) => {
      const all = runs.map((run) => run.jobsPerSecond);
      const range = `${integer(Math.min(...all))}–${integer(Math.max(...all))}`;
      return [scenario, worker, integer(jobsPerSecond), range, integer(cpuPerJob), integer(memory)];
    }),
  );

  const latency = [];
  for (const scenario of LATENCY) latency.push(...(await compare(client, scenario, measureLatency)));
  printTable(
    ["Scenario", "Worker", "p50 (ms)", "p95 (ms)", "p99 (ms)"],
    latency.map(({ scenario, worker, p50, p95, p99 }) => [
      scenario,
      worker,
      ...[p50, p95, p99].map((value) => value.toFixed(2)),
    ]),
  );

  if (args.json) writeFileSync(args.json, JSON.stringify({ throughput, latency }, null, 2));
});
