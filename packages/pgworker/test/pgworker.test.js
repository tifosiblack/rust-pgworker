// Runs the pgworker binary on test/tasks, through the npm launcher, with Node.js and Bun.
// Needs DATABASE_URL, psql, Bun, and `cargo build -p pgworker-cli`.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, test } from "node:test";

const here = import.meta.dirname;
const launcher = path.join(here, "../bin/pgworker.js");
const url = process.env.DATABASE_URL;
assert.ok(url, "DATABASE_URL is not set");
const env = { PGWORKER_BIN: path.join(here, "../../../target/debug/pgworker"), ...process.env };

const sql = (query) =>
    execFileSync("psql", [url, "-qAtX", "-v", "ON_ERROR_STOP=1", "-c", query], { encoding: "utf8" }).trim();

/** Starts the launcher with `runtime`, collecting its output. */
function start(runtime, schema, ...args) {
    const child = spawn(runtime, [launcher, "-s", schema, ...args], { cwd: here, env });
    const run = { child, stdout: "", stderr: "" };
    child.stdout.setEncoding("utf8").on("data", (data) => (run.stdout += data));
    child.stderr.setEncoding("utf8").on("data", (data) => (run.stderr += data));
    run.exit = new Promise((resolve) => child.on("close", (code) => resolve(code)));
    run.printed = async (text) => {
        for (let i = 0; !run.stdout.includes(text); i++) {
            assert.ok(i < 200, `never printed "${text}": ${run.stdout}\n${run.stderr}`);
            await new Promise((resolve) => setTimeout(resolve, 50));
        }
    };
    return run;
}

for (const runtime of ["node", "bun"]) {
    describe(runtime, { timeout: 60_000 }, () => {
        /** An empty schema, installed through the launcher. */
        async function install(name) {
            const schema = `pgworker_test_ts_${runtime}_${name}`;
            sql(`set client_min_messages = error; drop schema if exists ${schema} cascade`);
            const run = start(runtime, schema, "--schema-only");
            assert.equal(await run.exit, 0, run.stderr);
            return schema;
        }

        test("runs tasks, which can add jobs", async () => {
            const schema = await install("run");
            // The payload checks that messages are split on line feeds only.
            sql(`select ${schema}.add_job('chain', '{"text": "h\\u00e9\\u2028llo\\n"}')`);
            const run = start(runtime, schema, "--once");
            assert.equal(await run.exit, 0, run.stderr);
            assert.match(run.stdout, /chain hé\u2028llo\n attempt=1 date=true/);
            assert.match(run.stdout, /added nested\/leaf 3 leaf 7/);
            assert.match(run.stdout, /leaf hé\u2028llo/);
            assert.equal(sql(`select count(*) from ${schema}.jobs`), "0");
        });

        test("records errors, for a later retry", async () => {
            const schema = await install("fail");
            sql(`select ${schema}.add_job('fail', '{"what": "this"}'), ${schema}.add_job('bad_add')`);
            const run = start(runtime, schema, "--once");
            assert.equal(await run.exit, 0, run.stderr);
            const errors = sql(`select attempts, last_error from ${schema}.jobs order by id`);
            assert.match(errors, /1\|cannot do this\n1\|invalid arguments for addJob: unknown field `priorty`/);
            assert.match(run.stderr, /Task 'fail' failed \(job \d+\)/);
        });

        test("survives a task that ends the process", async () => {
            const schema = await install("crash");
            sql(`select ${schema}.add_job('crash'), ${schema}.add_job('nested/leaf', '{"text": "after"}')`);
            const run = start(runtime, schema, "--once");
            assert.equal(await run.exit, 0, run.stderr);
            assert.match(run.stdout, /leaf after/);
            assert.match(sql(`select last_error from ${schema}.jobs`), /process running this task exited/);
        });

        test("finishes the running job when asked to stop", async () => {
            const schema = await install("stop");
            sql(`select ${schema}.add_job('slow', '{"ms": 1000}')`);
            const run = start(runtime, schema);
            await run.printed("slow started");
            run.child.kill("SIGTERM");
            assert.equal(await run.exit, 0, run.stderr);
            assert.match(run.stdout, /slow finished/);
            assert.equal(sql(`select count(*) from ${schema}.jobs`), "0");
        });

        test("keeps the identifiers of the task directory when cleaning up", async () => {
            const schema = await install("cleanup");
            sql(`select ${schema}.add_job('slow'), ${schema}.add_job('gone')`);
            sql(`delete from ${schema}._private_jobs`);
            const run = start(runtime, schema, "--cleanup", "GC_TASK_IDENTIFIERS");
            assert.equal(await run.exit, 0, run.stderr);
            assert.equal(sql(`select identifier from ${schema}._private_tasks`), "slow");
        });

        test("explains why a task cannot be loaded", async () => {
            const schema = await install("load");
            const directory = fs.mkdtempSync(path.join(os.tmpdir(), "pgworker-"));
            fs.writeFileSync(path.join(directory, "broken.ts"), "export const notDefault = 1;\n");
            const run = start(runtime, schema, "--task-directory", directory);
            assert.equal(await run.exit, 1);
            assert.match(run.stderr, /broken\.ts must export a function as its default export/);
            fs.rmSync(directory, { recursive: true });
        });
    });
}
