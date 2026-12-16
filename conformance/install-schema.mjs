// Installs both schemas into one shared database: real graphile-worker's `graphile_worker`
// schema (via its own `runMigrations`) and this project's `pgworker` schema (by shelling out to
// the compiled `pgworker` CLI binary with `--schema-only`). Run this once before any comparison
// script; comparison scripts assume both schemas already exist and are up to date.
import { execFileSync } from "node:child_process";
import { runMigrations } from "graphile-worker";

import { DATABASE_URL, GRAPHILE_WORKER_SCHEMA, PGWORKER_CLI_BIN, PGWORKER_SCHEMA } from "./lib/env.mjs";
import { resetSchema, withClient } from "./lib/pg.mjs";

async function installGraphileWorkerSchema() {
  await withClient(DATABASE_URL, (client) => resetSchema(client, GRAPHILE_WORKER_SCHEMA));
  await runMigrations({ connectionString: DATABASE_URL, schema: GRAPHILE_WORKER_SCHEMA });
  console.log(`✅ installed real graphile-worker schema '${GRAPHILE_WORKER_SCHEMA}'`);
}

async function installPgworkerSchema() {
  await withClient(DATABASE_URL, (client) => resetSchema(client, PGWORKER_SCHEMA));
  execFileSync(
    PGWORKER_CLI_BIN,
    ["--connection", DATABASE_URL, "--schema", PGWORKER_SCHEMA, "--schema-only"],
    { stdio: "inherit" },
  );
  console.log(`✅ installed rust-pgworker schema '${PGWORKER_SCHEMA}'`);
}

async function main() {
  await installGraphileWorkerSchema();
  await installPgworkerSchema();
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
