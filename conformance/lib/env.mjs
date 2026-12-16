// Shared configuration for every conformance script: one Postgres database, two schemas.
import { fileURLToPath } from "node:url";
import path from "node:path";

export const CONFORMANCE_DIR = path.dirname(
  path.dirname(fileURLToPath(import.meta.url)),
);
export const REPO_ROOT = path.dirname(CONFORMANCE_DIR);

export const DATABASE_URL =
  process.env.CONFORMANCE_DATABASE_URL ??
  "postgres://postgres:postgres@localhost:55450/pgworker_conformance";

export const GRAPHILE_WORKER_SCHEMA = "graphile_worker";
export const PGWORKER_SCHEMA = "pgworker";

export const PGWORKER_CLI_BIN =
  process.env.PGWORKER_CLI_BIN ??
  path.join(REPO_ROOT, "target", "debug", "pgworker");
