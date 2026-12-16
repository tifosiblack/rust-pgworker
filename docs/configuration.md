# Configuration

rust-pgworker is configured through `WorkerOptions` in library mode, CLI flags in `pgworker`, and
optionally a TOML config file. Precedence is **CLI flags > config file > built-in defaults**,
replacing graphile-worker's JavaScript preset system (`graphile.config.js`, `extends`, plugins)
with a single flat file — there is no plugin system to configure.

## CLI flags

| Flag | Equivalent to upstream | Meaning |
|---|---|---|
| `-c, --connection` | `-c, --connection` | Database connection string (defaults to `DATABASE_URL`) |
| `-s, --schema` | `-s, --schema` | Schema to install/use (default `pgworker`) |
| `--schema-only` | `--schema-only` | Install/upgrade the schema, then exit |
| `--once` | `--once` | Run until no runnable jobs remain, then exit |
| `--crontab` | `--crontab` | Override the crontab file path |
| `-j, --jobs` | `-j, --jobs` | Number of jobs to run concurrently |
| `-m, --max-pool-size` | `-m, --max-pool-size` | Maximum Postgres pool size |
| `--poll-interval` | `--poll-interval` | Milliseconds between polls for due/future jobs |
| `-C, --config` | `-C, --config` | Path to a TOML config file |
| `--cleanup` | `--cleanup` | Comma-separated cleanup tasks, see [Admin functions](admin-functions.md) |

## Config file

```toml
# pgworker.toml
connection = "postgres://postgres:postgres@localhost:5432/my_db"
schema = "pgworker"
jobs = 4
max_pool_size = 10
poll_interval = 2000
crontab = "crontab"
```

Every field is optional and mirrors a CLI flag by name (`jobs` ↔ `-j/--jobs`, `poll_interval` is
in milliseconds, `crontab` is a path to a crontab file, same as `--crontab`). Unknown fields are
rejected with a parse error, to catch typos early.

## Connection resolution

In order of priority: `-c/--connection` flag, config file's `connection` field, `DATABASE_URL`
environment variable, then assembled `PG*` libpq environment variables (`PGHOST`, `PGPORT`,
`PGDATABASE`, `PGUSER`, `PGPASSWORD`) — the same order graphile-worker uses.

## Library options (`WorkerOptions`)

The Rust equivalent of graphile-worker's `RunnerOptions`: connection string, schema, task list,
concurrency, poll interval, forbidden flags, graceful-shutdown timeout, stale-lock sweep interval,
max pool size, and an optional crontab. See the `pgworker` crate's rustdoc for the authoritative,
up-to-date field list (`pgworker::WorkerOptions`).

## Entry points

- `pgworker::run(options)` — starts the worker pool (and cron scheduler, if `options.crontab` is
  set) and returns a `Runner` immediately; call `.wait()` to block until Ctrl-C, or `.stop()` to
  shut down explicitly. Equivalent to upstream's `run()`.
- `pgworker::run_once(options)` — drains every currently-available job, then returns. Equivalent
  to upstream's `runOnce()`.
- `pgworker::run_migrations(&options)` — installs/upgrades the schema, then returns. Equivalent to
  upstream's `runMigrations()` / the CLI's `--schema-only`.
- `pgworker::WorkerUtils::connect(...)` / `pgworker::quick_add_job(...)` — add/remove jobs without
  running a polling loop. Equivalent to upstream's `WorkerUtils` / `quickAddJob()`.
