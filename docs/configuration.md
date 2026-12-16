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
schema = "pgworker"
concurrency = 4
poll_interval_ms = 2000
crontab_file = "crontab"
```

## Connection resolution

In order of priority: `--connection` flag, config file `connection_string`, `DATABASE_URL`
environment variable, then `PG*` libpq environment variables — the same order graphile-worker uses.

## Library options (`WorkerOptions`)

The Rust equivalent of graphile-worker's `RunnerOptions`: connection string or pool, schema, task
list, concurrency, poll interval, forbidden flags, and an events channel. See the `pgworker` crate's
rustdoc for the authoritative, up-to-date field list as it grows (tracked in `PLAN.md` milestone M4).
