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
| `--task-directory` | `worker.taskDirectory` | Directory of the [TypeScript tasks](typescript.md) to run (default `tasks`, if it exists) |
| `--runtime` | | What runs them: `node` (default), `bun` or a path. Also read from `PGWORKER_RUNTIME` |

## Config file

```toml
# pgworker.toml
connection = "postgres://postgres:postgres@localhost:5432/my_db"
schema = "pgworker"
jobs = 4
max_pool_size = 10
poll_interval = 2000
crontab = "crontab"
task_directory = "tasks"
runtime = "node"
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
concurrency, poll interval, forbidden flags, an optional local queue, graceful-shutdown timeout,
stale-lock sweep interval, max pool size, and an optional crontab. See the `pgworker` crate's
rustdoc for the authoritative, up-to-date field list (`pgworker::WorkerOptions`).

### Forbidden flags

`forbidden_flags` excludes jobs whose `flags` intersect it from being claimed. It accepts either
a fixed list, set once:

```rust,no_run
# use pgworker::{TaskList, WorkerOptions};
# let tasks = TaskList::new();
let options = WorkerOptions::new("postgres:///my_db", tasks)
    .forbidden_flags(vec!["maintenance-mode".to_string()]);
```

or an async closure, re-evaluated fresh before every poll (and before every local-queue refill),
matching upstream's `forbiddenFlagsFn` — useful for pausing a class of jobs at runtime without
restarting the worker:

```rust,no_run
# use pgworker::{TaskList, WorkerOptions};
# let tasks = TaskList::new();
let options = WorkerOptions::new("postgres:///my_db", tasks).forbidden_flags_fn(std::sync::Arc::new(
    || Box::pin(async { vec!["maintenance-mode".to_string()] }),
));
```

### Local queue

`local_queue`, matching upstream's `worker.localQueue`, is an opt-in performance feature: instead
of every idle concurrent slot claiming one job at a time directly from Postgres, a single shared
fetch claims a batch of `size` jobs in one round trip and hands them out to idle slots from
memory. `ttl` bounds how long a claimed-but-not-yet-run job may sit in the queue before it is
released back to the database uncounted; `refetch_delay` is the minimum time between two refills
that both found nothing to claim.

```rust,no_run
# use pgworker::{LocalQueueOptions, TaskList, WorkerOptions};
# use std::time::Duration;
# let tasks = TaskList::new();
let options = WorkerOptions::new("postgres:///my_db", tasks).local_queue(LocalQueueOptions {
    size: 20,
    ttl: Duration::from_secs(5 * 60),
    refetch_delay: Duration::from_secs(1),
});
```

Disabled (`None`) by default, matching upstream's opt-in behaviour; see [Events](events.md) for
the lifecycle events it emits.

### Batched completion

`complete_job_batch_delay`, matching upstream's `completeJobBatchDelay`, removes successful jobs from
the database in batches of up to 100, waiting this long after the first one for others to join it.
Even `Duration::ZERO` helps: the jobs that finish while one query runs are grouped into the next one.
Under high throughput with short tasks, use it along with the local queue:

```rust,no_run
# use pgworker::{LocalQueueOptions, TaskList, WorkerOptions};
# use std::time::Duration;
# let tasks = TaskList::new();
let options = WorkerOptions::new("postgres:///my_db", tasks)
    .local_queue(LocalQueueOptions::default())
    .complete_job_batch_delay(Duration::ZERO);
```

A slot takes its next job without waiting for the previous one to be recorded. If the worker crashes
in between, the jobs of the pending batches stay locked for up to 4 hours, then **run again**. A
normal shutdown completes them first, and a failed query is retried.

Disabled (`None`) by default, matching upstream. `run_once` ignores it, as it does the local queue.

## Entry points

- `pgworker::run(options)` — starts the worker pool (and cron scheduler, if `options.crontab` is
  set) and returns a `Runner` immediately; call `.wait()` to block until Ctrl-C or `SIGTERM`, or `.stop()` to
  shut down explicitly. Equivalent to upstream's `run()`.
- `pgworker::run_once(options)` — drains every currently-available job, then returns. Equivalent
  to upstream's `runOnce()`.
- `pgworker::run_migrations(&options)` — installs/upgrades the schema, then returns. Equivalent to
  upstream's `runMigrations()` / the CLI's `--schema-only`.
- `pgworker::WorkerUtils::connect(...)` / `pgworker::quick_add_job(...)` — add/remove jobs without
  running a polling loop. Equivalent to upstream's `WorkerUtils` / `quickAddJob()`.
