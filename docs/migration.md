# Migrating from graphile-worker

rust-pgworker targets the same database contract as graphile-worker, so an existing deployment's
*data* and *SQL call sites* need little to no change. What does change is anything that relied on
Node.js-specific behaviour.

## What stays the same

- `add_job`/`add_jobs`/`remove_job` SQL functions: same parameters, same defaults, same
  `job_key_mode` semantics and array-payload merging.
- The `jobs` view and admin functions (`complete_jobs`, `permanently_fail_jobs`,
  `reschedule_jobs`, `force_unlock_workers`, `cleanup`).
- The crontab file format, including all `?opts`.
- Exponential back-off timing.
- Triggers and application code that call `add_job`/`remove_job` from SQL need no changes at all.

## What changes

| graphile-worker | rust-pgworker |
|---|---|
| Default schema `graphile_worker` | Default schema `pgworker` (configurable either way) |
| `tasks/*.js` directory, loaded dynamically | The same with the CLI, with [some differences](typescript.md); or a `TaskList` built in code, registered at compile time — see [Task executors](tasks.md) |
| `graphile.config.js` preset (`extends`, plugins) | CLI flags + optional flat TOML file — see [Configuration](configuration.md) |
| Executable task files (experimental) | Not supported |
| npm package / Node.js runtime | An npm package running tasks with Node.js or Bun, a single static binary, or a Rust library crate |

## Migration steps

1. Point rust-pgworker at the same database. If you want to keep using the existing
   `graphile_worker` schema name, pass `--schema graphile_worker` (or set it in `WorkerOptions`)
   instead of letting it create a new `pgworker` schema — the table/column layout is compatible.
2. Keep the files under `tasks/`, and check what they use from the second argument: only `job` and
   `addJob` exist (no `query`, `withPgClient` or `logger`). See [TypeScript tasks](typescript.md).
   Or port each file to a `TaskList::new().task("identifier", handler)` entry with the
   same task identifier (the string, not the file path, is what matters for scheduled/pending jobs).
3. Copy your crontab file as-is.
4. Replace any `graphile.config.js` options with the equivalent CLI flag or TOML key (see
   [Configuration](configuration.md)).
5. Run both workers side by side against a staging database during the transition if you want extra
   confidence — jobs added by either one are visible to the other, since they share one schema.

See [Deviations](deviations.md) for anything not listed above.
