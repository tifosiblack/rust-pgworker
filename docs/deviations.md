# Deviations from graphile-worker

Measured, deliberate differences from graphile-worker, with the reason for each. Anything not
listed here is intended to match upstream exactly; please file an issue if you find a mismatch.

| Area | graphile-worker | rust-pgworker | Reason |
|---|---|---|---|
| Default schema name | `graphile_worker` | `pgworker` | Avoids clashing with a real graphile-worker install in the same database; override with `--schema` if you need the old name. |
| Task loading | Scans a `tasks/` directory, dynamically `import()`s matching files | Tasks are registered in code via `TaskList` before startup | Compiled Rust has no equivalent of runtime module loading from a directory; see [Task executors](tasks.md). |
| Executable task files | Supported (experimental, Unix-only) | Not supported | Niche feature; revisit post-1.0 if there's demand. |
| Configuration | `graphile.config.js` preset system with `extends` and a plugin architecture | CLI flags + flat TOML file, no plugin system | There is no plugin ecosystem to configure yet; see `PLAN.md` for whether one is added later. |
| Library concurrency primitives | Node.js event loop, `EventEmitter` | Tokio tasks, `tokio::sync::broadcast` channel | Idiomatic translation to Rust's async model; the event *names and payload shapes* are kept equivalent, see [Events](events.md). |
| Migration files | 20 incremental files (`sql/000001.sql`..`000020.sql`), many only relevant to upgrading real historical production databases | 3 consolidated files (`0001_schema.sql`, `0002_add_job.sql`, `0003_admin_functions.sql`) | There is no legacy install to upgrade in-place; the 3 files were derived by actually running all 20 upstream migrations against a scratch database and transcribing the resulting final schema, so the *end state* (tables, view, functions, indexes, RLS) is identical — only the history of how to get there is compressed. See `crates/pgworker-migrate/sql/README.md`. |
| `completeJobs`/`failJobs`/`returnJobs` queries | Branches into two separate SQL statements depending on whether any job in the batch has a `job_queue_id`, to skip an unnecessary join/update in the common queue-less case | Always runs the "has a queue" statement (a harmless no-op `UPDATE ... FROM j` when no jobs in the batch have a queue) | Pure performance micro-optimisation upstream; the single code path is simpler to maintain in `pgworker-db::poll` and produces identical results, just with one redundant join/update when no jobs are queued. |

Note: the public `<schema>.jobs` view intentionally does not expose `payload` (this is upstream's
own behaviour, confirmed against a real install, not a deviation) — `pgworker-db`'s `add_job`/
`add_jobs`/`remove_job` read it from the SQL functions' own return value instead.

This list is populated and kept honest by the [conformance phase](https://github.com/tifosiblack/rust-pgworker/tree/main/conformance)
described in `PLAN.md`: anything the harness finds differing between the two implementations that
isn't an intentional deviation is a bug, not a deviation, and gets fixed rather than documented here.
