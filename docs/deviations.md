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

This list is populated and kept honest by the [conformance phase](https://github.com/tifosiblack/rust-pgworker/tree/main/conformance)
described in `PLAN.md`: anything the harness finds differing between the two implementations that
isn't an intentional deviation is a bug, not a deviation, and gets fixed rather than documented here.
