# Conformance harness

Runs real [graphile-worker](https://worker.graphile.org) (Node.js) and rust-pgworker against the
same PostgreSQL instance and compares their behaviour, as described in `PLAN.md` §15. This is the
final phase of the migration plan and gates the 1.0 release.

## Checks

1. **Schema parity** (`schema-diff.mjs`) — diffs `information_schema` columns, indexes, and SQL
   function signatures between a `graphile_worker` schema (installed by real graphile-worker) and
   a `pgworker` schema (installed by this project's CLI), allowing only the documented
   schema-name rename, the internal migration-bookkeeping table (implementation detail, not part
   of the public schema contract), and cosmetic primary-key constraint-name differences (upstream's
   names carry numeric suffixes from historical table renames; the underlying index definitions
   are identical).
2. **Behavioural corpus** (`behavioral-corpus.mjs`) — replays 8 scripted `add_job`/`add_jobs`/
   `remove_job` scenarios (covering every `job_key_mode` branch and array-payload merging) against
   both schemas and diffs the resulting rows (modulo `id`/timestamps, and `run_at` specifically for
   the scenarios that let it default to `now()`).
3. **Cron parity** (`cron-parity.mjs`) — runs the literal cron-scheduling SQL from both
   implementations (transcribed from `graphile-worker`'s `scheduleCronJobs` and
   `pgworker-cron`'s `schedule_cron_jobs`) and diffs both the scheduled jobs and the
   `known_crontabs` dedupe state across repeated runs.
4. **Back-off parity** (`backoff-parity.mjs`) — confirms the documented `exp(least(attempt, 10))`
   retry-delay formula matches what live Postgres computes for attempts 1-24. The Rust side
   (`backoff_seconds()` in `crates/pgworker-runtime/src/backoff.rs`) has its own unit tests
   (`matches_documented_first_attempt`, `caps_at_ten`); this script only guards against the
   documented formula drifting from what Postgres (the shared ground truth) actually computes.
5. **Admin function parity** (`admin-parity.mjs`) — runs `complete_jobs`, `permanently_fail_jobs`,
   `reschedule_jobs`, and `force_unlock_workers` identically against both schemas and diffs the
   resulting job rows, with an explicit assertion on the literal `run_at` value `reschedule_jobs`
   produces.
6. **Cleanup parity** (`cleanup-parity.mjs`) — runs the literal cleanup `DELETE` statements from
   both implementations (neither has a SQL function for this; both run raw queries from
   application code) and diffs the surviving `tasks`/`queues`/`jobs` rows.
7. **Concurrency/locking stress test** (`concurrency-stress.mjs`) — races 8 independent workers
   against 200 seeded jobs for each schema (using each implementation's actual `SKIP LOCKED`
   claim query) and asserts no job is ever claimed twice, every job is eventually claimed, and
   claims respect the `priority asc, run_at asc` ordering guarantee.

Any unexplained difference found here is a bug to fix, not a deviation to document; intentional
differences are recorded in `../docs/deviations.md` instead.

## Running it

```sh
cd conformance
npm install
cargo build -p pgworker-cli --bin pgworker   # from the repo root, or adjust PGWORKER_CLI_BIN in lib/env.mjs
npm run install-schema   # installs both schemas into the DB from lib/env.mjs's DATABASE_URL
npm run compare          # runs every check above and exits non-zero on failure
```

Each check can also be run standalone, e.g. `node schema-diff.mjs` or `node cron-parity.mjs`.

## Benchmark

`npm run benchmark` compares the performance of both workers rather than their behaviour. See
[Benchmarks](../docs/benchmarks.md) for how to run it, and for the results.

## CI

This suite is not run on every pull request — it needs a real Node.js + graphile-worker install,
a built Rust CLI binary, and takes longer than the standard unit-test loop. It runs on a schedule
and on every tag push via `.github/workflows/conformance.yml`.

## Status

Fully implemented. See `PLAN.md` milestone M8.
