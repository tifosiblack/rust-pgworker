# Conformance harness

Runs real [graphile-worker](https://worker.graphile.org) (Node.js) and rust-pgworker against the
same PostgreSQL instance and compares their behaviour, as described in `PLAN.md` §15. This is the
final phase of the migration plan and gates the 1.0 release; it is not expected to be runnable until
milestones M1-M6 land.

## Planned checks

1. **Schema parity** — diff `information_schema` between a `graphile_worker` schema (installed by
   real graphile-worker) and a `pgworker` schema (installed by this project), allowing only the
   documented schema-name rename.
2. **Behavioural corpus** — replay a scripted set of `add_job`/`add_jobs`/`remove_job` calls
   (covering every `job_key_mode` branch and array-payload merging) against both schemas and diff
   the resulting rows.
3. **Cron parity** — feed the same crontab file to both implementations and compare scheduled jobs.
4. **Back-off parity** — assert the documented `exp(least(10, attempt))` delay table matches.
5. **Admin function parity** — run the same admin-function scenarios against both and diff results.
6. **Concurrency/locking stress test** — race N workers from each implementation for the same queue.

Any unexplained difference found here is a bug to fix, not a deviation to document; intentional
differences are recorded in `../docs/deviations.md` instead.

## Status

Not yet implemented — placeholder `package.json` only. See `PLAN.md` milestone M8.
