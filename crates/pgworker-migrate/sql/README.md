# SQL migrations

Each file here is one embedded migration (`pgworker-migrate`), applied in order and recorded in
`<schema>.migrations`.

Rather than literally replaying graphile-worker's 20 historical migrations (`sql/000001.sql` ..
`000020.sql` upstream, most of which exist only to upgrade real production databases through
long-since-superseded intermediate schemas), these 3 files are a from-scratch, logically-ordered
decomposition whose *cumulative effect* exactly reproduces upstream's current schema. The ground
truth was captured by actually running all 20 upstream migrations against a scratch Postgres
database and `pg_dump`-ing the result, then transcribing that final DDL here. See
`docs/deviations.md`.

- `0001_schema.sql` — the `job_spec` composite type, the 4 private tables (`_private_jobs`,
  `_private_job_queues`, `_private_tasks`, `_private_known_crontabs`), their indexes/constraints/
  row-level security, and the public `jobs` view.
- `0002_add_job.sql` — `add_job`, `add_jobs`, `remove_job`: the public enqueue/dequeue API and the
  job-key state machine (`replace` / `preserve_run_at` / `unsafe_dedupe`).
- `0003_admin_functions.sql` — `complete_jobs`, `permanently_fail_jobs`, `reschedule_jobs`,
  `force_unlock_workers`: the admin/`WorkerUtils`-equivalent building blocks.

`:PGWORKER_SCHEMA` is a plain textual placeholder (not a psql variable — psql does not expand
`:name` inside `$$...$$` dollar-quoted function bodies, which these files rely on throughout)
substituted by `pgworker_migrate::run_migrations` with the configured schema name before each file
is sent to Postgres.
