--! breaking-change
-- Core tables, the `job_spec` composite type used by add_job/add_jobs, and the public `jobs`
-- view. Ported from graphile-worker's current schema (reconstructed by replaying its upstream
-- sql/000001.sql .. 000020.sql against a scratch database and diffing the result, then
-- renumbered into this project's own migration set, per PLAN.md §4 — there is no in-place
-- upgrade history to preserve since this is a new implementation).
--
-- `:PGWORKER_SCHEMA` is replaced with the configured schema name (default `pgworker`) by the
-- migration runner before this file is executed; it is plain text substitution, not a psql
-- variable (psql does not expand `:name` inside dollar-quoted strings, so graphile-worker's own
-- JS migration runner does the same kind of substitution rather than relying on psql for this).

create type :PGWORKER_SCHEMA.job_spec as (
  identifier text,
  payload json,
  queue_name text,
  run_at timestamptz,
  max_attempts smallint,
  job_key text,
  priority smallint,
  flags text[]
);

create table :PGWORKER_SCHEMA._private_tasks (
  id int generated always as identity primary key,
  identifier text not null,
  constraint tasks_identifier_check check (length(identifier) <= 128),
  constraint tasks_identifier_key unique (identifier)
);
alter table :PGWORKER_SCHEMA._private_tasks enable row level security;

create table :PGWORKER_SCHEMA._private_job_queues (
  id int generated always as identity primary key,
  queue_name text not null,
  locked_at timestamptz,
  locked_by text,
  is_available boolean generated always as (locked_at is null) stored not null,
  constraint job_queues_queue_name_check check (length(queue_name) <= 128),
  constraint job_queues_queue_name_key unique (queue_name)
);
alter table :PGWORKER_SCHEMA._private_job_queues enable row level security;

create table :PGWORKER_SCHEMA._private_jobs (
  id bigint generated always as identity primary key,
  job_queue_id int,
  task_id int not null,
  payload json default '{}'::json not null,
  priority smallint default 0 not null,
  run_at timestamptz default now() not null,
  attempts smallint default 0 not null,
  max_attempts smallint default 25 not null,
  last_error text,
  created_at timestamptz default now() not null,
  updated_at timestamptz default now() not null,
  key text,
  locked_at timestamptz,
  locked_by text,
  revision int default 0 not null,
  flags jsonb,
  is_available boolean generated always as
    ((locked_at is null) and (attempts < max_attempts)) stored not null,
  constraint jobs_key_check check ((length(key) > 0) and (length(key) <= 512)),
  constraint jobs_max_attempts_check check (max_attempts >= 1),
  constraint jobs_key_key1 unique (key)
);
alter table :PGWORKER_SCHEMA._private_jobs enable row level security;

-- Partial covering indexes matching upstream: one for named-queue jobs (locked via the queue
-- row), one for jobs with no queue (locked directly). `is_available` already excludes locked
-- and exhausted-attempts rows, so a plain `skip locked` scan over either index is enough to
-- support the job-fetch query from PLAN.md §6 without a full table scan.
create index jobs_main_index on :PGWORKER_SCHEMA._private_jobs
  using btree (priority, run_at) include (id, task_id, job_queue_id)
  where (is_available = true);
create index jobs_no_queue_index on :PGWORKER_SCHEMA._private_jobs
  using btree (priority, run_at) include (id, task_id)
  where (is_available = true and job_queue_id is null);

create table :PGWORKER_SCHEMA._private_known_crontabs (
  identifier text not null primary key,
  known_since timestamptz not null,
  last_execution timestamptz
);
alter table :PGWORKER_SCHEMA._private_known_crontabs enable row level security;

-- Public read-only view joining the private tables back into the shape application code and
-- SQL triggers should read, matching upstream's `<schema>.jobs` view exactly (see
-- `docs/schema.md`/`docs/admin-functions.md`: the `_private_*` tables are not a public API).
create view :PGWORKER_SCHEMA.jobs as
  select
    jobs.id,
    job_queues.queue_name,
    tasks.identifier as task_identifier,
    jobs.priority,
    jobs.run_at,
    jobs.attempts,
    jobs.max_attempts,
    jobs.last_error,
    jobs.created_at,
    jobs.updated_at,
    jobs.key,
    jobs.locked_at,
    jobs.locked_by,
    jobs.revision,
    jobs.flags
  from :PGWORKER_SCHEMA._private_jobs as jobs
  inner join :PGWORKER_SCHEMA._private_tasks as tasks on tasks.id = jobs.task_id
  left join :PGWORKER_SCHEMA._private_job_queues as job_queues on job_queues.id = jobs.job_queue_id;
