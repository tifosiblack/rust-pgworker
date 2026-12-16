-- Admin functions: `complete_jobs`, `permanently_fail_jobs`, `reschedule_jobs`,
-- `force_unlock_workers` (see `docs/admin-functions.md` and PLAN.md §8). These are the
-- building blocks behind the `WorkerUtils`-equivalent handle; reproduced verbatim (schema name
-- substituted) from graphile-worker's current implementation.

create function :PGWORKER_SCHEMA.complete_jobs(job_ids bigint[]) returns setof :PGWORKER_SCHEMA._private_jobs
    language sql
    as $$
  delete from :PGWORKER_SCHEMA._private_jobs as jobs
    where id = any(job_ids)
    and (
      locked_at is null
    or
      locked_at < now() - interval '4 hours'
    )
    returning *;
$$;

create function :PGWORKER_SCHEMA.force_unlock_workers(worker_ids text[]) returns void
    language sql
    as $$
update :PGWORKER_SCHEMA._private_jobs as jobs
set locked_at = null, locked_by = null
where locked_by = any(worker_ids);
update :PGWORKER_SCHEMA._private_job_queues as job_queues
set locked_at = null, locked_by = null
where locked_by = any(worker_ids);
$$;

create function :PGWORKER_SCHEMA.permanently_fail_jobs(job_ids bigint[], error_message text default null::text) returns setof :PGWORKER_SCHEMA._private_jobs
    language sql
    as $$
  update :PGWORKER_SCHEMA._private_jobs as jobs
    set
      last_error = coalesce(error_message, 'Manually marked as failed'),
      attempts = max_attempts,
      updated_at = now()
    where id = any(job_ids)
    and (
      locked_at is null
    or
      locked_at < now() - interval '4 hours'
    )
    returning *;
$$;

create function :PGWORKER_SCHEMA.reschedule_jobs(
  job_ids bigint[],
  run_at timestamptz default null::timestamptz,
  priority integer default null::integer,
  attempts integer default null::integer,
  max_attempts integer default null::integer
) returns setof :PGWORKER_SCHEMA._private_jobs
    language sql
    as $$
  update :PGWORKER_SCHEMA._private_jobs as jobs
    set
      run_at = coalesce(reschedule_jobs.run_at, jobs.run_at),
      priority = coalesce(reschedule_jobs.priority::smallint, jobs.priority),
      attempts = coalesce(reschedule_jobs.attempts::smallint, jobs.attempts),
      max_attempts = coalesce(reschedule_jobs.max_attempts::smallint, jobs.max_attempts),
      updated_at = now()
    where id = any(job_ids)
    and (
      locked_at is null
    or
      locked_at < now() - interval '4 hours'
    )
    returning *;
$$;
