# Administrative functions

For admin UIs and operational tooling, rust-pgworker exposes the same administrative functions as
graphile-worker, both as SQL functions and as library methods on a lightweight handle (the
equivalent of graphile-worker's `WorkerUtils`) that doesn't run a worker loop.

All of these ignore locked (currently running) jobs, and return only the jobs they actually
changed — which may be fewer than requested.

## Complete jobs

```sql
SELECT * FROM pgworker.complete_jobs(ARRAY[7, 99, 38674]);
```

Marks jobs as completed (deletes them), even if they previously failed or permanently failed.

## Permanently fail jobs

```sql
SELECT * FROM pgworker.permanently_fail_jobs(ARRAY[7, 99], 'Cancelled by operator');
```

Sets `attempts = max_attempts` so the job will not be retried.

## Reschedule jobs

```sql
SELECT * FROM pgworker.reschedule_jobs(
  ARRAY[7, 99],
  run_at := NOW() + INTERVAL '5 minutes',
  priority := 5,
  attempts := 0,
  max_attempts := 25
);
```

All parameters are optional; omitted/null values are left unmodified.

## Force unlock workers

If a worker process crashes without releasing its locks, its jobs stay locked for up to 4 hours
(see [Error handling](error-handling.md#instantaneous-exit)). If you have external detection of a
dead worker (e.g. a heartbeat), you can unlock its jobs immediately:

```sql
SELECT pgworker.force_unlock_workers(ARRAY['worker-0d069f0d6be4']);
```

Only pass IDs of workers you are certain are no longer running.

## Cleanup

```sh
pgworker --cleanup DELETE_PERMAFAILED_JOBS,GC_TASK_IDENTIFIERS,GC_JOB_QUEUES
```

- `GC_JOB_QUEUES` — delete empty job queues. Safe.
- `GC_TASK_IDENTIFIERS` — delete unused task identifiers. **Unsafe while any worker is running.**
- `DELETE_PERMAFAILED_JOBS` — delete permanently failed, unlocked jobs. Safe.

> **Status**: admin functions are tracked in `PLAN.md` milestone M6.
