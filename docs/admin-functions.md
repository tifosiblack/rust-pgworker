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

```rust
let jobs = utils.complete_jobs(&[7, 99, 38674]).await?;
```

Marks jobs as completed (deletes them), even if they previously failed or permanently failed.

## Permanently fail jobs

```sql
SELECT * FROM pgworker.permanently_fail_jobs(ARRAY[7, 99], 'Cancelled by operator');
```

```rust
let jobs = utils
    .permanently_fail_jobs(&[7, 99], Some("Cancelled by operator"))
    .await?;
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

```rust
use pgworker::RescheduleOptions;

let jobs = utils
    .reschedule_jobs(
        &[7, 99],
        &RescheduleOptions {
            run_at: Some(chrono::Utc::now() + chrono::Duration::minutes(5)),
            priority: Some(5),
            attempts: Some(0),
            max_attempts: Some(25),
        },
    )
    .await?;
```

All parameters are optional; omitted/`None` values are left unmodified.

## Force unlock workers

If a worker process crashes without releasing its locks, its jobs stay locked for up to 4 hours
(see [Error handling](error-handling.md#instantaneous-exit)). If you have external detection of a
dead worker (e.g. a heartbeat), you can unlock its jobs immediately:

```sql
SELECT pgworker.force_unlock_workers(ARRAY['worker-0d069f0d6be4']);
```

```rust
utils.force_unlock_workers(&["worker-0d069f0d6be4".to_string()]).await?;
```

Only pass IDs of workers you are certain are no longer running.

## Cleanup

```sh
pgworker --cleanup DELETE_PERMAFAILED_JOBS,GC_TASK_IDENTIFIERS,GC_JOB_QUEUES
```

```rust
use pgworker::CleanupTask;

utils
    .cleanup(
        &[
            CleanupTask::DeletePermafailedJobs,
            CleanupTask::GcTaskIdentifiers,
            CleanupTask::GcJobQueues,
        ],
        &["send_invoice".to_string()], // task identifiers to keep even if currently unreferenced
    )
    .await?;
```

- `GC_JOB_QUEUES` — delete empty job queues. Safe.
- `GC_TASK_IDENTIFIERS` — delete unused task identifiers. **Unsafe while any worker is running.**
- `DELETE_PERMAFAILED_JOBS` — delete permanently failed, unlocked jobs. Safe.

Tasks always run in this fixed, safe order regardless of the order they're listed in (permafailed
jobs are deleted first, since that can make more task identifiers/queues eligible for GC).

The CLI's `--cleanup` always passes an empty keep-list for `GC_TASK_IDENTIFIERS`, since the
`pgworker` binary has no dynamic task directory to derive one from (see
[Deviations from graphile-worker](deviations.md)); call [`WorkerUtils::cleanup`] directly if you
need to protect specific identifiers.

Every example above assumes a `utils: WorkerUtils` connected with [`WorkerUtils::connect`]; see
the runnable [`admin-dashboard`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples/admin-dashboard)
example for request validation and end-to-end usage.

[`WorkerUtils::cleanup`]: https://docs.rs/pgworker/latest/pgworker/struct.WorkerUtils.html#method.cleanup
[`WorkerUtils::connect`]: https://docs.rs/pgworker/latest/pgworker/struct.WorkerUtils.html#method.connect
