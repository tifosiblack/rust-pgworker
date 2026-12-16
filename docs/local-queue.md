# Local queue

By default, each worker slot asks the database for its next job as soon as it is free. The local
queue changes that: the pool fetches (and locks) a batch of jobs up front and hands them out as
slots free up, so a slot can start its next job without a database round trip.

Disabled by default; worth enabling under high throughput with short-lived tasks.

```rust,no_run
use pgworker::WorkerOptions;
# let tasks = pgworker::TaskList::new();
let mut options = WorkerOptions::new("postgres:///my_db", tasks);
options.concurrency = 24;
// options.local_queue = Some(LocalQueueOptions { size: 25, ..Default::default() }); // see below
```

A good starting `size` is `concurrency + 1`, so the next job is usually already waiting when one
finishes.

## Trade-offs (identical to graphile-worker)

- More jobs are locked than are actively being worked on.
- An idle instance may starve while another instance's local queue holds jobs.
- A newly added higher-priority job isn't seen until the next batch fetch.
- A crash leaves local-queue jobs locked until the stale-lock sweep (4 hours).

If tasks are slow or low-throughput, or latency for new high-priority jobs matters more than raw
throughput, leave the local queue disabled or use a small `size`.

> **Status**: the local queue is tracked in `PLAN.md` milestone M5; `local_queue` is not yet a real
> field on `WorkerOptions`.
