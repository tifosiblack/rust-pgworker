# Local queue

By default, each worker slot asks the database for its next job as soon as it is free. The local
queue changes that: a single shared fetch claims (and locks) a batch of `size` jobs up front and
hands them out to idle slots from memory, so a slot can start its next job without its own
database round trip.

Disabled by default (`WorkerOptions::local_queue` is `None`); worth enabling under high
throughput with short-lived tasks, via `WorkerOptions::local_queue`:

```rust,no_run
use std::time::Duration;
use pgworker::{LocalQueueOptions, TaskList, WorkerOptions};
# let tasks = TaskList::new();
let options = WorkerOptions::new("postgres:///my_db", tasks)
    .concurrency(24)
    .local_queue(LocalQueueOptions {
        size: 25,
        ttl: Duration::from_secs(5 * 60),
        refetch_delay: Duration::from_secs(1),
    });
```

A good starting `size` is `concurrency + 1`, so the next job is usually already waiting in memory
when a slot finishes. `ttl` bounds how long a claimed-but-not-yet-run job may sit in the queue
before it is released back to the database uncounted (emitting
[`WorkerEvent::LocalQueueJobExpired`](events.md)); `refetch_delay` is the minimum time between two
refills that both found nothing to claim, so an idle worker doesn't hammer the database.

The local queue only groups the queries that claim jobs. To group those that complete them too, which
matters more, also set [`complete_job_batch_delay`](configuration.md#batched-completion).

## Trade-offs (identical to graphile-worker)

- More jobs are locked than are actively being worked on.
- An idle instance may starve while another instance's local queue holds jobs.
- A newly added higher-priority job isn't seen until the next batch fetch.
- A crash leaves local-queue jobs locked until the stale-lock sweep (4 hours) or their `ttl`
  elapses — whichever the running instance notices first.

If tasks are slow or low-throughput, or latency for new high-priority jobs matters more than raw
throughput, leave the local queue disabled or use a small `size`.
