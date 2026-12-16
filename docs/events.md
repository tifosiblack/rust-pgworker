# Events

rust-pgworker exposes runtime events for observability — the equivalent of graphile-worker's
`EventEmitter`-based `WorkerEvents` — as a `tokio::sync::broadcast` channel of `WorkerEvent` values,
obtainable from a running `Runner`:

```rust,no_run
# async fn example(runner: &pgworker::Runner) {
let mut events = runner.events();
while let Ok(event) = events.recv().await {
    if let pgworker::WorkerEvent::JobSuccess { job_id } = event {
        println!("job {job_id} completed");
    }
}
# }
```

Every event is also logged via `tracing::warn!` when it represents a retryable failure (e.g. a
dropped `LISTEN` connection); routine events (job success, local-queue refills, etc.) are only
available through the broadcast channel today — wiring up a `tracing` span/event for every
variant is tracked for a later milestone.

## Event categories

Mirroring graphile-worker's `WorkerEventMap`, grouped the same way:

- **Pool** — created, graceful/forceful shutdown phases.
- **Worker** — job claimed/success/failed/permanently-failed/returned, poll-empty, stale-lock
  sweep complete, error.
- **Local queue** — refilled (a batch fetch claimed `count` jobs), empty (a refill found
  nothing), job expired (a queued job exceeded its `ttl` and was released uncounted), refetch
  delayed (waiting out `refetch_delay` before trying another refill). See
  [Local queue](local-queue.md) for the feature these report on.
- **Cron** — scheduled, backfilled.

The full `WorkerEvent` enum (`pgworker-runtime::WorkerEvent`) is the source of truth; it grows
alongside the runtime milestones (`PLAN.md` M2–M6).
