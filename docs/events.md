# Events

rust-pgworker exposes runtime events for observability — the equivalent of graphile-worker's
`EventEmitter`-based `WorkerEvents` — as a `tokio::sync::broadcast` channel of `WorkerEvent` values,
obtainable from a running `Runner`:

```rust,no_run
# async fn example(runner: &pgworker::Runner) {
let mut events = runner.events().subscribe();
while let Ok(event) = events.recv().await {
    if let pgworker::WorkerEvent::JobSuccess { job_id } = event {
        println!("job {job_id} completed");
    }
}
# }
```

Every event is also emitted as a `tracing` event/span with the same structured fields, so
applications that already use `tracing` subscribers don't need to additionally wire up the
broadcast channel.

## Event categories

Mirroring graphile-worker's `WorkerEventMap`, grouped the same way:

- **Pool** — created, listen connect/success/error, released, graceful/forceful shutdown phases.
- **Worker** — created, released, job claimed/success/failed/permanently-failed.
- **Local queue** — init, mode changes, batch fetched, jobs returned, refetch-delay start/abort.
- **Cron** — scheduled, backfilled.

> **Status**: today only a small subset of job/pool events exists as scaffolding
> (`pgworker-runtime::WorkerEvent`); the full set grows alongside the runtime milestones
> (`PLAN.md` M2–M6).
