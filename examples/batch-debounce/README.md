# batch-debounce

Shows the `job_key` + `job_key_mode: preserve_run_at` pattern for batching multiple events into one
job with a fixed execution window (see [Job key](../../docs/job-key.md#array-payload-merging)).

```sh
docker compose up -d
export DATABASE_URL=postgres://postgres:postgres@localhost:55450/pgworker
cargo run -p batch-debounce
```

Queues two events under the same `job_key` two seconds apart; the second merges into the first
job's array payload instead of creating a new one, and keeps the original `run_at`. Once the
window elapses, `run_once` processes the single merged job.

The merged array payload is validated with [`zod-rs`](https://zod.rs)'s `array()` builder
composed with a derived per-item schema — see
[Validating payloads](../../docs/tasks.md#validating-payloads).
