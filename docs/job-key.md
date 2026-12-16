# Job key

Giving a job a `job_key` when you call `add_job` lets you replace, update or remove it later —
useful for debouncing, throttling, and ensuring at most one pending job per logical entity. The
semantics are a direct port of graphile-worker's (see upstream `docs/job-key.md`); nothing here is
intentionally different.

## `job_key_mode`

- `replace` (default) — overwrite the unlocked job with new values, including `run_at`. Good for
  **debouncing**: each call pushes execution further out.
- `preserve_run_at` — overwrite the unlocked job but keep the original `run_at`. Good for
  **throttling**: execution happens at most once per window regardless of how many calls arrive.
- `unsafe_dedupe` — only insert if no job with this key exists at all (even locked or permanently
  failed); never updates. Can silently drop the triggering event — use with care.

If the matched job is currently locked (running), a *new* job is scheduled instead, and the old
job's key is cleared so it won't be matched again.

## Array payload merging

If both the existing and the new payload are JSON arrays, they are concatenated instead of
replaced — the basis for accumulating a batch of events into one job:

```sql
SELECT pgworker.add_job('process_events', '[{"id": 1}]'::json,
  job_key := 'my_batch', job_key_mode := 'preserve_run_at', run_at := NOW() + INTERVAL '10 seconds');
-- a later call with '[{"id": 2}]' and the same key merges to [{"id": 1}, {"id": 2}]
```

See [`examples/batch-debounce`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples/batch-debounce)
for a runnable version of this pattern.

## Removing jobs

```sql
SELECT pgworker.remove_job('my_batch');
```

A locked (running) job cannot be removed outright; its key is cleared so it won't run again via
that key, but the in-flight execution completes.

## Rust usage

```rust
use pgworker::{JobKeyMode, JobSpec};

utils
    .add_job(&JobSpec {
        job_key: Some("my_batch".to_string()),
        job_key_mode: JobKeyMode::PreserveRunAt,
        ..JobSpec::new("process_events")
    })
    .await?;
```
