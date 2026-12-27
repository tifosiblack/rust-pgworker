# Error handling

## Task failure

If a task executor returns `Err`, the job fails and is rescheduled with exponential back-off:
`exp(least(10, attempt))` seconds, identical to graphile-worker (see
[Exponential back-off](#exponential-back-off) below). After about 4 hours, retries settle into a
roughly 6-hour cadence until `max_attempts` is reached.

A handler that panics counts as a failure too: the job records the panic message as its last error
and is retried, and the worker carries on. This relies on unwinding, so it does not apply to a
binary built with `panic = "abort"`.

## Exponential back-off

| attempt | delay |
|---|---|
| 1 | ~2.7s |
| 2 | ~7.4s |
| 5 | ~2m 28s |
| 10+ | ~6h 7m (capped) |

Reproduced exactly from graphile-worker's documented table; see
`crates/pgworker-runtime/src/backoff.rs` for the implementation and its unit test.

## Termination signal

`SIGINT`/`SIGTERM` triggers a graceful shutdown: stop claiming new jobs, wait for in-flight jobs to
finish, then exit. A second signal within 5 seconds triggers a forceful shutdown: in-flight jobs are
released back to the queue to retry elsewhere, and the process exits immediately.

## Instantaneous exit

A worker killed without a chance to clean up (`SIGKILL`, power loss, segfault) leaves its claimed
jobs locked. A background sweep runs every 8–10 minutes (jittered) and unlocks jobs whose lock is
older than 4 hours, exactly as graphile-worker does. [`force_unlock_workers`](admin-functions.md)
can unlock them sooner if you can detect the crash externally.

## Schema migration during a run

If a running worker sees a breaking migration has been applied (via a Postgres `NOTIFY`), it shuts
down cleanly rather than running against a schema it doesn't understand.

## Error codes

- `GWBKM` — invalid `job_key_mode`; expected `replace`, `preserve_run_at` or `unsafe_dedupe`.
