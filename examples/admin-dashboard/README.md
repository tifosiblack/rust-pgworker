# admin-dashboard

Demonstrates `WorkerUtils`'s admin functions — `complete_jobs`, `permanently_fail_jobs`,
`reschedule_jobs`, `force_unlock_workers` and `cleanup` — for building an ops dashboard or CLI
tool without running a worker loop. See [Admin functions](../../docs/admin-functions.md).

Each operation is wrapped in a `handle_*` function that validates a JSON request body with
[`zod-rs`](https://zod.rs)'s derive macro before calling into `WorkerUtils`, matching the shape
of an `axum`/`actix-web` handler — see [Validating payloads](../../docs/tasks.md#validating-payloads).
A real HTTP framework dependency is deliberately left out to keep the example focused, the same
way `embedded-axum` does.

Run it against a scratch database:

```sh
DATABASE_URL=postgres://postgres:postgres@localhost:5432/pgworker cargo run -p admin-dashboard
```
