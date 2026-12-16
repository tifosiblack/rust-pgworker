# hello-task

The smallest possible rust-pgworker example: registers one task (`hello`) and runs the worker
until there are no runnable jobs left (`run_once`).

```sh
docker compose up -d
export DATABASE_URL=postgres://postgres:postgres@localhost:55432/pgworker
cargo run -p hello-task
```

The `hello` handler validates its payload with [`zod-rs`](https://zod.rs) before using it — see
[Validating payloads](../../docs/tasks.md#validating-payloads).

Status: scaffolding only until `PLAN.md` milestone M4 lands.
