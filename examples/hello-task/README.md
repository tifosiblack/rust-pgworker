# hello-task

The smallest possible rust-pgworker example: registers one task (`hello`) and runs the worker
until there are no runnable jobs left (`run_once`).

```sh
docker compose up -d
export DATABASE_URL=postgres://postgres:postgres@localhost:55432/pgworker
cargo run -p hello-task
```

Status: scaffolding only until `PLAN.md` milestone M4 lands.
