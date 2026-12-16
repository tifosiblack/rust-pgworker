# embedded-axum

Runs the worker pool inside an Axum web server, sharing a single Postgres pool between HTTP
handlers (which call `add_job`) and the worker loop.

The `send_welcome_email` handler validates its payload with [`zod-rs`](https://zod.rs) before
using it — see [Validating payloads](../../docs/tasks.md#validating-payloads).

Status: scaffolding only until `PLAN.md` milestone M4 lands.
