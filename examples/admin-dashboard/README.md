# admin-dashboard

A small HTTP API wrapping the admin functions (complete/permanently-fail/reschedule jobs,
force-unlock workers, cleanup), for building an ops dashboard without running a worker loop.

HTTP request bodies are validated with [`zod-rs`](https://zod.rs)'s standalone builder API
(`object()`, `string()`, `number()`, `array()`) before calling into the admin functions — see
[Validating payloads](../../docs/tasks.md#validating-payloads).

Status: scaffolding only until `PLAN.md` milestone M6 lands.
