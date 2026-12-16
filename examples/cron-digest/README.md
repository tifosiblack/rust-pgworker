# cron-digest

A recurring task scheduled with a crontab entry, matching graphile-worker's crontab grammar
(`PLAN.md` §7):

```crontab
0 9 * * * send_digest
```

The `send_digest` handler validates its payload with [`zod-rs`](https://zod.rs) before using it —
see [Validating payloads](../../docs/tasks.md#validating-payloads).

Status: scaffolding only until `PLAN.md` milestones M3 (cron) and M4 (library API) land.
