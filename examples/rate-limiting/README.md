# rate-limiting

Uses `forbidden_flags` to skip jobs flagged as rate-limited until capacity frees up, matching the
pattern in upstream `docs/forbidden-flags.md`.

The `send_sms` handler validates its payload with [`zod-rs`](https://zod.rs) before using it — see
[Validating payloads](../../docs/tasks.md#validating-payloads).

Status: scaffolding only until `PLAN.md` milestone M5 lands.
