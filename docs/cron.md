# Recurring tasks (crontab)

rust-pgworker schedules recurring jobs from a crontab file using the same grammar as
graphile-worker (see `PLAN.md` §7), so an existing graphile-worker crontab file should work
unchanged:

```crontab
# ┌───────────── UTC minute (0 - 59)
# │ ┌───────────── UTC hour (0 - 23)
# │ │ ┌───────────── UTC day of the month (1 - 31)
# │ │ │ ┌───────────── UTC month (1 - 12)
# │ │ │ │ ┌───────────── UTC day of the week (0 - 6, Sunday to Saturday)
# │ │ │ │ │ ┌────── task identifier
# │ │ │ │ │ │    ┌───── optional ?opts
# │ │ │ │ │ │    │     ┌── optional {payload}
# * * * * * task ?opts {payload}
```

Supported `opts` (prefixed with `?`, `&`-separated, matching upstream exactly):

- `id=` — a stable identifier for this crontab entry (defaults to the task identifier).
- `fill=` — a time phrase (e.g. `4w3d2h1m`) to backfill missed runs after downtime.
- `max=` — overrides `max_attempts` for scheduled jobs.
- `queue=` — adds scheduled jobs to a named queue.
- `jobKey=` / `jobKeyMode=` — see [Job key](job-key.md).
- `priority=` — overrides job priority.

Every crontab job gets a `_cron: { ts, backfilled }` object merged into its payload, exactly as
upstream documents.

## Guarantees

- No duplicate schedules, even across multiple running instances (scheduling is transactional
  against the known-crontabs table).
- Backfill only affects previously-known entries, not newly added ones.
- Scheduled jobs go through the normal queue, so they get the same retries/back-off as any other job.

See [`examples/cron-digest`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples/cron-digest)
for a runnable crontab-scheduled task.
