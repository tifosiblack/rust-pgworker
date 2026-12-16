# batch-debounce

Shows the `job_key` + `job_key_mode: preserve_run_at` pattern for batching multiple events into one
job with a fixed execution window (see upstream `docs/job-key.md#array-payload-merging` and
`PLAN.md` §5).

Status: scaffolding only until `PLAN.md` milestone M1 (job-key state machine) lands.
