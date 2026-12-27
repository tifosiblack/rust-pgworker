# Task executors

A **job** is a request to do some work, queued via SQL `pgworker.add_job()` or the library
`add_job()`. A **task** is the kind of work (e.g. "send email"), identified by a **task
identifier** such as `send_email`. A **task executor** is the function that runs when a job with
that identifier is claimed.

To write tasks in TypeScript or JavaScript instead of Rust, see [TypeScript tasks](typescript.md).
The rest of this page is about Rust.

## The biggest deviation from graphile-worker

graphile-worker discovers tasks by scanning a `tasks/` directory and dynamically `import()`-ing
matching files at startup. Compiled Rust has no equivalent: there is no runtime file-based module
loading. Instead, tasks are **registered by name before the worker starts**, using a `TaskList`:

```rust
use pgworker::TaskList;

let tasks = TaskList::new()
    .task("send_email", |job| async move {
        // job.payload is the untyped JSON payload; job also carries id, attempts,
        // task_identifier, run_at, and the other `jobs` view columns.
        Ok(())
    })
    .task("convert_image", |job| async move {
        Ok(())
    });
```

This means:

- Adding a task is a code change and a rebuild, not dropping a file into a directory.
- Executable (shell script) task files, an experimental graphile-worker feature, are out of scope
  (see `PLAN.md`'s non-goals).

If you are migrating from graphile-worker, see [Migrating from graphile-worker](migration.md) for a
mapping from `tasks/*.js` files to `TaskList` entries, or how to keep them.

## Task executor signature

```rust
async fn(job: pgworker::Job) -> Result<(), String>
```

Returning `Ok(())` marks the job successful (it is deleted from the queue, matching upstream's
delete-on-success behaviour). Returning `Err(...)` fails the job and schedules a retry with
[exponential back-off](error-handling.md#task-failure). `Job` carries everything from the
`<schema>.jobs` view (id, `task_identifier`, `payload`, `attempts`, `run_at`, ...) — there is no
separate `JobHelpers` argument; direct database access or a structured logger from within a
handler is left to the application (e.g. via its own connection pool captured in the closure).

## Validating payloads

`job.payload` arrives as an untyped `serde_json::Value` — there is no compile-time guarantee about
its shape, since it was serialized from whatever the caller passed to `add_job()` (SQL or
library), potentially a long time ago under an older version of the task. **We recommend
validating every payload at the top of the handler** rather than trusting its shape, using
[`zod-rs`](https://zod.rs), a Zod-inspired runtime schema validation library for Rust.

Derive a schema from a struct and validate-and-parse in one call:

```rust
use serde::{Deserialize, Serialize};
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct SendEmailPayload {
    #[zod(email)]
    to: String,
    #[zod(min_length(1), max_length(200))]
    subject: String,
}

let tasks = TaskList::new().task("send_email", |job| async move {
    let SendEmailPayload { to, subject } =
        SendEmailPayload::validate_and_parse(&job.payload).map_err(|e| e.to_string())?;
    // ... send the email ...
    Ok(())
});
```

`validate_and_parse` returns a `Result`, so a malformed payload turns into a task failure (with a
precise, field-path error message such as `to: Invalid email address`) and is retried with
back-off like any other error, instead of panicking deep inside the handler on a missing or
mistyped field. For array payloads (e.g. the [batch/debounce pattern](job-key.md)), compose a
derived schema with the `array()` builder: `array(Item::schema()).safe_parse(&payload)`. See the
`examples/` directory for a validated handler in every example task, and `examples/admin-dashboard`
for validating HTTP request bodies with zod-rs's standalone builder API (`object()`, `string()`,
`number()`, `array()`) when there is no payload struct to derive from.
