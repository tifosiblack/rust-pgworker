# Task executors

A **job** is a request to do some work, queued via SQL `pgworker.add_job()` or the library
`add_job()`. A **task** is the kind of work (e.g. "send email"), identified by a **task
identifier** such as `send_email`. A **task executor** is the function that runs when a job with
that identifier is claimed.

## The biggest deviation from graphile-worker

graphile-worker discovers tasks by scanning a `tasks/` directory and dynamically `import()`-ing
matching files at startup. Compiled Rust has no equivalent: there is no runtime file-based module
loading. Instead, tasks are **registered by name before the worker starts**, using a `TaskList`:

```rust
use pgworker::TaskList;

let tasks = TaskList::new()
    .task("send_email", |payload| async move {
        // ... do the work ...
        Ok(())
    })
    .task("convert_image", |payload| async move {
        Ok(())
    });
```

This means:

- Adding a task is a code change and a rebuild, not dropping a file into a directory.
- There is no equivalent of loading `.ts` files at runtime; everything is compiled.
- Executable (shell script) task files, an experimental graphile-worker feature, are out of scope
  (see `PLAN.md`'s non-goals).

If you are migrating from graphile-worker, see [Migrating from graphile-worker](migration.md) for a
mapping from `tasks/*.js` files to `TaskList` entries.

## Task executor signature

```rust
async fn(payload: serde_json::Value) -> Result<(), String>
```

Returning `Ok(())` marks the job successful (it is deleted from the queue, matching upstream's
delete-on-success behaviour). Returning `Err(...)` fails the job and schedules a retry with
[exponential back-off](error-handling.md#task-failure).

> **Status**: the richer `JobHelpers` argument (logger, job metadata, database access, matching
> upstream's `helpers`) lands with `PLAN.md` milestone M4; today's signature is the minimal shape.
