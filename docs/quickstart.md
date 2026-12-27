# Quickstart

> **Status**: rust-pgworker is under active development (see `PLAN.md`, kept locally and not
> committed). The schema/SQL API, worker runtime (including the local queue and dynamic
> forbidden flags), cron, and library/CLI entry points described below are implemented and
> tested; admin functions (`WorkerUtils::complete_jobs` and friends) are still landing.

## Run a worker

Start the fixture database and run the CLI against it:

```sh
docker compose up -d
export DATABASE_URL=postgres://postgres:postgres@localhost:55450/pgworker
cargo run -p pgworker-cli -- --schema-only   # installs/upgrades the `pgworker` schema
```

## Register a task and run it

A task is just an `async fn(Job) -> Result<(), String>` registered under a name, since Rust has
no equivalent of dynamically loading files from a `tasks/` directory (see
[Task executors](tasks.md) for why this differs from graphile-worker):

```rust,no_run
use pgworker::{TaskList, WorkerOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_email", |job| async move {
        println!("sending email: {}", job.payload);
        Ok(())
    });

    let options = WorkerOptions::new("postgres:///my_db", tasks);
    let runner = pgworker::run(options).await?;
    runner.wait().await; // blocks until Ctrl-C or SIGTERM, then shuts down gracefully
    Ok(())
}
```

## Queue a job from SQL

Once the schema is installed, jobs can be queued directly from SQL, exactly like graphile-worker:

```sql
SELECT pgworker.add_job('send_email', json_build_object('to', 'someone@example.com'));
```

See [`examples/`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples) for runnable
programs covering cron jobs, batching/debouncing, embedding in a web server, and more.
