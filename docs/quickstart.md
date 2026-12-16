# Quickstart

> **Status**: rust-pgworker is in early development (see `PLAN.md`, kept locally and not committed).
> The commands below describe the target developer experience; most are not runnable yet.

## Run a worker

Start the fixture database and run the CLI against it:

```sh
docker compose up -d
export DATABASE_URL=postgres://postgres:postgres@localhost:55432/pgworker
cargo run -p pgworker-cli -- --schema-only   # installs/upgrades the `pgworker` schema
```

## Register a task and run it

A task is just an `async fn(payload) -> Result<(), String>` registered under a name, since Rust has
no equivalent of dynamically loading files from a `tasks/` directory (see
[Task executors](tasks.md) for why this differs from graphile-worker):

```rust,no_run
use pgworker::{TaskList, WorkerOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_email", |payload| async move {
        println!("sending email: {payload}");
        Ok(())
    });

    let options = WorkerOptions::new("postgres:///my_db", tasks);
    pgworker::run(options).await?;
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
