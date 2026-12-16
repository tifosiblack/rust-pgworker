//! rust-pgworker example: running the worker inside an Axum web server, sharing one pg pool.
//!
//! Full behaviour lands with milestone M4 (library API) and a `WorkerOptions::with_pool`
//! constructor; see `PLAN.md` §8.

use pgworker::{TaskList, WorkerOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_welcome_email", |payload| async move {
        println!("sending welcome email for {payload}");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let _options = WorkerOptions::new(connection_string, tasks);

    // TODO(M4): spawn `pgworker::run(options)` alongside an Axum server bound to the same
    // Postgres pool, so an HTTP handler can call `runner.add_job(...)` directly.
    println!("embedded-axum example scaffolded; see PLAN.md milestone M4 to make this runnable");
    Ok(())
}
