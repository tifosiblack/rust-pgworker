//! Minimal rust-pgworker example: register one task and run it once.
//!
//! Full behaviour lands with milestone M4 (see `PLAN.md`); this stub shows the intended shape of
//! the API so it can be wired up incrementally.

use pgworker::{TaskList, WorkerOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("hello", |payload| async move {
        println!("hello task received payload: {payload}");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let _options = WorkerOptions::new(connection_string, tasks);

    // TODO(M4): `pgworker::run_once(options).await?;`
    println!("hello-task example scaffolded; see PLAN.md milestone M4 to make this runnable");
    Ok(())
}
