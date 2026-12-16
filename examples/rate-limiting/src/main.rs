//! rust-pgworker example: forbidden_flags-based rate limiting.
//!
//! Full behaviour lands with milestone M5 (forbidden flags); see `PLAN.md` §6 and upstream
//! `docs/forbidden-flags.md`.

use pgworker::{TaskList, WorkerOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_sms", |payload| async move {
        println!("sending sms: {payload}");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let _options = WorkerOptions::new(connection_string, tasks);

    // TODO(M5): pass a `forbidden_flags` closure (e.g. backed by a token-bucket cache) to skip
    // jobs flagged "sms:rate-limited" until capacity frees up.
    println!("rate-limiting example scaffolded; see PLAN.md milestone M5 to make this runnable");
    Ok(())
}
