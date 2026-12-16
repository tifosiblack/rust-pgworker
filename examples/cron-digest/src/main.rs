//! rust-pgworker example: a crontab-scheduled recurring job.
//!
//! Full behaviour lands with milestone M3 (crontab) + M4 (library API); see `PLAN.md`.

use pgworker::{TaskList, WorkerOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_digest", |_payload| async move {
        println!("sending the daily digest");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let _options = WorkerOptions::new(connection_string, tasks);

    // A crontab file (see `crontab` next to this example) would schedule:
    //   0 9 * * * send_digest
    // TODO(M3/M4): wire up `--crontab crontab` once cron scheduling lands.
    println!("cron-digest example scaffolded; see PLAN.md milestones M3/M4 to make this runnable");
    Ok(())
}
