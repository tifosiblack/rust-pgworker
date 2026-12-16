//! rust-pgworker example: a crontab-scheduled recurring job.
//!
//! Full behaviour lands with milestone M3 (crontab) + M4 (library API); see `PLAN.md`.
//!
//! Cron-triggered payloads can carry extra scheduler metadata (upstream's `_cron` key), so the
//! [`zod-rs`](https://zod.rs) schema below only constrains the fields the task actually reads and
//! leaves unknown keys alone (the default, non-`.strict()` behaviour).

use pgworker::{TaskList, WorkerOptions};
use serde::{Deserialize, Serialize};
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct DigestPayload {
    #[zod(email)]
    recipient: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_digest", |payload| async move {
        let DigestPayload { recipient } =
            DigestPayload::validate_and_parse(&payload).map_err(|e| e.to_string())?;
        println!("sending the daily digest to {recipient}");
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
