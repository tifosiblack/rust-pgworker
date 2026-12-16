//! rust-pgworker example: a crontab-scheduled recurring job.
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
    let tasks = TaskList::new().task("send_digest", |job| async move {
        let DigestPayload { recipient } =
            DigestPayload::validate_and_parse(&job.payload).map_err(|e| e.to_string())?;
        println!("sending the daily digest to {recipient}");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    // See `crontab` next to this file: `0 9 * * * send_digest {"recipient":"team@example.com"}`.
    let crontab = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/crontab"))?;
    let options = WorkerOptions::new(connection_string, tasks).crontab(crontab);

    let runner = pgworker::run(options).await?;
    runner.wait().await;
    Ok(())
}
