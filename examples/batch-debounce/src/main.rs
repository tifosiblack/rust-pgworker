//! rust-pgworker example: debouncing/batching via `job_key` + `job_key_mode`.
//!
//! Demonstrates the pattern from `docs/job-key.md#array-payload-merging`: repeated calls to
//! `add_job` with the same `job_key` and an array payload accumulate into a single job, which
//! still runs at the originally scheduled time (`job_key_mode: preserve_run_at`) rather than
//! being pushed back by every new event.
//!
//! Array payloads are harder to validate by hand than objects, which is where
//! [`zod-rs`](https://zod.rs) earns its keep: `array(EventItem::schema())` composes a derived
//! per-item schema with the `array()` builder to validate the whole merged batch in one call.

use chrono::Utc;
use pgworker::{JobKeyMode, JobSpec, TaskList, WorkerOptions};
use serde::{Deserialize, Serialize};
use serde_json::json;
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct EventItem {
    #[zod(min(1.0), int)]
    id: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let schema = "pgworker";

    let tasks = TaskList::new().task("process_events", |job| async move {
        let events = array(EventItem::schema())
            .safe_parse(&job.payload)
            .map_err(|e| e.to_string())?;
        println!("processing merged batch: {events:?}");
        Ok(())
    });

    // A 2-second window: the batch runs at `run_at`, no matter how many events arrive before then.
    let run_at = Utc::now() + chrono::Duration::seconds(2);

    let first = pgworker::quick_add_job(
        &connection_string,
        schema,
        &JobSpec {
            job_key: Some("my_batch".to_string()),
            job_key_mode: JobKeyMode::PreserveRunAt,
            run_at: Some(run_at),
            ..JobSpec::new("process_events")
        }
        .with_payload(json!([{ "id": 1 }])),
    )
    .await?;
    println!(
        "first event queued, job {} scheduled for {}",
        first.id, first.run_at
    );

    // A later call with the same key and an array payload merges into the same job instead of
    // replacing it, and keeps the original `run_at` (preserve_run_at).
    let second = pgworker::quick_add_job(
        &connection_string,
        schema,
        &JobSpec {
            job_key: Some("my_batch".to_string()),
            job_key_mode: JobKeyMode::PreserveRunAt,
            run_at: Some(Utc::now() + chrono::Duration::minutes(5)), // ignored: same key, same mode
            ..JobSpec::new("process_events")
        }
        .with_payload(json!([{ "id": 2 }])),
    )
    .await?;
    assert_eq!(
        first.id, second.id,
        "the second call merges into the same job"
    );
    assert_eq!(
        first.run_at, second.run_at,
        "preserve_run_at keeps the original run_at"
    );
    println!(
        "second event merged into job {}, payload is now {}",
        second.id, second.payload
    );

    // Wait out the window, then run whatever's due — just the one merged job.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let options = WorkerOptions::new(connection_string, tasks).schema(schema);
    pgworker::run_once(options).await?;
    Ok(())
}

trait WithPayload {
    fn with_payload(self, payload: serde_json::Value) -> Self;
}

impl WithPayload for JobSpec {
    fn with_payload(mut self, payload: serde_json::Value) -> Self {
        self.payload = payload;
        self
    }
}
