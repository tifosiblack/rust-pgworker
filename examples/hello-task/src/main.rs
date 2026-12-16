//! Minimal rust-pgworker example: register one task, add a job, and drain it with `run_once`.
//!
//! Task payloads arrive as untyped `serde_json::Value` (on `Job::payload`), so every handler
//! should validate its shape before using it. We recommend [`zod-rs`](https://zod.rs) for this:
//! derive a `ZodSchema` for the payload and call `validate_and_parse`, which validates and
//! deserializes in one step with precise, field-path error messages (see
//! `docs/tasks.md#validating-payloads`).

use pgworker::{JobSpec, TaskList, WorkerOptions};
use serde::{Deserialize, Serialize};
use serde_json::json;
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct HelloPayload {
    #[zod(min_length(1), max_length(100))]
    name: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("hello", |job| async move {
        let HelloPayload { name } =
            HelloPayload::validate_and_parse(&job.payload).map_err(|e| e.to_string())?;
        println!("hello, {name}!");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());

    pgworker::quick_add_job(
        &connection_string,
        "pgworker",
        &JobSpec {
            payload: json!({ "name": "world" }),
            ..JobSpec::new("hello")
        },
    )
    .await?;

    let options = WorkerOptions::new(connection_string, tasks);
    pgworker::run_once(options).await?;
    Ok(())
}
