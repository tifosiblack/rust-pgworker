//! Minimal rust-pgworker example: register one task and run it once.
//!
//! Full behaviour lands with milestone M4 (see `PLAN.md`); this stub shows the intended shape of
//! the API so it can be wired up incrementally.
//!
//! Task payloads arrive as untyped `serde_json::Value`, so every handler should validate its
//! shape before using it. We recommend [`zod-rs`](https://zod.rs) for this: derive a
//! `ZodSchema` for the payload and call `validate_and_parse`, which validates and deserializes
//! in one step with precise, field-path error messages (see `docs/tasks.md#validating-payloads`).

use pgworker::{TaskList, WorkerOptions};
use serde::{Deserialize, Serialize};
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct HelloPayload {
    #[zod(min_length(1), max_length(100))]
    name: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("hello", |payload| async move {
        let HelloPayload { name } =
            HelloPayload::validate_and_parse(&payload).map_err(|e| e.to_string())?;
        println!("hello, {name}!");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let _options = WorkerOptions::new(connection_string, tasks);

    // TODO(M4): `pgworker::run_once(options).await?;`
    println!("hello-task example scaffolded; see PLAN.md milestone M4 to make this runnable");
    Ok(())
}
