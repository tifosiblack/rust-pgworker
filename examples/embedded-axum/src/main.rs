//! rust-pgworker example: running the worker inside an Axum web server, sharing one pg pool.
//!
//! A real web server would mount an HTTP router (e.g. with `axum`) alongside the running
//! `Runner`, sharing its connection pool, and call `runner.add_job(...)` from a request handler
//! to enqueue work. This example shows that `add_job`/`run`/`stop` half without taking on the
//! `axum` dependency, to keep the example focused.
//!
//! Validate the HTTP-facing payload with [`zod-rs`](https://zod.rs) before it ever reaches the
//! task handler, so malformed requests fail fast with a field-path error instead of panicking
//! deep inside business logic.

use pgworker::{JobSpec, TaskList, WorkerOptions};
use serde::{Deserialize, Serialize};
use serde_json::json;
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct WelcomeEmailPayload {
    #[zod(positive, int)]
    user_id: u64,
    #[zod(email)]
    email: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_welcome_email", |job| async move {
        let WelcomeEmailPayload { user_id, email } =
            WelcomeEmailPayload::validate_and_parse(&job.payload).map_err(|e| e.to_string())?;
        println!("sending welcome email to {email} (user #{user_id})");
        Ok(())
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let options = WorkerOptions::new(connection_string, tasks);
    let runner = pgworker::run(options).await?;

    // Simulating what an HTTP POST /signup handler would do: enqueue a job and respond.
    runner
        .add_job(&JobSpec {
            payload: json!({ "user_id": 42, "email": "new-user@example.com" }),
            ..JobSpec::new("send_welcome_email")
        })
        .await?;

    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    runner.stop().await;
    Ok(())
}
