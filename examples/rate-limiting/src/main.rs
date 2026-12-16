//! rust-pgworker example: forbidden_flags-based rate limiting.
//!
//! Full behaviour lands with milestone M5 (forbidden flags); see `PLAN.md` §6 and upstream
//! `docs/forbidden-flags.md`.
//!
//! Recommended pattern: validate the payload with [`zod-rs`](https://zod.rs) before touching an
//! external API (here, an SMS provider) — catching a malformed phone number locally is much
//! cheaper than discovering it from a provider error.

use pgworker::{TaskList, WorkerOptions};
use serde::{Deserialize, Serialize};
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct SmsPayload {
    #[zod(regex(r"^\+[1-9]\d{6,14}$"))]
    to: String,
    #[zod(min_length(1), max_length(160))]
    body: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tasks = TaskList::new().task("send_sms", |payload| async move {
        let SmsPayload { to, body } =
            SmsPayload::validate_and_parse(&payload).map_err(|e| e.to_string())?;
        println!("sending sms to {to}: {body}");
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
