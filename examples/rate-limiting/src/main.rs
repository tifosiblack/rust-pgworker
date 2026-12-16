//! rust-pgworker example: `forbidden_flags_fn`-based rate limiting.
//!
//! Jobs carrying a `"sms:rate-limited"` flag are skipped (left for a later poll) whenever the
//! shared token bucket below is empty, rather than claimed and run. See `PLAN.md` §6 and
//! upstream `docs/forbidden-flags.md` for the semantics this mirrors.
//!
//! Recommended pattern: validate the payload with [`zod-rs`](https://zod.rs) before touching an
//! external API (here, an SMS provider) — catching a malformed phone number locally is much
//! cheaper than discovering it from a provider error.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use pgworker::{JobSpec, TaskList, WorkerOptions};
use serde::{Deserialize, Serialize};
use serde_json::json;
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
    // A toy token bucket standing in for a real SMS provider's rate limit: at most 2 messages in
    // flight, refilling one token every 500ms.
    const MAX_TOKENS: u32 = 2;
    let tokens = Arc::new(AtomicU32::new(MAX_TOKENS));

    let refill_tokens = Arc::clone(&tokens);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let mut current = refill_tokens.load(Ordering::SeqCst);
            while current < MAX_TOKENS {
                match refill_tokens.compare_exchange(
                    current,
                    current + 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break,
                    Err(actual) => current = actual,
                }
            }
        }
    });

    let handler_tokens = Arc::clone(&tokens);
    let tasks = TaskList::new().task("send_sms", move |job| {
        let tokens = Arc::clone(&handler_tokens);
        async move {
            tokens.fetch_sub(1, Ordering::SeqCst);
            let SmsPayload { to, body } =
                SmsPayload::validate_and_parse(&job.payload).map_err(|e| e.to_string())?;
            println!("sending sms to {to}: {body}");
            Ok(())
        }
    });

    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());

    for i in 0..3 {
        pgworker::quick_add_job(
            &connection_string,
            "pgworker",
            &JobSpec {
                payload: json!({ "to": "+15551234567", "body": format!("your code is {i}") }),
                flags: Some(vec!["sms:rate-limited".to_string()]),
                ..JobSpec::new("send_sms")
            },
        )
        .await?;
    }

    // Re-evaluated fresh before every poll: while the bucket is empty, jobs flagged
    // "sms:rate-limited" are left for the next poll instead of being claimed.
    let forbidden_tokens = Arc::clone(&tokens);
    let options =
        WorkerOptions::new(connection_string, tasks).forbidden_flags_fn(Arc::new(move || {
            let tokens = Arc::clone(&forbidden_tokens);
            Box::pin(async move {
                if tokens.load(Ordering::SeqCst) == 0 {
                    vec!["sms:rate-limited".to_string()]
                } else {
                    Vec::new()
                }
            })
        }));

    // `run` (rather than `run_once`) so the worker keeps polling and picks up the third job once
    // the bucket refills a token, instead of exiting as soon as the first poll finds it forbidden.
    let runner = pgworker::run(options).await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    runner.stop().await;
    Ok(())
}
