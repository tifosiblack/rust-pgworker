//! rust-pgworker example: a small HTTP API over the admin functions (`WorkerUtils` equivalent).
//!
//! Full behaviour lands with milestone M6 (admin functions); see `PLAN.md` §8.
//!
//! Admin endpoints accept arbitrary JSON request bodies (job id lists, reschedule parameters,
//! ...), so we validate them with [`zod-rs`](https://zod.rs)'s runtime schema builder before
//! calling into the admin functions — see upstream's own Axum integration example at
//! <https://zod.rs> for the equivalent `extract::Json` + `safe_parse` pattern.

use serde_json::json;
use zod_rs::prelude::*;

/// Request body schema for `POST /jobs/permanently-fail`.
fn permanently_fail_request_schema() -> impl Schema<serde_json::Value> {
    object()
        .field("job_ids", array(number().int().positive()).min(1))
        .field("reason", string().min(1).max(500))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // TODO(M6): expose complete_jobs/permanently_fail_jobs/reschedule_jobs/force_unlock_workers/
    // cleanup over a small HTTP API, e.g. with axum, backed by a `WorkerUtils`-equivalent handle.
    let example_request = json!({ "job_ids": [1, 2, 3], "reason": "exceeded max attempts" });
    match permanently_fail_request_schema().safe_parse(&example_request) {
        Ok(_) => println!("request body is valid: {example_request}"),
        Err(errors) => println!("request body is invalid: {errors}"),
    }
    println!("admin-dashboard example scaffolded; see PLAN.md milestone M6 to make this runnable");
    Ok(())
}
