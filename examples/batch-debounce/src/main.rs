//! rust-pgworker example: debouncing/batching via `job_key` + `job_key_mode`.
//!
//! Demonstrates the pattern from upstream `docs/job-key.md#array-payload-merging`: repeated calls
//! to `add_job` with the same `job_key` and an array payload accumulate into a single job. Full
//! behaviour lands with milestone M1 (job-key state machine); see `PLAN.md` §5.
//!
//! Array payloads are harder to validate by hand than objects, which is where
//! [`zod-rs`](https://zod.rs) earns its keep: `array(EventItem::schema())` composes a derived
//! per-item schema with the `array()` builder to validate the whole merged batch in one call.

use pgworker::{JobKeyMode, JobSpec};
use serde::{Deserialize, Serialize};
use serde_json::json;
use zod_rs::prelude::*;

#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct EventItem {
    #[zod(min(1.0), int)]
    id: u64,
}

fn main() {
    let first = JobSpec {
        job_key: Some("my_batch".to_string()),
        job_key_mode: JobKeyMode::PreserveRunAt,
        ..JobSpec::new("process_events")
    }
    .with_payload(json!([{ "id": 1 }]));

    let second = JobSpec {
        job_key: Some("my_batch".to_string()),
        job_key_mode: JobKeyMode::PreserveRunAt,
        ..JobSpec::new("process_events")
    }
    .with_payload(json!([{ "id": 2 }]));

    // TODO(M1): `pgworker_db::add_job` would merge these into one job with payload
    // `[{"id":1},{"id":2}]`, running once at the originally scheduled time.
    let merged = json!([{ "id": 1 }, { "id": 2 }]);
    match array(EventItem::schema()).safe_parse(&merged) {
        Ok(_) => println!("would merge into one job: {first:?} + {second:?}"),
        Err(errors) => println!("merged batch payload is invalid: {errors}"),
    }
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
