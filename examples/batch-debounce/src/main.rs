//! rust-pgworker example: debouncing/batching via `job_key` + `job_key_mode`.
//!
//! Demonstrates the pattern from upstream `docs/job-key.md#array-payload-merging`: repeated calls
//! to `add_job` with the same `job_key` and an array payload accumulate into a single job. Full
//! behaviour lands with milestone M1 (job-key state machine); see `PLAN.md` §5.

use pgworker::{JobKeyMode, JobSpec};
use serde_json::json;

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
    println!("would merge into one job: {first:?} + {second:?}");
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
