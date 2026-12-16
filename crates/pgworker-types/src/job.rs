use chrono::{DateTime, Utc};
use serde_json::Value;

/// A job as stored in `<schema>.jobs` (the public view over `_private_jobs`).
///
/// Field names intentionally mirror graphile-worker's `jobs` view columns so anything ported from
/// the TypeScript implementation (including documentation) maps 1:1.
#[derive(Debug, Clone, PartialEq)]
pub struct Job {
    pub id: i64,
    pub task_identifier: String,
    pub payload: Value,
    pub queue_name: Option<String>,
    pub run_at: DateTime<Utc>,
    pub attempts: i16,
    pub max_attempts: i16,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub key: Option<String>,
    pub priority: i16,
    pub flags: Option<Vec<String>>,
}

/// The parameters accepted by `add_job`/`add_jobs`, mirroring the SQL function's parameter list
/// and defaults (see `docs/sql-add-job.md` once written, and upstream's `sql-add-job.md`).
#[derive(Debug, Clone, PartialEq)]
pub struct JobSpec {
    pub identifier: String,
    pub payload: Value,
    pub queue_name: Option<String>,
    pub run_at: Option<DateTime<Utc>>,
    pub max_attempts: Option<i16>,
    pub job_key: Option<String>,
    pub priority: Option<i16>,
    pub flags: Option<Vec<String>>,
    pub job_key_mode: super::JobKeyMode,
}

impl JobSpec {
    /// A minimal spec with just a task identifier and an empty JSON object payload, matching
    /// `add_job`'s defaults.
    pub fn new(identifier: impl Into<String>) -> Self {
        Self {
            identifier: identifier.into(),
            payload: Value::Object(Default::default()),
            queue_name: None,
            run_at: None,
            max_attempts: None,
            job_key: None,
            priority: None,
            flags: None,
            job_key_mode: super::JobKeyMode::default(),
        }
    }
}
