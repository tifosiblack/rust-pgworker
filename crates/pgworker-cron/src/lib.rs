//! Crontab parsing and schedule computation, matching graphile-worker's crontab grammar:
//!
//! ```text
//! * * * * * task ?opts {payload}
//! ```
//!
//! See `PLAN.md` §7 for the full grammar (including `?id=`, `?fill=`, `?max=`, `?queue=`,
//! `?jobKey=`, `?jobKeyMode=`, `?priority=`) and upstream `docs/cron.md` for the reference
//! behaviour this must reproduce, including backfill via time phrases like `4w3d2h1m`.

use pgworker_types::{JobKeyMode, WorkerError};

/// One parsed line of a crontab file.
#[derive(Debug, Clone, PartialEq)]
pub struct CrontabEntry {
    pub minute: TimeField,
    pub hour: TimeField,
    pub day_of_month: TimeField,
    pub month: TimeField,
    pub day_of_week: TimeField,
    pub task_identifier: String,
    pub id: Option<String>,
    pub fill_seconds: Option<u32>,
    pub max_attempts: Option<i16>,
    pub queue_name: Option<String>,
    pub job_key: Option<String>,
    pub job_key_mode: Option<JobKeyMode>,
    pub priority: Option<i16>,
    pub payload: serde_json::Value,
}

/// A single field of the first five crontab columns: `*`, `*/n`, an explicit value, a range, or a
/// comma-separated combination of these.
#[derive(Debug, Clone, PartialEq)]
pub enum TimeField {
    Every,
    Step(u32),
    Values(Vec<u32>),
}

/// Parses a full crontab file (comments starting with `#`, blank lines ignored).
///
/// TODO(M3): implement the grammar described above; see `PLAN.md` §7.
pub fn parse_crontab(_contents: &str) -> Result<Vec<CrontabEntry>, WorkerError> {
    unimplemented!("see PLAN.md milestone M3")
}
