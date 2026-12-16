/// Behaviour when `add_job` is called with a `job_key` that already has a pending/failed job.
///
/// The three variants and their semantics are a direct port of graphile-worker's `job_key_mode`
/// (see upstream `docs/job-key.md`); the exact state machine lives in `pgworker-db` since it needs
/// a database round trip to implement, but the enum itself is a plain type so it can be shared with
/// the crontab parser (`?jobKeyMode=`) and the public library API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JobKeyMode {
    /// Overwrite the unlocked job with the new values (merging array payloads), updating `run_at`.
    /// Locked jobs cause a new job to be scheduled instead. This is the default.
    #[default]
    Replace,
    /// Like `Replace`, but keeps the existing `run_at` unless the existing job already failed.
    PreserveRunAt,
    /// Only insert if no existing job (locked, pending or permanently failed) has the same key;
    /// never updates an existing job. Dangerous: the triggering event may be silently dropped.
    UnsafeDedupe,
}

impl JobKeyMode {
    /// Parses the three SQL/crontab string values, matching graphile-worker's accepted inputs.
    /// Returns `None` for anything else, which callers should surface as error code `GWBKM`
    /// (invalid `job_key_mode`), matching upstream's documented error code.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "replace" => Some(Self::Replace),
            "preserve_run_at" => Some(Self::PreserveRunAt),
            "unsafe_dedupe" => Some(Self::UnsafeDedupe),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Replace => "replace",
            Self::PreserveRunAt => "preserve_run_at",
            Self::UnsafeDedupe => "unsafe_dedupe",
        }
    }
}
