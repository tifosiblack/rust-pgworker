use thiserror::Error;

/// Errors shared across the rust-pgworker crates.
///
/// Variants map to graphile-worker's documented error codes where one exists (see upstream
/// `docs/error-handling.md#error-codes`), so error messages stay recognisable to users migrating
/// from graphile-worker.
#[derive(Debug, Error)]
pub enum WorkerError {
    /// Invalid `job_key_mode` value; upstream error code `GWBKM`.
    #[error(
        "GWBKM: invalid job_key_mode {0:?}, expected 'replace', 'preserve_run_at' or 'unsafe_dedupe'"
    )]
    InvalidJobKeyMode(String),

    #[error("invalid crontab entry: {0}")]
    InvalidCrontab(String),

    #[error("database error: {0}")]
    Database(String),

    #[error("migration error: {0}")]
    Migration(String),

    #[error("configuration error: {0}")]
    Config(String),
}
