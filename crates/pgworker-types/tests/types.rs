//! Tests for the public vocabulary types.

use pgworker_types::{JobKeyMode, WorkerError};

#[test]
fn job_key_modes_round_trip_through_their_sql_spelling() {
    for (mode, text) in [
        (JobKeyMode::Replace, "replace"),
        (JobKeyMode::PreserveRunAt, "preserve_run_at"),
        (JobKeyMode::UnsafeDedupe, "unsafe_dedupe"),
    ] {
        assert_eq!(mode.as_str(), text);
        assert_eq!(JobKeyMode::parse(text), Some(mode));
    }
}

#[test]
fn job_key_mode_rejects_anything_else() {
    for text in ["", "Replace", "replace ", "dedupe"] {
        assert_eq!(JobKeyMode::parse(text), None, "{text:?}");
    }
}

#[test]
fn invalid_job_key_mode_error_keeps_the_upstream_code() {
    let message = WorkerError::InvalidJobKeyMode("nope".to_string()).to_string();
    assert!(message.starts_with("GWBKM: "), "{message}");
    assert!(message.contains("\"nope\""), "{message}");
}
