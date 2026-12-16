//! End-to-end integration tests for the `pgworker` CLI binary (M4), against a real Postgres
//! instance (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is unset.

use std::process::Command;

fn test_database_url() -> Option<String> {
    std::env::var("DATABASE_URL").ok()
}

#[test]
fn schema_only_installs_the_schema_then_exits() {
    let Some(url) = test_database_url() else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let output = Command::new(env!("CARGO_BIN_EXE_pgworker"))
        .args([
            "--connection",
            &url,
            "--schema",
            "pgworker_test_cli_schema_only",
            "--schema-only",
        ])
        .output()
        .expect("failed to run pgworker binary");

    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn cleanup_runs_against_a_real_schema() {
    let Some(url) = test_database_url() else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let schema = "pgworker_test_cli_cleanup";

    // Install the schema first (--cleanup does not create it).
    let schema_only = Command::new(env!("CARGO_BIN_EXE_pgworker"))
        .args(["--connection", &url, "--schema", schema, "--schema-only"])
        .output()
        .expect("failed to run pgworker binary");
    assert!(schema_only.status.success());

    let output = Command::new(env!("CARGO_BIN_EXE_pgworker"))
        .args([
            "--connection",
            &url,
            "--schema",
            schema,
            "--cleanup",
            "GC_JOB_QUEUES,GC_TASK_IDENTIFIERS,DELETE_PERMAFAILED_JOBS",
        ])
        .output()
        .expect("failed to run pgworker binary");

    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn cleanup_rejects_an_unknown_task() {
    let Some(url) = test_database_url() else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let output = Command::new(env!("CARGO_BIN_EXE_pgworker"))
        .args(["--connection", &url, "--cleanup", "NOT_A_REAL_TASK"])
        .output()
        .expect("failed to run pgworker binary");

    assert!(!output.status.success(), "unknown cleanup task should fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("invalid cleanup task"),
        "stderr was: {stderr}"
    );
}

#[test]
fn missing_connection_string_fails_clearly() {
    let output = Command::new(env!("CARGO_BIN_EXE_pgworker"))
        .args(["--schema-only"])
        .env_remove("DATABASE_URL")
        .env_remove("PGDATABASE")
        .env_remove("PGHOST")
        .env_remove("PGPORT")
        .env_remove("PGUSER")
        .env_remove("PGPASSWORD")
        .output()
        .expect("failed to run pgworker binary");

    assert!(
        !output.status.success(),
        "should fail with no connection source configured"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("no database connection configured"),
        "stderr was: {stderr}"
    );
}
