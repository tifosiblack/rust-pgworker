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
fn cleanup_fails_clearly_as_not_yet_implemented() {
    let Some(url) = test_database_url() else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let output = Command::new(env!("CARGO_BIN_EXE_pgworker"))
        .args(["--connection", &url, "--cleanup", "GC_TASK_IDENTIFIERS"])
        .output()
        .expect("failed to run pgworker binary");

    assert!(
        !output.status.success(),
        "--cleanup should fail until M6 lands"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("not yet implemented"),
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
