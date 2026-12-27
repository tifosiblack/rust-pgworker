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

/// Writes `contents` to a file named after the calling test, and returns its path.
fn temp_file(name: &str, contents: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    std::fs::write(&path, contents).expect("failed to write the test file");
    path.to_str().expect("the path should be UTF-8").to_string()
}

/// Runs the binary, expects it to fail, and returns its stderr.
fn stderr_of_failure(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_pgworker"))
        .args(args)
        .output()
        .expect("failed to run pgworker binary");
    assert!(!output.status.success(), "{args:?} should fail");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn settings_are_read_from_the_config_file() {
    let Some(url) = test_database_url() else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let schema = "pgworker_test_cli_config_file";
    let config = temp_file(
        "settings.toml",
        &format!(
            "connection = {url:?}\nschema = {schema:?}\njobs = 2\nmax_pool_size = 3\npoll_interval = 100\n"
        ),
    );
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pgworker"))
            .args(["--config", &config])
            .args(args)
            // Would fail if it won over the config file.
            .env("DATABASE_URL", "postgres://nobody@127.0.0.1:1/db")
            .output()
            .expect("failed to run pgworker binary")
    };
    let installed = run(&["--schema-only"]);
    assert!(
        installed.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&installed.stderr)
    );
    // Only succeeds if the first run installed the schema named in the config file.
    let cleaned = run(&["--cleanup", "GC_JOB_QUEUES"]);
    assert!(
        cleaned.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&cleaned.stderr)
    );
}

#[test]
fn unreadable_or_invalid_files_are_reported() {
    let url = "postgres://nobody@127.0.0.1:1/db";
    let missing = "/nonexistent/pgworker";

    let stderr = stderr_of_failure(&["--config", missing]);
    assert!(stderr.contains("failed to read config file"), "{stderr}");

    let invalid = temp_file("invalid.toml", "nope = 1\n");
    let stderr = stderr_of_failure(&["--config", &invalid]);
    assert!(stderr.contains("invalid config file"), "{stderr}");

    let stderr = stderr_of_failure(&["-c", url, "--crontab", missing]);
    assert!(stderr.contains("failed to read crontab file"), "{stderr}");
}

#[test]
fn running_without_any_task_fails_clearly() {
    let Some(url) = test_database_url() else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let crontab = temp_file("crontab", "* * * * * noop\n");
    let args = [
        "-c",
        &url,
        "-s",
        "pgworker_test_cli_no_tasks",
        "--crontab",
        &crontab,
    ];
    for extra in [&[][..], &["--once"][..]] {
        let stderr = stderr_of_failure(&[&args[..], extra].concat());
        assert!(stderr.contains("no runnable tasks"), "{stderr}");
    }
}
