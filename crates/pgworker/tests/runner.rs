//! End-to-end integration tests for [`pgworker::run`]/[`pgworker::Runner`] (M4), against a real
//! Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is
//! unset.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pgworker::{JobSpec, TaskList, WorkerOptions};
use serde_json::json;
use tokio_postgres::NoTls;

/// Drops and re-migrates a dedicated schema for a test, returning a plain client (for
/// assertions) plus the connection string under test.
async fn test_schema(suffix: &str) -> Option<(tokio_postgres::Client, String, String)> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let config: tokio_postgres::Config = url
        .parse()
        .expect("DATABASE_URL must be a valid postgres url");

    let (client, connection) = config
        .connect(NoTls)
        .await
        .expect("failed to connect to DATABASE_URL");
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });

    let schema = format!("pgworker_test_runner_{suffix}");
    client
        .batch_execute(&format!("drop schema if exists \"{schema}\" cascade;"))
        .await
        .expect("failed to drop pre-existing test schema");

    Some((client, url, schema))
}

async fn wait_until<F: Fn() -> bool>(condition: F, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if condition() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn run_migrates_runs_added_job_then_stops_cleanly() {
    let Some((client, url, schema)) = test_schema("run").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("greet", move |job| {
        let ran = ran_clone.clone();
        async move {
            assert_eq!(job.payload, json!({"name": "world"}));
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    let options = WorkerOptions::new(url, tasks)
        .schema(&schema)
        .poll_interval(Duration::from_millis(50));
    let runner = pgworker::run(options)
        .await
        .expect("run should start the pool");

    runner
        .add_job(&JobSpec {
            payload: json!({"name": "world"}),
            ..JobSpec::new("greet")
        })
        .await
        .expect("add_job should succeed");

    let done = wait_until(|| ran.load(Ordering::SeqCst) == 1, Duration::from_secs(5)).await;
    assert!(done, "task should have run exactly once");

    runner.stop().await;

    let remaining = client
        .query_one(&format!("select count(*) from \"{schema}\".jobs"), &[])
        .await
        .expect("count query should succeed");
    let count: i64 = remaining.get(0);
    assert_eq!(count, 0, "completed job should be removed from the queue");
}

#[tokio::test]
async fn run_once_drains_every_available_job_then_returns() {
    let Some((client, url, schema)) = test_schema("run_once").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("count", move |_job| {
        let ran = ran_clone.clone();
        async move {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    let options = WorkerOptions::new(url.clone(), TaskList::new()).schema(&schema);
    pgworker::run_migrations(&options)
        .await
        .expect("migrations should succeed");

    for _ in 0..5 {
        pgworker::quick_add_job(&url, &schema, &JobSpec::new("count"))
            .await
            .expect("quick_add_job should succeed");
    }

    let options = WorkerOptions::new(url, tasks)
        .schema(&schema)
        .concurrency(3);
    pgworker::run_once(options)
        .await
        .expect("run_once should drain the queue");

    assert_eq!(
        ran.load(Ordering::SeqCst),
        5,
        "every job should have run exactly once"
    );

    let remaining = client
        .query_one(&format!("select count(*) from \"{schema}\".jobs"), &[])
        .await
        .expect("count query should succeed");
    let count: i64 = remaining.get(0);
    assert_eq!(count, 0, "all jobs should be drained");
}

#[tokio::test]
async fn run_once_rejects_an_empty_task_list() {
    let Some((_client, url, schema)) = test_schema("run_once_empty").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let options = WorkerOptions::new(url, TaskList::new()).schema(&schema);
    let result = pgworker::run_once(options).await;
    assert!(
        result.is_err(),
        "run_once with no tasks should error clearly"
    );
}

#[tokio::test]
async fn worker_utils_add_and_remove_job_round_trip() {
    let Some((_client, url, schema)) = test_schema("worker_utils").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let options = WorkerOptions::new(&url, TaskList::new()).schema(&schema);
    pgworker::run_migrations(&options)
        .await
        .expect("migrations should succeed");

    let utils = pgworker::WorkerUtils::connect(&url, &schema)
        .await
        .expect("WorkerUtils::connect should succeed");

    let job = utils
        .add_job(&JobSpec {
            job_key: Some("my-key".to_string()),
            ..JobSpec::new("some_task")
        })
        .await
        .expect("add_job should succeed");

    let removed = utils
        .remove_job("my-key")
        .await
        .expect("remove_job should succeed")
        .expect("job should have been found and removed");
    assert_eq!(removed.id, job.id);

    let again = utils
        .remove_job("my-key")
        .await
        .expect("remove_job should succeed");
    assert!(again.is_none(), "job should already be gone");
}

#[tokio::test]
async fn worker_utils_add_jobs_bulk_inserts_every_spec() {
    let Some((client, url, schema)) = test_schema("worker_utils_bulk").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let options = WorkerOptions::new(&url, TaskList::new()).schema(&schema);
    pgworker::run_migrations(&options)
        .await
        .expect("migrations should succeed");

    let utils = pgworker::WorkerUtils::connect(&url, &schema)
        .await
        .expect("WorkerUtils::connect should succeed");

    let specs = vec![JobSpec::new("a"), JobSpec::new("b"), JobSpec::new("c")];
    let jobs = utils
        .add_jobs(&specs, false)
        .await
        .expect("add_jobs should succeed");
    assert_eq!(jobs.len(), 3);

    let count: i64 = client
        .query_one(&format!("select count(*) from \"{schema}\".jobs"), &[])
        .await
        .expect("count query should succeed")
        .get(0);
    assert_eq!(count, 3);
}
