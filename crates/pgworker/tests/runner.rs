//! End-to-end integration tests for [`pgworker::run`]/[`pgworker::Runner`] (M4), against a real
//! Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is
//! unset.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pgworker::{
    CleanupTask, ForbiddenFlags, JobSpec, LocalQueueOptions, RescheduleOptions, TaskList,
    WorkerError, WorkerEvent, WorkerOptions,
};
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

/// Tasks that do nothing, for tests about everything around the handler.
fn noop_tasks() -> TaskList {
    TaskList::new().task("noop", |_job| async { Ok(()) })
}

#[test]
fn options_builder_sets_every_field() {
    let options = WorkerOptions::new("postgres://localhost/db", noop_tasks())
        .schema("custom")
        .concurrency(7)
        .poll_interval(Duration::from_millis(123))
        .forbidden_flags(vec!["paused".to_string()])
        .local_queue(LocalQueueOptions::default())
        .max_pool_size(3)
        .crontab("* * * * * noop");
    assert_eq!(options.connection_string, "postgres://localhost/db");
    assert_eq!(options.schema, "custom");
    assert_eq!(options.concurrency, 7);
    assert_eq!(options.poll_interval, Duration::from_millis(123));
    assert!(matches!(&options.forbidden_flags, ForbiddenFlags::Static(f) if f == &["paused"]));
    assert!(options.local_queue.is_some());
    assert_eq!(options.max_pool_size, 3);
    assert_eq!(options.crontab.as_deref(), Some("* * * * * noop"));

    let options = options.forbidden_flags_fn(Arc::new(|| Box::pin(async { Vec::new() })));
    assert!(matches!(
        options.forbidden_flags,
        ForbiddenFlags::Dynamic(_)
    ));
}

#[tokio::test]
async fn invalid_or_unreachable_databases_are_reported() {
    let invalid = WorkerOptions::new("postgres://localhost:notaport/db", noop_tasks());
    assert!(matches!(
        pgworker::run(invalid.clone()).await.err(),
        Some(WorkerError::Config(_))
    ));
    assert!(matches!(
        pgworker::run_once(invalid).await,
        Err(WorkerError::Config(_))
    ));

    let unreachable = "postgres://nobody@127.0.0.1:1/db";
    let options = WorkerOptions::new(unreachable, noop_tasks());
    assert!(matches!(
        pgworker::run_migrations(&options).await,
        Err(WorkerError::Database(_))
    ));
    // `WorkerUtils` connects lazily, so the failure surfaces on the first query.
    let utils = pgworker::WorkerUtils::connect(unreachable, "pgworker")
        .await
        .expect("connect should not open a connection yet");
    assert!(matches!(
        utils.add_job(&JobSpec::new("noop")).await,
        Err(WorkerError::Database(_))
    ));
}

#[tokio::test]
async fn run_once_records_failures_and_skips_forbidden_flags() {
    let Some((client, url, schema)) = test_schema("run_once_failures").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let tasks = noop_tasks().task("fails", |_job| async { Err("boom".to_string()) });
    let options = WorkerOptions::new(&url, tasks)
        .schema(&schema)
        .forbidden_flags(vec!["paused".to_string()]);
    pgworker::run_migrations(&options)
        .await
        .expect("migrations should succeed");
    for spec in [
        JobSpec::new("fails"),
        JobSpec {
            flags: Some(vec!["paused".to_string()]),
            ..JobSpec::new("noop")
        },
    ] {
        pgworker::quick_add_job(&url, &schema, &spec)
            .await
            .expect("quick_add_job should succeed");
    }

    pgworker::run_once(options)
        .await
        .expect("a failing job is not a run_once error");

    let rows = client
        .query(
            &format!(
                "select task_identifier, attempts, last_error, locked_by
                 from \"{schema}\".jobs order by task_identifier"
            ),
            &[],
        )
        .await
        .expect("query should succeed");
    let summary: Vec<(String, i16, Option<String>, Option<String>)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    assert_eq!(
        summary,
        [
            ("fails".to_string(), 1, Some("boom".to_string()), None),
            ("noop".to_string(), 0, None, None),
        ]
    );
}

#[tokio::test]
async fn run_once_records_a_panic_as_a_failure_and_carries_on() {
    let Some((client, url, schema)) = test_schema("run_once_panic").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let tasks = noop_tasks().task("panics", |_job| async { panic!("handler panicked") });
    let options = WorkerOptions::new(&url, tasks).schema(&schema);
    pgworker::run_migrations(&options)
        .await
        .expect("migrations should succeed");
    for task in ["panics", "noop"] {
        pgworker::quick_add_job(&url, &schema, &JobSpec::new(task))
            .await
            .expect("quick_add_job should succeed");
    }

    pgworker::run_once(options)
        .await
        .expect("a panicking job is not a run_once error");

    let row = client
        .query_one(
            &format!("select task_identifier, last_error, locked_by from \"{schema}\".jobs"),
            &[],
        )
        .await
        .expect("only the panicking job should be left");
    assert_eq!(row.get::<_, String>(0), "panics");
    assert_eq!(
        row.get::<_, Option<String>>(1).as_deref(),
        Some("task handler panicked: handler panicked")
    );
    assert_eq!(row.get::<_, Option<String>>(2), None);
}

#[tokio::test]
async fn crontab_is_registered_by_run_and_run_once() {
    let Some((client, url, schema)) = test_schema("crontab").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let options = WorkerOptions::new(url, noop_tasks()).schema(&schema);
    let known = async || -> Vec<String> {
        client
            .query(
                &format!(
                    "select identifier from \"{schema}\"._private_known_crontabs order by identifier"
                ),
                &[],
            )
            .await
            .expect("query should succeed")
            .iter()
            .map(|row| row.get(0))
            .collect()
    };

    pgworker::run_once(options.clone().crontab("0 0 1 1 * noop ?id=once"))
        .await
        .expect("run_once should succeed");
    assert_eq!(known().await, ["once"]);

    let runner = pgworker::run(options.crontab("0 0 1 1 * noop ?id=running"))
        .await
        .expect("run should succeed");
    let mut events = runner.events();
    for _ in 0..250 {
        if known().await.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(known().await, ["once", "running"]);

    tokio::time::timeout(Duration::from_secs(5), runner.stop())
        .await
        .expect("stop should end the cron loop promptly");
    let mut completed = false;
    while let Ok(event) = events.try_recv() {
        completed |= matches!(event, WorkerEvent::GracefulShutdownComplete);
    }
    assert!(completed, "stop should shut the pool down");
}

#[tokio::test]
async fn an_invalid_crontab_is_rejected() {
    let Some((_client, url, schema)) = test_schema("bad_crontab").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let options = WorkerOptions::new(url, noop_tasks())
        .schema(&schema)
        .crontab("not a crontab");
    assert!(matches!(
        pgworker::run_once(options).await,
        Err(WorkerError::InvalidCrontab(_))
    ));
}

#[tokio::test]
async fn run_leaves_nothing_running_after_an_invalid_crontab() {
    let Some((client, url, schema)) = test_schema("bad_crontab_leak").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("noop", move |_job| {
        ran_clone.fetch_add(1, Ordering::SeqCst);
        async { Ok(()) }
    });
    let options = WorkerOptions::new(&url, tasks)
        .schema(&schema)
        .poll_interval(Duration::from_millis(50))
        .crontab("not a crontab");
    pgworker::run_migrations(&options)
        .await
        .expect("migrations should succeed");
    assert!(matches!(
        pgworker::run(options).await.err(),
        Some(WorkerError::InvalidCrontab(_))
    ));

    pgworker::quick_add_job(&url, &schema, &JobSpec::new("noop"))
        .await
        .expect("quick_add_job should succeed");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        ran.load(Ordering::SeqCst),
        0,
        "run() returned an error, so no worker should be processing jobs"
    );
    drop(client);
}

#[tokio::test]
async fn worker_utils_admin_functions_round_trip() {
    let Some((client, url, schema)) = test_schema("worker_utils_admin").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    pgworker::run_migrations(&WorkerOptions::new(&url, TaskList::new()).schema(&schema))
        .await
        .expect("migrations should succeed");
    let utils = pgworker::WorkerUtils::connect(&url, &schema)
        .await
        .expect("WorkerUtils::connect should succeed");
    let mut ids = Vec::new();
    for task in ["complete", "fail", "reschedule", "unlock"] {
        let job = utils
            .add_job(&JobSpec::new(task))
            .await
            .expect("add_job should succeed");
        ids.push(job.id);
    }

    let completed = utils.complete_jobs(&ids[..1]).await.unwrap();
    assert_eq!(completed[0].task_identifier, "complete");

    let failed = utils
        .permanently_fail_jobs(&ids[1..2], Some("given up"))
        .await
        .unwrap();
    assert_eq!(failed[0].last_error.as_deref(), Some("given up"));
    assert_eq!(failed[0].attempts, failed[0].max_attempts);

    let rescheduled = utils
        .reschedule_jobs(
            &ids[2..3],
            &RescheduleOptions {
                priority: Some(9),
                ..RescheduleOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(rescheduled[0].priority, 9);

    client
        .execute(
            &format!(
                "update \"{schema}\"._private_jobs set locked_by = 'dead', locked_at = now()
                 where id = $1"
            ),
            &[&ids[3]],
        )
        .await
        .expect("locking the job should succeed");
    assert!(
        utils.complete_jobs(&ids[3..]).await.unwrap().is_empty(),
        "a locked job must not be completed"
    );
    utils
        .force_unlock_workers(&["dead".to_string()])
        .await
        .unwrap();

    utils
        .cleanup(&[CleanupTask::DeletePermafailedJobs], &[])
        .await
        .unwrap();
    let left: Vec<i64> = client
        .query(
            &format!("select id from \"{schema}\".jobs where locked_by is null order by id"),
            &[],
        )
        .await
        .expect("query should succeed")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(left, ids[2..]);
}
