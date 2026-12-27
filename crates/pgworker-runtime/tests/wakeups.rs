//! Integration tests for how often [`pgworker_runtime::WorkerPool`] polls, and how quickly it stops,
//! against a real Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if
//! `DATABASE_URL` is unset.

use std::sync::Arc;
use std::time::{Duration, Instant};

use pgworker_runtime::{LocalQueueOptions, RuntimeOptions, TaskList, WorkerEvent, WorkerPool};
use pgworker_types::JobSpec;
use tokio::sync::Notify;
use tokio_postgres::NoTls;

async fn test_schema(
    suffix: &str,
) -> Option<(tokio_postgres::Client, tokio_postgres::Config, String)> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let config: tokio_postgres::Config = url
        .parse()
        .expect("DATABASE_URL must be a valid postgres url");
    let (mut client, connection) = config
        .connect(NoTls)
        .await
        .expect("failed to connect to DATABASE_URL");
    tokio::spawn(connection);

    let schema = format!("pgworker_test_wakeups_{suffix}");
    client
        .batch_execute(&format!("drop schema if exists \"{schema}\" cascade;"))
        .await
        .expect("failed to drop pre-existing test schema");
    pgworker_migrate::run_migrations(&mut client, &schema)
        .await
        .expect("failed to run migrations");
    Some((client, config, schema))
}

#[tokio::test]
async fn notifications_received_while_busy_do_not_each_cost_a_poll() {
    let Some((client, config, schema)) = test_schema("burst").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let tasks = {
        let (started, release) = (started.clone(), release.clone());
        TaskList::new().task("block", move |_job| {
            let (started, release) = (started.clone(), release.clone());
            async move {
                started.notify_one();
                release.notified().await;
                Ok(())
            }
        })
    };
    let options = RuntimeOptions {
        schema: schema.clone(),
        // Long enough that only notifications can trigger a poll during the test.
        poll_interval: Duration::from_secs(60),
        ..RuntimeOptions::default()
    };
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");

    pgworker_db::add_job(&client, &schema, &JobSpec::new("block"))
        .await
        .expect("add_job should succeed");
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("task should have started");

    // Jobs for a task this pool doesn't handle: each one notifies, none is claimable here.
    for _ in 0..30 {
        pgworker_db::add_job(&client, &schema, &JobSpec::new("someone_elses"))
            .await
            .expect("add_job should succeed");
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut events = pool.events();
    release.notify_one();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut empty_polls = 0;
    while let Ok(event) = events.try_recv() {
        if matches!(event, WorkerEvent::PollEmpty { .. }) {
            empty_polls += 1;
        }
    }
    assert_eq!(empty_polls, 1, "one poll covers the whole burst");

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn idle_local_queue_slots_share_refills_and_stop_promptly() {
    let Some((_client, config, schema)) = test_schema("local_queue_idle").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let options = RuntimeOptions {
        schema,
        concurrency: 8,
        poll_interval: Duration::from_millis(50),
        local_queue: Some(LocalQueueOptions {
            refetch_delay: Duration::from_secs(1),
            ..LocalQueueOptions::default()
        }),
        ..RuntimeOptions::default()
    };
    let tasks = TaskList::new().task("noop", |_job| async { Ok(()) });
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");

    // Let every slot reach the refill wait, then stop: none should sit out `refetch_delay`.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let start = Instant::now();
    pool.graceful_shutdown().await;
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "shutdown took {:?}",
        start.elapsed()
    );
}
