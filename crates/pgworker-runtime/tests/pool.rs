//! End-to-end integration tests for [`pgworker_runtime::WorkerPool`] (M2), against a real
//! Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is
//! unset.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pgworker_runtime::{
    ForbiddenFlags, LocalQueueOptions, RuntimeOptions, TaskList, WorkerEvent, WorkerPool,
};
use pgworker_types::JobSpec;
use serde_json::json;
use tokio_postgres::NoTls;

/// Sets up a dedicated schema (migrated fresh) for a test, returning a plain client (for
/// assertions/setup) plus a `tokio_postgres::Config` the pool can use to open its own
/// connections.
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
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });

    let schema = format!("pgworker_test_pool_{suffix}");
    client
        .batch_execute(&format!("drop schema if exists \"{schema}\" cascade;"))
        .await
        .expect("failed to drop pre-existing test schema");
    pgworker_migrate::run_migrations(&mut client, &schema)
        .await
        .expect("failed to run migrations");

    Some((client, config, schema))
}

fn options_for(schema: &str) -> RuntimeOptions {
    RuntimeOptions {
        schema: schema.to_string(),
        concurrency: 1,
        poll_interval: Duration::from_millis(50),
        forbidden_flags: ForbiddenFlags::default(),
        local_queue: None,
        graceful_shutdown_timeout: Duration::from_secs(5),
        // Keep the sweep out of the way; it is not under test here.
        stale_lock_min_interval: Duration::from_secs(3600),
        stale_lock_max_interval: Duration::from_secs(3601),
        max_pool_size: 5,
    }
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
async fn successful_job_is_executed_and_removed() {
    let Some((client, config, schema)) = test_schema("success").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("greet", move |_job| {
        let ran = ran_clone.clone();
        async move {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    let pool = WorkerPool::spawn(config, tasks, options_for(&schema))
        .await
        .expect("pool should spawn");

    pgworker_db::add_job(
        &client,
        &schema,
        &JobSpec {
            payload: json!({"name": "world"}),
            ..JobSpec::new("greet")
        },
    )
    .await
    .expect("add_job should succeed");

    let done = wait_until(|| ran.load(Ordering::SeqCst) == 1, Duration::from_secs(5)).await;
    assert!(done, "task should have run exactly once");

    // The handler resolving only means the task body ran; `complete_jobs` (which removes the
    // row) is awaited afterwards, so poll for it rather than racing a single query against it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let count: i64 = loop {
        let current: i64 = client
            .query_one(&format!("select count(*) from \"{schema}\".jobs"), &[])
            .await
            .expect("count query should succeed")
            .get(0);
        if current == 0 || tokio::time::Instant::now() >= deadline {
            break current;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(count, 0, "completed job should be removed from the queue");

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn failing_job_is_requeued_with_backoff_and_last_error() {
    let Some((client, config, schema)) = test_schema("failure").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let attempts_seen = Arc::new(AtomicUsize::new(0));
    let attempts_clone = attempts_seen.clone();
    let tasks = TaskList::new().task("always_fails", move |_job| {
        let attempts_seen = attempts_clone.clone();
        async move {
            attempts_seen.fetch_add(1, Ordering::SeqCst);
            Err("boom".to_string())
        }
    });

    let pool = WorkerPool::spawn(config, tasks, options_for(&schema))
        .await
        .expect("pool should spawn");

    pgworker_db::add_job(&client, &schema, &JobSpec::new("always_fails"))
        .await
        .expect("add_job should succeed");

    let done = wait_until(
        || attempts_seen.load(Ordering::SeqCst) == 1,
        Duration::from_secs(5),
    )
    .await;
    assert!(done, "task should have been attempted once");

    pool.graceful_shutdown().await;

    let row = client
        .query_one(
            &format!("select attempts, last_error, run_at > now() as scheduled_in_future from \"{schema}\".jobs"),
            &[],
        )
        .await
        .expect("job should still be in the queue after failing");
    let attempts: i16 = row.get(0);
    let last_error: Option<String> = row.get(1);
    let scheduled_in_future: bool = row.get(2);
    assert_eq!(attempts, 1);
    assert_eq!(last_error.as_deref(), Some("boom"));
    assert!(
        scheduled_in_future,
        "failed job should back off to a future run_at"
    );
}

#[tokio::test]
async fn forceful_shutdown_returns_in_flight_job_uncounted() {
    let Some((client, config, schema)) = test_schema("forceful").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let started = Arc::new(tokio::sync::Notify::new());
    let started_clone = started.clone();
    let tasks = TaskList::new().task("never_finishes", move |_job| {
        let started = started_clone.clone();
        async move {
            started.notify_one();
            // Block forever; forceful shutdown must interrupt this via `tokio::select!` rather
            // than waiting for it to resolve.
            std::future::pending::<()>().await;
            Ok(())
        }
    });

    let pool = WorkerPool::spawn(config, tasks, options_for(&schema))
        .await
        .expect("pool should spawn");

    pgworker_db::add_job(&client, &schema, &JobSpec::new("never_finishes"))
        .await
        .expect("add_job should succeed");

    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("task should have started");

    pool.forceful_shutdown().await;

    let row = client
        .query_one(
            &format!("select attempts, locked_by from \"{schema}\".jobs"),
            &[],
        )
        .await
        .expect("job should still be in the queue after forceful shutdown");
    let attempts: i16 = row.get(0);
    let locked_by: Option<String> = row.get(1);
    assert_eq!(
        attempts, 0,
        "return_jobs should decrement the attempt back to 0"
    );
    assert!(locked_by.is_none(), "return_jobs should unlock the job");
}

#[tokio::test]
async fn local_queue_serves_multiple_jobs_from_shared_refills() {
    let Some((client, config, schema)) = test_schema("local_queue_refill").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("greet", move |_job| {
        let ran = ran_clone.clone();
        async move {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    let mut options = options_for(&schema);
    options.concurrency = 3;
    options.local_queue = Some(LocalQueueOptions {
        size: 10,
        ttl: Duration::from_secs(60),
        refetch_delay: Duration::from_millis(20),
    });

    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");

    let refilled_total = Arc::new(AtomicUsize::new(0));
    let refilled_total_clone = refilled_total.clone();
    let mut events_rx = pool.events();
    tokio::spawn(async move {
        while let Ok(event) = events_rx.recv().await {
            if let WorkerEvent::LocalQueueRefilled { count } = event {
                refilled_total_clone.fetch_add(count, Ordering::SeqCst);
            }
        }
    });

    for _ in 0..5 {
        pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
            .await
            .expect("add_job should succeed");
    }

    let done = wait_until(|| ran.load(Ordering::SeqCst) == 5, Duration::from_secs(5)).await;
    assert!(done, "all 5 jobs should have run via the local queue");

    pool.graceful_shutdown().await;

    assert_eq!(
        refilled_total.load(Ordering::SeqCst),
        5,
        "every job should have been claimed through a local-queue refill, with none duplicated \
         or lost"
    );
}

#[tokio::test]
async fn local_queue_releases_jobs_that_exceed_ttl_before_they_run() {
    let Some((client, config, schema)) = test_schema("local_queue_ttl").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    // Insert both jobs *before* the pool starts, so the single slot's first refill claims both
    // at once: the first one runs immediately, and the second sits in the in-memory queue long
    // enough (given the short `ttl` below) to be expired and released back to the database.
    pgworker_db::add_job(&client, &schema, &JobSpec::new("slow"))
        .await
        .expect("add_job should succeed");
    pgworker_db::add_job(&client, &schema, &JobSpec::new("slow"))
        .await
        .expect("add_job should succeed");

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("slow", move |_job| {
        let ran = ran_clone.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    let mut options = options_for(&schema);
    options.concurrency = 1;
    options.local_queue = Some(LocalQueueOptions {
        size: 10,
        ttl: Duration::from_millis(50),
        refetch_delay: Duration::from_millis(10),
    });

    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");

    let expired_seen = Arc::new(AtomicUsize::new(0));
    let expired_seen_clone = expired_seen.clone();
    let mut events_rx = pool.events();
    tokio::spawn(async move {
        while let Ok(event) = events_rx.recv().await {
            if let WorkerEvent::LocalQueueJobExpired { .. } = event {
                expired_seen_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let done = wait_until(|| ran.load(Ordering::SeqCst) == 2, Duration::from_secs(5)).await;
    assert!(
        done,
        "both jobs should eventually run despite the ttl expiry"
    );

    pool.graceful_shutdown().await;

    assert!(
        expired_seen.load(Ordering::SeqCst) >= 1,
        "the second job should have exceeded its ttl while the slot was busy with the first"
    );
}

#[tokio::test]
async fn dynamic_forbidden_flags_are_reevaluated_before_each_poll() {
    let Some((client, config, schema)) = test_schema("dynamic_forbidden_flags").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("greet", move |_job| {
        let ran = ran_clone.clone();
        async move {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });

    let forbid = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let forbid_clone = Arc::clone(&forbid);
    let mut options = options_for(&schema);
    options.poll_interval = Duration::from_millis(20);
    options.forbidden_flags = ForbiddenFlags::Dynamic(Arc::new(move || {
        let forbid = Arc::clone(&forbid_clone);
        Box::pin(async move {
            if forbid.load(Ordering::SeqCst) {
                vec!["blocked".to_string()]
            } else {
                Vec::new()
            }
        })
    }));

    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");

    pgworker_db::add_job(
        &client,
        &schema,
        &JobSpec {
            flags: Some(vec!["blocked".to_string()]),
            ..JobSpec::new("greet")
        },
    )
    .await
    .expect("add_job should succeed");

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        ran.load(Ordering::SeqCst),
        0,
        "a job carrying a currently-forbidden flag must not be claimed"
    );

    forbid.store(false, Ordering::SeqCst);

    let done = wait_until(|| ran.load(Ordering::SeqCst) == 1, Duration::from_secs(5)).await;
    assert!(
        done,
        "the job should run once the dynamic forbidden-flags closure stops forbidding its flag"
    );

    pool.graceful_shutdown().await;
}
