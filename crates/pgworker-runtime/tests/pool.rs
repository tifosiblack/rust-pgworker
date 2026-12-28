//! End-to-end integration tests for [`pgworker_runtime::WorkerPool`] (M2), against a real
//! Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is
//! unset.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pgworker_runtime::{
    ForbiddenFlags, LocalQueueOptions, RuntimeOptions, TaskList, WorkerEvent, WorkerPool,
};
use pgworker_types::{JobSpec, WorkerError};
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
        complete_job_batch_delay: None,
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

/// Waits (up to 5 seconds) for an event matching `matches`, skipping every other one.
async fn wait_for_event(
    events: &mut tokio::sync::broadcast::Receiver<WorkerEvent>,
    matches: impl Fn(&WorkerEvent) -> bool,
) -> WorkerEvent {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await {
                Ok(event) if matches(&event) => return event,
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(e) => panic!("event stream closed before the expected event: {e}"),
            }
        }
    })
    .await
    .expect("the expected event should have been emitted")
}

fn is_error_from(event: &WorkerEvent, expected: &str) -> bool {
    matches!(event, WorkerEvent::Error { context, .. } if *context == expected)
}

#[test]
fn default_options_match_the_documented_defaults() {
    let options = RuntimeOptions::default();
    assert_eq!(options.schema, "pgworker");
    assert_eq!(options.concurrency, 1);
    assert_eq!(options.poll_interval, Duration::from_secs(2));
    assert_eq!(options.graceful_shutdown_timeout, Duration::from_secs(5));
    assert_eq!(options.stale_lock_min_interval, Duration::from_secs(480));
    assert_eq!(options.stale_lock_max_interval, Duration::from_secs(600));
    assert_eq!(options.max_pool_size, 10);
    assert!(options.local_queue.is_none());
    assert!(options.complete_job_batch_delay.is_none());

    let local_queue = LocalQueueOptions::default();
    assert_eq!(local_queue.size, 10);
    assert_eq!(local_queue.ttl, Duration::from_secs(300));
    assert_eq!(local_queue.refetch_delay, Duration::from_secs(1));
}

#[tokio::test]
async fn spawn_rejects_an_empty_task_list() {
    let result = WorkerPool::spawn(
        tokio_postgres::Config::new(),
        TaskList::new(),
        RuntimeOptions::default(),
    )
    .await;
    assert!(matches!(result.err(), Some(WorkerError::Config(_))));
}

#[tokio::test]
async fn spawn_reports_an_unreachable_database() {
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1").port(1).user("nobody");
    let tasks = TaskList::new().task("noop", |_job| async { Ok(()) });

    let result = WorkerPool::spawn(config, tasks, RuntimeOptions::default()).await;
    assert!(matches!(result.err(), Some(WorkerError::Database(_))));
}

#[tokio::test]
async fn failing_the_last_attempt_emits_job_permanently_failed() {
    let Some((client, config, schema)) = test_schema("permafail").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let tasks = TaskList::new().task("always_fails", |_job| async { Err("boom".to_string()) });
    let pool = WorkerPool::spawn(config, tasks, options_for(&schema))
        .await
        .expect("pool should spawn");
    let mut events = pool.events();

    let job = pgworker_db::add_job(
        &client,
        &schema,
        &JobSpec {
            max_attempts: Some(1),
            ..JobSpec::new("always_fails")
        },
    )
    .await
    .expect("add_job should succeed");

    let event = wait_for_event(&mut events, |e| {
        matches!(
            e,
            WorkerEvent::JobFailed { .. } | WorkerEvent::JobPermanentlyFailed { .. }
        )
    })
    .await;
    assert!(
        matches!(&event, WorkerEvent::JobPermanentlyFailed { job_id, error }
            if *job_id == job.id && error == "boom"),
        "unexpected event: {event:?}"
    );

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn graceful_shutdown_escalates_after_its_timeout() {
    let Some((client, config, schema)) = test_schema("graceful_timeout").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let tasks = TaskList::new().task("never_finishes", |_job| std::future::pending());
    let mut options = options_for(&schema);
    options.graceful_shutdown_timeout = Duration::from_millis(100);
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();

    pgworker_db::add_job(&client, &schema, &JobSpec::new("never_finishes"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobClaimed { .. })).await;

    tokio::time::timeout(Duration::from_secs(5), pool.graceful_shutdown())
        .await
        .expect("shutdown must not wait forever for a stuck job");

    let mut lifecycle = Vec::new();
    while let Ok(event) = events.try_recv() {
        match event {
            WorkerEvent::GracefulShutdownStarted => lifecycle.push("graceful"),
            WorkerEvent::ForcefulShutdownStarted => lifecycle.push("forceful"),
            WorkerEvent::JobReturned { .. } => lifecycle.push("returned"),
            WorkerEvent::GracefulShutdownComplete => lifecycle.push("complete"),
            _ => {}
        }
    }
    assert_eq!(lifecycle, ["graceful", "forceful", "returned", "complete"]);

    let row = client
        .query_one(
            &format!("select attempts, locked_by from \"{schema}\".jobs"),
            &[],
        )
        .await
        .expect("the stuck job should be back in the queue");
    assert_eq!(row.get::<_, i16>(0), 0, "the attempt must not be counted");
    assert!(row.get::<_, Option<String>>(1).is_none());
}

#[tokio::test]
async fn stale_lock_sweep_recovers_a_dead_workers_job() {
    let Some((client, config, schema)) = test_schema("stale_sweep").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");
    client
        .execute(
            &format!(
                "update \"{schema}\"._private_jobs
                 set locked_by = 'dead-worker', locked_at = now() - interval '5 hours'"
            ),
            &[],
        )
        .await
        .expect("locking the job should succeed");

    let tasks = TaskList::new().task("greet", |_job| async { Ok(()) });
    let mut options = options_for(&schema);
    options.stale_lock_min_interval = Duration::from_millis(200);
    options.stale_lock_max_interval = Duration::from_millis(250);
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();

    wait_for_event(&mut events, |e| {
        matches!(e, WorkerEvent::StaleLockSweepComplete)
    })
    .await;
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn listen_wakes_idle_slots_and_survives_a_dropped_connection() {
    let Some((client, config, schema)) = test_schema("listen").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    // `application_name` identifies this pool's own LISTEN connection among those of the tests
    // running in parallel.
    let mut config = config;
    config.application_name(&schema);
    let listener_pid = async |not: Option<i32>| -> i32 {
        for _ in 0..250 {
            let row = client
                .query_opt(
                    "select pid from pg_stat_activity
                     where application_name = $1 and query like 'listen %' and state = 'idle'
                     and pid is distinct from $2",
                    &[&schema, &not],
                )
                .await
                .expect("query should succeed");
            if let Some(row) = row {
                return row.get(0);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no LISTEN connection found");
    };

    let tasks = TaskList::new().task("greet", |_job| async { Ok(()) });
    let mut options = options_for(&schema);
    // Far longer than the test: only a notification can explain a job running.
    options.poll_interval = Duration::from_secs(600);
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();

    let first_pid = listener_pid(None).await;
    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;

    client
        .execute("select pg_terminate_backend($1)", &[&first_pid])
        .await
        .expect("terminating the LISTEN connection should succeed");
    listener_pid(Some(first_pid)).await;

    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn polling_and_sweep_errors_are_reported_and_recovered_from() {
    let Some((client, config, schema)) = test_schema("poll_errors").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let tasks = TaskList::new().task("greet", |_job| async { Ok(()) });
    let mut options = options_for(&schema);
    options.stale_lock_min_interval = Duration::from_millis(50);
    options.stale_lock_max_interval = Duration::from_millis(60);
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");

    let rename = async |from: &str, to: &str| {
        client
            .batch_execute(&format!(
                "alter table \"{schema}\".\"{from}\" rename to \"{to}\""
            ))
            .await
            .expect("rename should succeed");
    };

    let mut events = pool.events();
    rename("_private_jobs", "_private_jobs_hidden").await;
    wait_for_event(&mut events, |e| is_error_from(e, "fetch_jobs")).await;
    wait_for_event(&mut events, |e| is_error_from(e, "reset_locked_at")).await;

    rename("_private_jobs_hidden", "_private_jobs").await;
    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn local_queue_refill_errors_are_reported_and_recovered_from() {
    let Some((client, config, schema)) = test_schema("local_queue_errors").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let tasks = TaskList::new().task("greet", |_job| async { Ok(()) });
    let mut options = options_for(&schema);
    options.local_queue = Some(LocalQueueOptions {
        refetch_delay: Duration::from_millis(20),
        ..LocalQueueOptions::default()
    });
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();

    client
        .batch_execute(&format!(
            "alter table \"{schema}\"._private_jobs rename to _private_jobs_hidden"
        ))
        .await
        .expect("rename should succeed");
    wait_for_event(&mut events, |e| is_error_from(e, "local_queue.take_job")).await;

    client
        .batch_execute(&format!(
            "alter table \"{schema}\"._private_jobs_hidden rename to _private_jobs"
        ))
        .await
        .expect("rename should succeed");
    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn errors_while_recording_a_jobs_outcome_are_reported() {
    let Some((client, config, schema)) = test_schema("outcome_errors").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    // Rejects exactly the two writes under test: deleting a completed job, and storing the
    // error of a failed one. Claiming a job still works.
    client
        .batch_execute(&format!(
            "create function \"{schema}\".refuse() returns trigger language plpgsql as
               $$ begin raise exception 'refused'; end; $$;
             create trigger refuse_complete before delete on \"{schema}\"._private_jobs
               for each row execute function \"{schema}\".refuse();
             create trigger refuse_fail before update on \"{schema}\"._private_jobs
               for each row when (new.last_error is not null)
               execute function \"{schema}\".refuse();"
        ))
        .await
        .expect("installing the triggers should succeed");

    let tasks = TaskList::new()
        .task("succeeds", |_job| async { Ok(()) })
        .task("fails", |_job| async { Err("boom".to_string()) });
    let pool = WorkerPool::spawn(config, tasks, options_for(&schema))
        .await
        .expect("pool should spawn");
    let mut events = pool.events();

    pgworker_db::add_job(&client, &schema, &JobSpec::new("succeeds"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| is_error_from(e, "batch_complete_jobs")).await;

    pgworker_db::add_job(&client, &schema, &JobSpec::new("fails"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| is_error_from(e, "fail_jobs")).await;

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn a_panicking_handler_fails_its_job_and_keeps_the_slot_alive() {
    let Some((client, config, schema)) = test_schema("panic").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let tasks = TaskList::new()
        .task("panics", |_job| async { panic!("handler panicked") })
        .task("greet", |_job| async { Ok(()) });
    let pool = WorkerPool::spawn(config, tasks, options_for(&schema))
        .await
        .expect("pool should spawn");
    let mut events = pool.events();

    pgworker_db::add_job(&client, &schema, &JobSpec::new("panics"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobFailed { .. })).await;

    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;

    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn shutdown_returns_jobs_still_waiting_in_the_local_queue() {
    let Some((client, config, schema)) = test_schema("local_queue_shutdown").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    for _ in 0..3 {
        pgworker_db::add_job(&client, &schema, &JobSpec::new("never_finishes"))
            .await
            .expect("add_job should succeed");
    }

    let started = Arc::new(tokio::sync::Notify::new());
    let started_clone = started.clone();
    let tasks = TaskList::new().task("never_finishes", move |_job| {
        started_clone.notify_one();
        std::future::pending()
    });
    let mut options = options_for(&schema);
    options.local_queue = Some(LocalQueueOptions::default());
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("the first job should have started");

    pool.forceful_shutdown().await;

    let locked: i64 = client
        .query_one(
            &format!(
                "select count(*) from \"{schema}\".jobs
                 where locked_by is not null or attempts <> 0"
            ),
            &[],
        )
        .await
        .expect("count query should succeed")
        .get(0);
    assert_eq!(
        locked, 0,
        "every job should be unlocked, with its attempt uncounted"
    );
}

async fn count_jobs(client: &tokio_postgres::Client, schema: &str) -> i64 {
    client
        .query_one(&format!("select count(*) from \"{schema}\".jobs"), &[])
        .await
        .expect("count query should succeed")
        .get(0)
}

/// Makes the database reject the deletion of any job, so of any completed one.
async fn refuse_completion(client: &tokio_postgres::Client, schema: &str) {
    client
        .batch_execute(&format!(
            "create function \"{schema}\".refuse() returns trigger language plpgsql as
               $$ begin raise exception 'refused'; end; $$;
             create trigger refuse_complete before delete on \"{schema}\"._private_jobs
               for each row execute function \"{schema}\".refuse();"
        ))
        .await
        .expect("installing the trigger should succeed");
}

#[tokio::test]
async fn batched_completion_removes_many_jobs_with_one_query() {
    const JOBS: usize = 50;
    let Some((client, config, schema)) = test_schema("batched_completion").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    client
        .batch_execute(&format!(
            "create table \"{schema}\".deletions (at timestamptz default now());
             create function \"{schema}\".log_deletion() returns trigger language plpgsql as
               $$ begin insert into \"{schema}\".deletions default values; return null; end; $$;
             create trigger log_deletion after delete on \"{schema}\"._private_jobs
               for each statement execute function \"{schema}\".log_deletion();"
        ))
        .await
        .expect("installing the trigger should succeed");
    for _ in 0..JOBS {
        pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
            .await
            .expect("add_job should succeed");
    }

    let ran = Arc::new(AtomicUsize::new(0));
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("greet", move |_job| {
        ran_clone.fetch_add(1, Ordering::SeqCst);
        async { Ok(()) }
    });
    let mut options = options_for(&schema);
    options.concurrency = 4;
    options.complete_job_batch_delay = Some(Duration::from_millis(500));
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();
    for _ in 0..JOBS {
        wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;
    }
    pool.graceful_shutdown().await;

    assert_eq!(ran.load(Ordering::SeqCst), JOBS);
    assert_eq!(count_jobs(&client, &schema).await, 0);
    let queries: i64 = client
        .query_one(&format!("select count(*) from \"{schema}\".deletions"), &[])
        .await
        .expect("count query should succeed")
        .get(0);
    assert!(queries < 10, "{JOBS} jobs took {queries} queries");
}

#[tokio::test]
async fn graceful_shutdown_completes_the_pending_batch_without_waiting() {
    let Some((client, config, schema)) = test_schema("batched_shutdown").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");

    let ran = Arc::new(tokio::sync::Notify::new());
    let ran_clone = ran.clone();
    let tasks = TaskList::new().task("greet", move |_job| {
        ran_clone.notify_one();
        async { Ok(()) }
    });
    let mut options = options_for(&schema);
    options.complete_job_batch_delay = Some(Duration::from_secs(60));
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();
    tokio::time::timeout(Duration::from_secs(5), ran.notified())
        .await
        .expect("the job should have run");
    assert_eq!(count_jobs(&client, &schema).await, 1);

    tokio::time::timeout(Duration::from_secs(3), pool.graceful_shutdown())
        .await
        .expect("shutdown should not wait for the batch delay");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;
    assert_eq!(count_jobs(&client, &schema).await, 0);
}

#[tokio::test]
async fn batched_completion_lets_the_next_job_of_a_named_queue_start() {
    let Some((client, config, schema)) = test_schema("batched_queue").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    for _ in 0..3 {
        let spec = JobSpec {
            queue_name: Some("serial".to_string()),
            ..JobSpec::new("greet")
        };
        pgworker_db::add_job(&client, &schema, &spec)
            .await
            .expect("add_job should succeed");
    }

    let tasks = TaskList::new().task("greet", |_job| async { Ok(()) });
    let mut options = options_for(&schema);
    options.concurrency = 2;
    // Long enough that only a wake-up can start the next job during the test.
    options.poll_interval = Duration::from_secs(60);
    options.complete_job_batch_delay = Some(Duration::from_millis(50));
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();
    for _ in 0..3 {
        wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;
    }
    pool.graceful_shutdown().await;
}

#[tokio::test]
async fn batched_completion_is_retried_after_an_error() {
    let Some((client, config, schema)) = test_schema("batched_retry").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    refuse_completion(&client, &schema).await;
    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");

    let tasks = TaskList::new().task("greet", |_job| async { Ok(()) });
    let mut options = options_for(&schema);
    options.complete_job_batch_delay = Some(Duration::ZERO);
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();
    wait_for_event(&mut events, |e| is_error_from(e, "batch_complete_jobs")).await;

    client
        .batch_execute(&format!(
            "drop trigger refuse_complete on \"{schema}\"._private_jobs"
        ))
        .await
        .expect("dropping the trigger should succeed");
    wait_for_event(&mut events, |e| matches!(e, WorkerEvent::JobSuccess { .. })).await;
    pool.graceful_shutdown().await;
    assert_eq!(count_jobs(&client, &schema).await, 0);
}

#[tokio::test]
async fn shutdown_gives_up_on_a_batch_the_database_refuses() {
    let Some((client, config, schema)) = test_schema("batched_give_up").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    refuse_completion(&client, &schema).await;
    pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
        .await
        .expect("add_job should succeed");

    let tasks = TaskList::new().task("greet", |_job| async { Ok(()) });
    let mut options = options_for(&schema);
    options.complete_job_batch_delay = Some(Duration::ZERO);
    options.graceful_shutdown_timeout = Duration::from_millis(500);
    let pool = WorkerPool::spawn(config, tasks, options)
        .await
        .expect("pool should spawn");
    let mut events = pool.events();
    wait_for_event(&mut events, |e| is_error_from(e, "batch_complete_jobs")).await;

    tokio::time::timeout(Duration::from_secs(5), pool.graceful_shutdown())
        .await
        .expect("shutdown should not wait for every retry");
}
