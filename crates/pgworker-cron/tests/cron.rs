//! Integration tests for backfill and the distributed-safe scheduling query (M3), against a real
//! Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is
//! unset, matching the pattern used by the other crates' integration tests.

use chrono::{DateTime, Duration, Utc};
use pgworker_cron::{CronRunner, parse_crontab, register_and_backfill, tick};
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
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });

    let schema = format!("pgworker_test_cron_{suffix}");
    client
        .batch_execute(&format!("drop schema if exists \"{schema}\" cascade;"))
        .await
        .expect("failed to drop pre-existing test schema");
    pgworker_migrate::run_migrations(&mut client, &schema)
        .await
        .expect("failed to run migrations");

    Some((client, config, schema))
}

async fn connect(config: &tokio_postgres::Config) -> tokio_postgres::Client {
    let (client, connection) = config.connect(NoTls).await.expect("failed to connect");
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });
    client
}

async fn job_count_for_task(client: &tokio_postgres::Client, schema: &str, task: &str) -> i64 {
    let row = client
        .query_one(
            &format!(
                "select count(*) from \"{schema}\"._private_jobs jobs
                 inner join \"{schema}\"._private_tasks tasks on tasks.id = jobs.task_id
                 where tasks.identifier = $1"
            ),
            &[&task],
        )
        .await
        .expect("failed to count jobs");
    row.get(0)
}

#[tokio::test]
async fn known_identifier_backfills_missed_runs() {
    let Some((client, _config, schema)) = test_schema("backfill_known").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let now: DateTime<Utc> = Utc::now();
    // Pretend this item last ran 5 minutes ago and fires every minute with a generous backfill
    // window, so this run should backfill the ~4 missed minutes in between.
    let last_execution = now - Duration::minutes(5);
    client
        .execute(
            &format!(
                "insert into \"{schema}\"._private_known_crontabs (identifier, known_since, last_execution)
                 values ('every_minute', $1, $1)"
            ),
            &[&last_execution],
        )
        .await
        .expect("failed to seed known_crontabs");

    let items = parse_crontab("* * * * * every_minute ?id=every_minute&fill=10m\n").unwrap();
    register_and_backfill(&client, &schema, &items, now)
        .await
        .expect("backfill failed");

    let count = job_count_for_task(&client, &schema, "every_minute").await;
    assert!(
        count >= 3,
        "expected several backfilled jobs for a 5-minute gap, got {count}"
    );
}

#[tokio::test]
async fn brand_new_identifier_does_not_backfill() {
    let Some((client, _config, schema)) = test_schema("backfill_new").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let now = Utc::now();
    // No pre-existing `_private_known_crontabs` row: upstream never backfills an item the very
    // first time it's seen, even though this pattern would have matched every minute forever.
    let items = parse_crontab("* * * * * every_minute ?id=every_minute&fill=1h\n").unwrap();
    register_and_backfill(&client, &schema, &items, now)
        .await
        .expect("backfill failed");

    let count = job_count_for_task(&client, &schema, "every_minute").await;
    assert_eq!(count, 0, "a never-before-seen identifier must not backfill");

    let known_since: Option<DateTime<Utc>> = client
        .query_opt(
            &format!(
                "select known_since from \"{schema}\"._private_known_crontabs where identifier = 'every_minute'"
            ),
            &[],
        )
        .await
        .expect("query failed")
        .map(|row| row.get(0));
    assert!(
        known_since.is_some(),
        "identifier should now be registered as known, for future backfills"
    );
}

#[tokio::test]
async fn concurrent_tick_for_same_timestamp_only_schedules_one_job() {
    let Some((client_a, config, schema)) = test_schema("distributed_safety").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let client_b = connect(&config).await;

    let items = parse_crontab("* * * * * racer ?id=racer\n").unwrap();
    // Simulate two worker instances racing to schedule the exact same cron firing concurrently.
    let ts = Utc::now();
    let (res_a, res_b) = tokio::join!(
        tick(&client_a, &schema, &items, ts),
        tick(&client_b, &schema, &items, ts)
    );
    res_a.expect("tick a failed");
    res_b.expect("tick b failed");

    let count = job_count_for_task(&client_a, &schema, "racer").await;
    assert_eq!(
        count, 1,
        "exactly one of the two concurrent schedulers should have won the race"
    );
}

#[tokio::test]
async fn cron_runner_runs_initial_backfill_then_exits_promptly_on_shutdown() {
    let Some((client, _config, schema)) = test_schema("runner_shutdown").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let now = Utc::now();
    let last_execution = now - Duration::minutes(3);
    client
        .execute(
            &format!(
                "insert into \"{schema}\"._private_known_crontabs (identifier, known_since, last_execution)
                 values ('noop', $1, $1)"
            ),
            &[&last_execution],
        )
        .await
        .expect("failed to seed known_crontabs");

    let items = parse_crontab("* * * * * noop ?id=noop&fill=10m\n").unwrap();
    let runner = CronRunner::new(schema.clone(), items).expect("duplicate identifiers");

    // `run()` performs the initial backfill synchronously, then would otherwise wait up to a
    // minute for the next tick; flipping shutdown shortly after starting checks that the wait is
    // interrupted promptly instead of actually waiting out the full minute.
    let (tx, rx) = tokio::sync::watch::channel(false);
    let flip_shutdown = async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let _ = tx.send(true);
    };
    let start = std::time::Instant::now();
    tokio::join!(runner.run(&client, rx), flip_shutdown);
    assert!(
        start.elapsed() < std::time::Duration::from_secs(10),
        "run() must return promptly once shutdown fires, rather than waiting for the next minute boundary"
    );

    let count = job_count_for_task(&client, &schema, "noop").await;
    assert!(count >= 1, "initial backfill should still have run");
}
