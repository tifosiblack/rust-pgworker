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

#[tokio::test]
async fn tick_applies_every_option_and_only_fires_matching_items() {
    let Some((client, _config, schema)) = test_schema("tick_options").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let items = parse_crontab(
        "0 9 * * * digest ?max=3&queue=mail&jobKey=k&jobKeyMode=preserve_run_at&priority=-2 {a: 1}\n\
         30 9 * * * other\n",
    )
    .unwrap();
    let ts: DateTime<Utc> = "2024-01-01T09:00:00Z".parse().unwrap();

    assert_eq!(tick(&client, &schema, &items, ts).await.unwrap(), 1);
    assert_eq!(
        tick(&client, &schema, &items, ts).await.unwrap(),
        0,
        "the same minute must not be scheduled twice"
    );
    let idle = ts + Duration::minutes(1);
    assert_eq!(tick(&client, &schema, &items, idle).await.unwrap(), 0);

    let row = client
        .query_one(
            &format!(
                "select j.task_identifier, j.max_attempts, j.queue_name, j.key, j.priority,
                        j.run_at, p.payload::text
                 from \"{schema}\".jobs j join \"{schema}\"._private_jobs p using (id)"
            ),
            &[],
        )
        .await
        .expect("exactly one job should be scheduled");
    assert_eq!(row.get::<_, String>(0), "digest");
    assert_eq!(row.get::<_, i16>(1), 3);
    assert_eq!(row.get::<_, Option<String>>(2).as_deref(), Some("mail"));
    assert_eq!(row.get::<_, Option<String>>(3).as_deref(), Some("k"));
    assert_eq!(row.get::<_, i16>(4), -2);
    assert_eq!(row.get::<_, DateTime<Utc>>(5), ts);
    let payload: serde_json::Value = serde_json::from_str(&row.get::<_, String>(6)).unwrap();
    assert_eq!(
        payload,
        serde_json::json!({
            "a": 1,
            "_cron": {"ts": "2024-01-01T09:00:00.000Z", "backfilled": false}
        })
    );
}

#[tokio::test]
async fn no_items_means_nothing_to_register() {
    let Some((client, _config, _schema)) = test_schema("no_items").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    // Returns before touching the database, hence the missing schema.
    register_and_backfill(&client, "pgworker_test_does_not_exist", &[], Utc::now())
        .await
        .expect("an empty crontab should be a no-op");
}

#[tokio::test]
async fn cron_runner_retries_after_a_database_error() {
    let Some((client, config, schema)) = test_schema("runner_retry").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let admin = connect(&config).await;
    let rename = async |from: &str, to: &str| {
        admin
            .batch_execute(&format!(
                "alter table \"{schema}\".\"{from}\" rename to \"{to}\""
            ))
            .await
            .expect("rename should succeed");
    };
    rename("_private_known_crontabs", "hidden").await;

    let items = parse_crontab("* * * * * noop\n").unwrap();
    let runner = CronRunner::new(schema.clone(), items).expect("unique identifiers");
    assert_eq!(runner.items().len(), 1);
    let (tx, rx) = tokio::sync::watch::channel(false);

    let recover_then_stop = async {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        rename("hidden", "_private_known_crontabs").await;
        for _ in 0..250 {
            let known: i64 = admin
                .query_one(
                    &format!("select count(*) from \"{schema}\"._private_known_crontabs"),
                    &[],
                )
                .await
                .expect("count query should succeed")
                .get(0);
            if known == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tx.send(true).expect("the runner should still be running");
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(runner.run(&client, rx), recover_then_stop);
    })
    .await
    .expect("the runner should stop promptly");

    let known: i64 = client
        .query_one(
            &format!("select count(*) from \"{schema}\"._private_known_crontabs"),
            &[],
        )
        .await
        .expect("count query should succeed")
        .get(0);
    assert_eq!(known, 1, "registration should succeed on a retry");
}

#[tokio::test]
async fn cron_runner_stops_while_waiting_to_retry() {
    let Some((client, _config, _schema)) = test_schema("runner_retry_stop").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let items = parse_crontab("* * * * * noop\n").unwrap();
    let runner = CronRunner::new("pgworker_test_does_not_exist", items).unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let stop = async {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let _ = tx.send(true);
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(runner.run(&client, rx), stop);
    })
    .await
    .expect("a failing runner should still stop promptly");
}

#[tokio::test]
async fn a_very_long_backfill_only_covers_the_time_since_the_last_run() {
    let Some((client, _config, schema)) = test_schema("backfill_long").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let now: DateTime<Utc> = "2024-01-01T09:00:30Z".parse().unwrap();
    client
        .execute(
            &format!(
                "insert into \"{schema}\"._private_known_crontabs (identifier, known_since, last_execution)
                 values ('t', $1, $1)"
            ),
            &[&(now - Duration::minutes(3))],
        )
        .await
        .expect("failed to seed known_crontabs");

    // Reaches back before the earliest date chrono can represent.
    let items = parse_crontab("* * * * * t ?fill=99999999w\n").unwrap();
    register_and_backfill(&client, &schema, &items, now)
        .await
        .expect("backfill failed");
    assert_eq!(job_count_for_task(&client, &schema, "t").await, 3);
}
