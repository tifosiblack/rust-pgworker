//! Integration tests for the polling/claim/complete/fail/return/stale-lock-sweep queries (M2),
//! against a real Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if
//! `DATABASE_URL` is unset.

use pgworker_db::FailedJobSpec;
use pgworker_types::JobSpec;
use serde_json::json;
use tokio_postgres::NoTls;

async fn test_schema(suffix: &str) -> Option<(tokio_postgres::Client, String)> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let (mut client, connection) = tokio_postgres::connect(&url, NoTls)
        .await
        .expect("failed to connect to DATABASE_URL");
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });

    let schema = format!("pgworker_test_poll_{suffix}");
    client
        .batch_execute(&format!("drop schema if exists \"{schema}\" cascade;"))
        .await
        .expect("failed to drop pre-existing test schema");
    pgworker_migrate::run_migrations(&mut client, &schema)
        .await
        .expect("failed to run migrations");
    Some((client, schema))
}

#[tokio::test]
async fn register_tasks_is_idempotent() {
    let Some((client, schema)) = test_schema("register").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let identifiers = vec!["task_a".to_string(), "task_b".to_string()];
    let map1 = pgworker_db::register_tasks(&client, &schema, &identifiers)
        .await
        .expect("first registration should succeed");
    assert_eq!(map1.len(), 2);
    assert!(map1.values().any(|v| v == "task_a"));
    assert!(map1.values().any(|v| v == "task_b"));

    // Re-registering (even with an overlapping but different set) must not duplicate rows nor
    // change the ids already assigned.
    let more = vec!["task_a".to_string(), "task_c".to_string()];
    let map2 = pgworker_db::register_tasks(&client, &schema, &more)
        .await
        .expect("second registration should succeed");
    assert_eq!(map2.len(), 2);
    let task_a_id_1 = map1.iter().find(|(_, v)| *v == "task_a").map(|(k, _)| *k);
    let task_a_id_2 = map2.iter().find(|(_, v)| *v == "task_a").map(|(k, _)| *k);
    assert_eq!(task_a_id_1, task_a_id_2);
}

async fn task_ids(client: &tokio_postgres::Client, schema: &str, names: &[&str]) -> Vec<i32> {
    let names: Vec<String> = names.iter().map(|s| s.to_string()).collect();
    pgworker_db::register_tasks(client, schema, &names)
        .await
        .expect("register_tasks should succeed")
        .into_keys()
        .collect()
}

#[tokio::test]
async fn fetch_jobs_claims_and_locks_available_job() {
    let Some((client, schema)) = test_schema("fetch_basic").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(&client, &schema, &JobSpec::new("send_email"))
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;

    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].task_identifier, "send_email");
    assert_eq!(jobs[0].attempts, 1, "fetch_jobs increments attempts");

    // The job is now locked; a second fetch (even by a different worker) must not see it.
    let jobs_again = pgworker_db::fetch_jobs(&client, &schema, "worker-2", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert!(jobs_again.is_empty());
}

#[tokio::test]
async fn fetch_jobs_respects_forbidden_flags() {
    let Some((client, schema)) = test_schema("fetch_flags").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let mut spec = JobSpec::new("flagged");
    spec.flags = Some(vec!["no-fetch".to_string()]);
    pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["flagged"]).await;

    let forbidden = vec!["no-fetch".to_string()];
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &forbidden)
        .await
        .expect("fetch_jobs should succeed");
    assert!(jobs.is_empty(), "job with a forbidden flag must be skipped");

    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(
        jobs.len(),
        1,
        "without forbidden flags the job is claimable"
    );
}

#[tokio::test]
async fn fetch_jobs_serializes_named_queues() {
    let Some((client, schema)) = test_schema("fetch_queue").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let mut spec1 = JobSpec::new("queued");
    spec1.queue_name = Some("q1".into());
    let mut spec2 = JobSpec::new("queued");
    spec2.queue_name = Some("q1".into());
    pgworker_db::add_job(&client, &schema, &spec1)
        .await
        .expect("add_job 1 should succeed");
    pgworker_db::add_job(&client, &schema, &spec2)
        .await
        .expect("add_job 2 should succeed");
    let ids = task_ids(&client, &schema, &["queued"]).await;

    // Even with a batch size covering both jobs, only one job from the serialized queue may be
    // claimed at a time.
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(jobs.len(), 1, "named queue must serialize job claims");
    let first_id = jobs[0].id;

    // Completing the first job releases the queue so the second job becomes claimable.
    pgworker_db::batch_complete_jobs(&client, &schema, "worker-1", &[first_id])
        .await
        .expect("batch_complete_jobs should succeed");
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(
        jobs.len(),
        1,
        "second queued job becomes available after the first completes"
    );
    assert_ne!(jobs[0].id, first_id);
}

#[tokio::test]
async fn batch_complete_jobs_deletes_job() {
    let Some((client, schema)) = test_schema("complete").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(&client, &schema, &JobSpec::new("send_email"))
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    let job_id = jobs[0].id;

    pgworker_db::batch_complete_jobs(&client, &schema, "worker-1", &[job_id])
        .await
        .expect("batch_complete_jobs should succeed");

    let row = client
        .query_opt(
            &format!("select id from \"{schema}\".jobs where id = $1"),
            &[&job_id],
        )
        .await
        .expect("query should succeed");
    assert!(row.is_none(), "completed job should be deleted");
}

#[tokio::test]
async fn fail_jobs_schedules_retry_with_backoff_and_records_error() {
    let Some((client, schema)) = test_schema("fail").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(&client, &schema, &JobSpec::new("send_email"))
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    let job = &jobs[0];
    assert_eq!(job.attempts, 1);

    pgworker_db::fail_jobs(
        &client,
        &schema,
        "worker-1",
        &[FailedJobSpec {
            job_id: job.id,
            attempts: job.attempts,
            message: "boom".to_string(),
            replacement_payload: None,
        }],
    )
    .await
    .expect("fail_jobs should succeed");

    let row = client
        .query_one(
            &format!(
                "select last_error, locked_by, run_at > now() as run_at_in_future from \"{schema}\".jobs where id = $1"
            ),
            &[&job.id],
        )
        .await
        .expect("query should succeed");
    let last_error: Option<String> = row.get("last_error");
    let locked_by: Option<String> = row.get("locked_by");
    let run_at_in_future: bool = row.get("run_at_in_future");
    assert_eq!(last_error.as_deref(), Some("boom"));
    assert!(locked_by.is_none(), "failed job must be unlocked");
    assert!(run_at_in_future, "failed job must back off into the future");
}

#[tokio::test]
async fn fail_jobs_replaces_payload_when_given() {
    let Some((client, schema)) = test_schema("fail_payload").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(&client, &schema, &JobSpec::new("send_email"))
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    let job = &jobs[0];

    pgworker_db::fail_jobs(
        &client,
        &schema,
        "worker-1",
        &[FailedJobSpec {
            job_id: job.id,
            attempts: job.attempts,
            message: "boom".to_string(),
            replacement_payload: Some(json!({"retry": true})),
        }],
    )
    .await
    .expect("fail_jobs should succeed");

    let row = client
        .query_one(
            &format!("select payload from \"{schema}\"._private_jobs where id = $1"),
            &[&job.id],
        )
        .await
        .expect("query should succeed");
    let payload: serde_json::Value = row.get("payload");
    assert_eq!(payload, json!({"retry": true}));
}

#[tokio::test]
async fn return_jobs_decrements_attempts_and_unlocks_immediately() {
    let Some((client, schema)) = test_schema("return").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(&client, &schema, &JobSpec::new("send_email"))
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    let job_id = jobs[0].id;
    assert_eq!(jobs[0].attempts, 1);

    pgworker_db::return_jobs(&client, &schema, "worker-1", &[job_id])
        .await
        .expect("return_jobs should succeed");

    // The job should be immediately claimable again (run_at untouched) with attempts reset.
    let jobs_again = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(jobs_again.len(), 1);
    assert_eq!(jobs_again[0].id, job_id);
    assert_eq!(
        jobs_again[0].attempts, 1,
        "return_jobs decremented back to 0, then this fetch incremented it to 1 again"
    );
}

#[tokio::test]
async fn reset_locked_at_releases_stale_locks() {
    let Some((client, schema)) = test_schema("reset_locked").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(&client, &schema, &JobSpec::new("send_email"))
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;
    let jobs = pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    let job_id = jobs[0].id;

    // Simulate a worker that died 5 hours ago without completing/failing/returning the job.
    client
        .execute(
            &format!(
                "update \"{schema}\"._private_jobs set locked_at = now() - interval '5 hours' where id = $1"
            ),
            &[&job_id],
        )
        .await
        .expect("backdating locked_at should succeed");

    pgworker_db::reset_locked_at(&client, &schema)
        .await
        .expect("reset_locked_at should succeed");

    let jobs_again = pgworker_db::fetch_jobs(&client, &schema, "worker-2", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(jobs_again.len(), 1, "stale lock should have been released");
    assert_eq!(jobs_again[0].id, job_id);
}

#[tokio::test]
async fn fail_jobs_keeps_the_payload_when_no_replacement_is_given() {
    let Some((client, schema)) = test_schema("fail_keeps_payload").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let job = pgworker_db::add_job(
        &client,
        &schema,
        &JobSpec {
            payload: json!({"to": "a@example.com"}),
            ..JobSpec::new("send_email")
        },
    )
    .await
    .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;
    pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 1, &[])
        .await
        .expect("fetch_jobs should succeed");

    pgworker_db::fail_jobs(
        &client,
        &schema,
        "worker-1",
        &[FailedJobSpec {
            job_id: job.id,
            attempts: 1,
            message: "boom".to_string(),
            replacement_payload: None,
        }],
    )
    .await
    .expect("fail_jobs should succeed");

    let payload: serde_json::Value = client
        .query_one(
            &format!("select payload from \"{schema}\"._private_jobs where id = $1"),
            &[&job.id],
        )
        .await
        .expect("query should succeed")
        .get(0);
    assert_eq!(payload, json!({"to": "a@example.com"}));
}

#[tokio::test]
async fn register_tasks_rejects_an_empty_list() {
    let Some((client, schema)) = test_schema("register_empty").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let err = pgworker_db::register_tasks(&client, &schema, &[])
        .await
        .unwrap_err();
    assert!(matches!(err, pgworker_types::WorkerError::Config(_)));
}

#[tokio::test]
async fn releasing_a_job_requires_holding_its_lock() {
    let Some((client, schema)) = test_schema("foreign_lock").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let job = pgworker_db::add_job(&client, &schema, &JobSpec::new("send_email"))
        .await
        .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["send_email"]).await;
    pgworker_db::fetch_jobs(&client, &schema, "owner", &ids, 1, &[])
        .await
        .expect("fetch_jobs should succeed");

    pgworker_db::return_jobs(&client, &schema, "intruder", &[job.id])
        .await
        .expect("return_jobs should succeed");
    let fail = |attempts| FailedJobSpec {
        job_id: job.id,
        attempts,
        message: "boom".to_string(),
        replacement_payload: None,
    };
    pgworker_db::fail_jobs(&client, &schema, "intruder", &[fail(1)])
        .await
        .expect("fail_jobs should succeed");
    // The right worker, but an attempt that is no longer the current one.
    pgworker_db::fail_jobs(&client, &schema, "owner", &[fail(7)])
        .await
        .expect("fail_jobs should succeed");

    let row = client
        .query_one(
            &format!("select locked_by, attempts, last_error from \"{schema}\".jobs"),
            &[],
        )
        .await
        .expect("query should succeed");
    assert_eq!(row.get::<_, Option<String>>(0).as_deref(), Some("owner"));
    assert_eq!(row.get::<_, i16>(1), 1);
    assert_eq!(row.get::<_, Option<String>>(2), None);
}

#[tokio::test]
async fn empty_batches_are_no_ops_and_missing_schemas_are_errors() {
    let Some((client, _schema)) = test_schema("missing").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let missing = "pgworker_test_does_not_exist";

    // An empty batch returns before touching the database, so even a missing schema is fine.
    pgworker_db::batch_complete_jobs(&client, missing, "w", &[])
        .await
        .expect("empty batch should be a no-op");
    pgworker_db::fail_jobs(&client, missing, "w", &[])
        .await
        .expect("empty batch should be a no-op");
    pgworker_db::return_jobs(&client, missing, "w", &[])
        .await
        .expect("empty batch should be a no-op");

    let failed = FailedJobSpec {
        job_id: 1,
        attempts: 1,
        message: "boom".to_string(),
        replacement_payload: None,
    };
    let errors = [
        pgworker_db::register_tasks(&client, missing, &["t".to_string()])
            .await
            .err(),
        pgworker_db::fetch_jobs(&client, missing, "w", &[1], 1, &[])
            .await
            .err(),
        pgworker_db::batch_complete_jobs(&client, missing, "w", &[1])
            .await
            .err(),
        pgworker_db::fail_jobs(&client, missing, "w", &[failed])
            .await
            .err(),
        pgworker_db::return_jobs(&client, missing, "w", &[1])
            .await
            .err(),
        pgworker_db::reset_locked_at(&client, missing).await.err(),
    ];
    for (idx, error) in errors.iter().enumerate() {
        assert!(
            matches!(error, Some(pgworker_types::WorkerError::Database(_))),
            "call {idx}: {error:?}"
        );
    }
}

#[tokio::test]
async fn pooled_connections_prepare_statements_once_and_recover_from_losing_them() {
    let Some((client, schema)) = test_schema("prepared").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let config = std::env::var("DATABASE_URL").unwrap().parse().unwrap();
    let pool = pgworker_db::job_pool(config, 1).expect("the pool should build");
    let pooled = pool.get().await.expect("connecting should succeed");
    let ids = task_ids(&client, &schema, &["greet"]).await;
    for _ in 0..4 {
        pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
            .await
            .expect("add_job should succeed");
    }
    let claim = || pgworker_db::fetch_jobs(&pooled, &schema, "worker-1", &ids, 1, &[]);

    for _ in 0..2 {
        assert_eq!(claim().await.expect("claiming should succeed").len(), 1);
    }
    let prepared: i64 = pooled
        .query_one(
            "select count(*) from pg_prepared_statements where statement like 'with j as%'",
            &[],
        )
        .await
        .expect("count query should succeed")
        .get(0);
    assert_eq!(prepared, 1, "both claims should share one statement");

    // A migration run by a newer worker.
    client
        .batch_execute(&format!(
            "alter table \"{schema}\"._private_jobs add column added_later int"
        ))
        .await
        .expect("adding a column should succeed");
    assert_eq!(claim().await.expect("claiming should succeed").len(), 1);

    pooled
        .batch_execute("deallocate all")
        .await
        .expect("deallocate should succeed");
    claim().await.expect_err("the statement no longer exists");
    assert_eq!(claim().await.expect("claiming should recover").len(), 1);
}

#[tokio::test]
async fn pooled_connections_renew_their_statements() {
    let Some((client, schema)) = test_schema("renewed").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let config = std::env::var("DATABASE_URL").unwrap().parse().unwrap();
    let pool = pgworker_db::job_pool(config, 1).expect("the pool should build");
    let ids = task_ids(&client, &schema, &["greet"]).await;
    let prepared_at = async || -> chrono::DateTime<chrono::Utc> {
        let pooled = pool.get().await.expect("connecting should succeed");
        pgworker_db::fetch_jobs(&pooled, &schema, "worker-1", &ids, 1, &[])
            .await
            .expect("claiming should succeed");
        pooled
            .query_one(
                "select prepare_time from pg_prepared_statements where statement like 'with j as%'",
                &[],
            )
            .await
            .expect("there should be exactly one such statement")
            .get(0)
    };

    let first = prepared_at().await;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert!(prepared_at().await > first);
}

#[tokio::test]
async fn complete_and_fetch_job_does_both_or_neither() {
    let Some((client, schema)) = test_schema("complete_and_fetch").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let config = std::env::var("DATABASE_URL").unwrap().parse().unwrap();
    let pool = pgworker_db::job_pool(config, 1).expect("the pool should build");
    let pooled = pool.get().await.expect("connecting should succeed");
    let ids = task_ids(&client, &schema, &["greet"]).await;
    let mut added = Vec::new();
    for flags in [None, Some(vec!["skipped".to_string()]), None] {
        let spec = JobSpec {
            flags,
            ..JobSpec::new("greet")
        };
        let job = pgworker_db::add_job(&client, &schema, &spec)
            .await
            .expect("add_job should succeed");
        added.push(job.id);
    }
    let forbidden = ["skipped".to_string()];
    let next = |completed| {
        pgworker_db::complete_and_fetch_job(&pooled, &schema, "w", completed, &ids, &forbidden)
    };
    let left = async || -> Vec<(i64, bool)> {
        client
            .query(
                &format!("select id, locked_by is not null from \"{schema}\".jobs order by id"),
                &[],
            )
            .await
            .expect("select should succeed")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    };

    pgworker_db::fetch_jobs(&client, &schema, "w", &ids, 1, &forbidden)
        .await
        .expect("fetch_jobs should succeed");
    client
        .batch_execute(&format!(
            "create function \"{schema}\".refuse() returns trigger language plpgsql as
               $$ begin raise exception 'refused'; end; $$;
             create trigger refuse_complete before delete on \"{schema}\"._private_jobs
               for each row execute function \"{schema}\".refuse();"
        ))
        .await
        .expect("installing the trigger should succeed");
    next(added[0]).await.expect_err("completing is refused");
    assert_eq!(
        left().await,
        [(added[0], true), (added[1], false), (added[2], false)]
    );

    client
        .batch_execute(&format!(
            "drop trigger refuse_complete on \"{schema}\"._private_jobs"
        ))
        .await
        .expect("dropping the trigger should succeed");
    let claimed = next(added[0]).await.expect("this should now succeed");
    assert_eq!(claimed.map(|job| job.id), Some(added[2]));
    assert_eq!(left().await, [(added[1], false), (added[2], true)]);

    let claimed = next(added[2]).await.expect("this should succeed");
    assert!(claimed.is_none(), "the only job left has a forbidden flag");
    assert_eq!(left().await, [(added[1], false)]);
}

#[tokio::test]
async fn contended_completion_does_not_hold_locks_while_waiting() {
    let Some((client, schema)) = test_schema("contended").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let ids = task_ids(&client, &schema, &["greet"]).await;
    for _ in 0..2 {
        pgworker_db::add_job(&client, &schema, &JobSpec::new("greet"))
            .await
            .expect("add_job should succeed");
    }
    let mut jobs: Vec<i64> = pgworker_db::fetch_jobs(&client, &schema, "w", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed")
        .iter()
        .map(|job| job.id)
        .collect();
    jobs.sort_unstable();

    // Another connection locks the second job, then needs the first one.
    let url = std::env::var("DATABASE_URL").unwrap();
    let (other, connection) = tokio_postgres::connect(&url, NoTls)
        .await
        .expect("connecting should succeed");
    tokio::spawn(connection);
    let lock = format!("select from \"{schema}\"._private_jobs where id = $1 for update");
    other
        .batch_execute("begin; set local deadlock_timeout = '10s'; set local lock_timeout = '3s'")
        .await
        .expect("begin should succeed");
    other.execute(&lock, &[&jobs[1]]).await.expect("lock");

    let complete = pgworker_db::batch_complete_contended_jobs(&client, &schema, "w", &jobs);
    let contend = async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        other
            .execute(&lock, &[&jobs[0]])
            .await
            .expect("the first job should not be locked any more");
        other.batch_execute("commit").await.expect("commit");
    };
    let (completed, ()) = tokio::join!(complete, contend);
    completed.expect("completing should succeed");
    let left: i64 = client
        .query_one(&format!("select count(*) from \"{schema}\".jobs"), &[])
        .await
        .expect("count query should succeed")
        .get(0);
    assert_eq!(left, 0);
}
