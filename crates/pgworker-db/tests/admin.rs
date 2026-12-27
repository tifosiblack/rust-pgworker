//! Integration tests for the admin-function bindings (M6: `complete_jobs`,
//! `permanently_fail_jobs`, `reschedule_jobs`, `force_unlock_workers`, `cleanup`), against a real
//! Postgres instance (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is
//! unset.

use chrono::{Duration as ChronoDuration, Utc};
use pgworker_db::{CleanupTask, RescheduleOptions};
use pgworker_types::JobSpec;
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

    let schema = format!("pgworker_test_admin_{suffix}");
    client
        .batch_execute(&format!("drop schema if exists \"{schema}\" cascade;"))
        .await
        .expect("failed to drop pre-existing test schema");
    pgworker_migrate::run_migrations(&mut client, &schema)
        .await
        .expect("failed to run migrations");
    Some((client, schema))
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
async fn complete_jobs_deletes_unlocked_jobs_but_skips_locked_ones() {
    let Some((client, schema)) = test_schema("complete").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let unlocked = pgworker_db::add_job(&client, &schema, &JobSpec::new("a"))
        .await
        .expect("add_job should succeed");
    let locked = pgworker_db::add_job(&client, &schema, &JobSpec::new("b"))
        .await
        .expect("add_job should succeed");
    // Only claim "b", leaving "a" unlocked.
    let ids = task_ids(&client, &schema, &["b"]).await;
    pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");

    let completed = pgworker_db::complete_jobs(&client, &schema, &[unlocked.id, locked.id])
        .await
        .expect("complete_jobs should succeed");

    assert_eq!(
        completed.iter().map(|j| j.id).collect::<Vec<_>>(),
        vec![unlocked.id],
        "only the unlocked job should be completed"
    );
}

#[tokio::test]
async fn permanently_fail_jobs_sets_attempts_to_max_and_records_message() {
    let Some((client, schema)) = test_schema("fail").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let job = pgworker_db::add_job(&client, &schema, &JobSpec::new("a"))
        .await
        .expect("add_job should succeed");

    let failed = pgworker_db::permanently_fail_jobs(&client, &schema, &[job.id], Some("nope"))
        .await
        .expect("permanently_fail_jobs should succeed");

    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].attempts, failed[0].max_attempts);
    assert_eq!(failed[0].last_error.as_deref(), Some("nope"));
}

#[tokio::test]
async fn permanently_fail_jobs_defaults_the_error_message() {
    let Some((client, schema)) = test_schema("fail_default").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let job = pgworker_db::add_job(&client, &schema, &JobSpec::new("a"))
        .await
        .expect("add_job should succeed");

    let failed = pgworker_db::permanently_fail_jobs(&client, &schema, &[job.id], None)
        .await
        .expect("permanently_fail_jobs should succeed");

    assert_eq!(
        failed[0].last_error.as_deref(),
        Some("Manually marked as failed")
    );
}

#[tokio::test]
async fn reschedule_jobs_only_updates_the_fields_that_were_set() {
    let Some((client, schema)) = test_schema("reschedule").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let job = pgworker_db::add_job(&client, &schema, &JobSpec::new("a"))
        .await
        .expect("add_job should succeed");
    let original_run_at = job.run_at;

    let rescheduled = pgworker_db::reschedule_jobs(
        &client,
        &schema,
        &[job.id],
        &RescheduleOptions {
            priority: Some(5),
            ..Default::default()
        },
    )
    .await
    .expect("reschedule_jobs should succeed");

    assert_eq!(rescheduled.len(), 1);
    assert_eq!(rescheduled[0].priority, 5, "priority should be updated");
    assert_eq!(
        rescheduled[0].run_at, original_run_at,
        "run_at should be left untouched when not provided"
    );

    let new_run_at = Utc::now() + ChronoDuration::minutes(5);
    let rescheduled_again = pgworker_db::reschedule_jobs(
        &client,
        &schema,
        &[job.id],
        &RescheduleOptions {
            run_at: Some(new_run_at),
            attempts: Some(3),
            max_attempts: Some(50),
            ..Default::default()
        },
    )
    .await
    .expect("reschedule_jobs should succeed");

    assert_eq!(rescheduled_again[0].attempts, 3);
    assert_eq!(rescheduled_again[0].max_attempts, 50);
    assert_eq!(
        rescheduled_again[0].priority, 5,
        "priority from the previous call should still be in effect"
    );
}

#[tokio::test]
async fn force_unlock_workers_releases_jobs_and_queues_immediately() {
    let Some((client, schema)) = test_schema("force_unlock").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    pgworker_db::add_job(
        &client,
        &schema,
        &JobSpec {
            queue_name: Some("q1".to_string()),
            ..JobSpec::new("a")
        },
    )
    .await
    .expect("add_job should succeed");
    let ids = task_ids(&client, &schema, &["a"]).await;
    let claimed = pgworker_db::fetch_jobs(&client, &schema, "dead-worker", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(claimed.len(), 1);

    // Still locked: a second claim attempt sees nothing.
    let none = pgworker_db::fetch_jobs(&client, &schema, "worker-2", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert!(none.is_empty());

    pgworker_db::force_unlock_workers(&client, &schema, &["dead-worker".to_string()])
        .await
        .expect("force_unlock_workers should succeed");

    let reclaimed = pgworker_db::fetch_jobs(&client, &schema, "worker-2", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    assert_eq!(
        reclaimed.len(),
        1,
        "job should be claimable again immediately"
    );
}

#[tokio::test]
async fn cleanup_gc_job_queues_deletes_only_empty_unlocked_queues() {
    let Some((client, schema)) = test_schema("gc_queues").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let job = pgworker_db::add_job(
        &client,
        &schema,
        &JobSpec {
            queue_name: Some("still-has-a-job".to_string()),
            ..JobSpec::new("a")
        },
    )
    .await
    .expect("add_job should succeed");

    // An empty queue (job completed) should be collected...
    let ids = task_ids(&client, &schema, &["a"]).await;
    pgworker_db::fetch_jobs(&client, &schema, "worker-1", &ids, 10, &[])
        .await
        .expect("fetch_jobs should succeed");
    pgworker_db::batch_complete_jobs(&client, &schema, "worker-1", &[job.id])
        .await
        .expect("batch_complete_jobs should succeed");

    // ...but a queue still backing a live job should survive.
    pgworker_db::add_job(
        &client,
        &schema,
        &JobSpec {
            queue_name: Some("still-alive".to_string()),
            ..JobSpec::new("a")
        },
    )
    .await
    .expect("add_job should succeed");

    pgworker_db::cleanup(&client, &schema, &[CleanupTask::GcJobQueues], &[])
        .await
        .expect("cleanup should succeed");

    let remaining: Vec<String> = client
        .query(
            &format!("select queue_name from \"{schema}\"._private_job_queues"),
            &[],
        )
        .await
        .expect("query should succeed")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(remaining, vec!["still-alive".to_string()]);
}

#[tokio::test]
async fn cleanup_gc_task_identifiers_respects_the_keep_list() {
    let Some((client, schema)) = test_schema("gc_tasks").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    // "unused" and "kept_unused" both have no jobs; "in_use" has one.
    task_ids(&client, &schema, &["unused", "kept_unused", "in_use"]).await;
    pgworker_db::add_job(&client, &schema, &JobSpec::new("in_use"))
        .await
        .expect("add_job should succeed");

    pgworker_db::cleanup(
        &client,
        &schema,
        &[CleanupTask::GcTaskIdentifiers],
        &["kept_unused".to_string()],
    )
    .await
    .expect("cleanup should succeed");

    let mut remaining: Vec<String> = client
        .query(
            &format!("select identifier from \"{schema}\"._private_tasks"),
            &[],
        )
        .await
        .expect("query should succeed")
        .iter()
        .map(|row| row.get(0))
        .collect();
    remaining.sort();
    assert_eq!(
        remaining,
        vec!["in_use".to_string(), "kept_unused".to_string()]
    );
}

#[tokio::test]
async fn cleanup_delete_permafailed_jobs_removes_only_unlocked_permafailed_jobs() {
    let Some((client, schema)) = test_schema("gc_permafailed").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let permafailed = pgworker_db::add_job(&client, &schema, &JobSpec::new("a"))
        .await
        .expect("add_job should succeed");
    let healthy = pgworker_db::add_job(&client, &schema, &JobSpec::new("a"))
        .await
        .expect("add_job should succeed");
    pgworker_db::permanently_fail_jobs(&client, &schema, &[permafailed.id], None)
        .await
        .expect("permanently_fail_jobs should succeed");

    pgworker_db::cleanup(&client, &schema, &[CleanupTask::DeletePermafailedJobs], &[])
        .await
        .expect("cleanup should succeed");

    let remaining: Vec<i64> = client
        .query(&format!("select id from \"{schema}\".jobs"), &[])
        .await
        .expect("query should succeed")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(remaining, vec![healthy.id]);
}

#[test]
fn cleanup_task_parse_rejects_unknown_values() {
    assert!(CleanupTask::parse("not-a-real-task").is_err());
}

#[tokio::test]
async fn empty_batches_are_no_ops_and_missing_schemas_are_errors() {
    let Some((client, _schema)) = test_schema("missing").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let missing = "pgworker_test_does_not_exist";
    let options = RescheduleOptions::default();

    // An empty batch returns before touching the database, so even a missing schema is fine.
    let empty = [
        pgworker_db::complete_jobs(&client, missing, &[]).await,
        pgworker_db::permanently_fail_jobs(&client, missing, &[], None).await,
        pgworker_db::reschedule_jobs(&client, missing, &[], &options).await,
    ];
    for result in empty {
        assert_eq!(result.expect("empty batch should be a no-op"), []);
    }
    pgworker_db::force_unlock_workers(&client, missing, &[])
        .await
        .expect("empty batch should be a no-op");
    pgworker_db::cleanup(&client, missing, &[], &[])
        .await
        .expect("no cleanup task should be a no-op");

    let mut errors = vec![
        pgworker_db::complete_jobs(&client, missing, &[1])
            .await
            .err(),
        pgworker_db::permanently_fail_jobs(&client, missing, &[1], None)
            .await
            .err(),
        pgworker_db::reschedule_jobs(&client, missing, &[1], &options)
            .await
            .err(),
        pgworker_db::force_unlock_workers(&client, missing, &["w".to_string()])
            .await
            .err(),
    ];
    for task in [
        CleanupTask::GcJobQueues,
        CleanupTask::GcTaskIdentifiers,
        CleanupTask::DeletePermafailedJobs,
    ] {
        errors.push(
            pgworker_db::cleanup(&client, missing, &[task], &[])
                .await
                .err(),
        );
    }
    for (idx, error) in errors.iter().enumerate() {
        assert!(
            matches!(error, Some(pgworker_types::WorkerError::Database(_))),
            "call {idx}: {error:?}"
        );
    }
}
