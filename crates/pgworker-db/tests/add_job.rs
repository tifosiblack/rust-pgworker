//! Integration tests against a real Postgres instance (see `CONTRIBUTING.md` for how to start
//! one via `docker compose up -d postgres`). Skips (passes trivially) if `DATABASE_URL` is unset.

use pgworker_types::{JobKeyMode, JobSpec};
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

    let schema = format!("pgworker_test_db_{suffix}");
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
async fn add_job_inserts_with_defaults() {
    let Some((client, schema)) = test_schema("defaults").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let spec = JobSpec::new("send_email");
    let job = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("add_job should succeed");

    assert_eq!(job.task_identifier, "send_email");
    assert_eq!(job.queue_name, None);
    assert_eq!(job.priority, 0);
    assert_eq!(job.max_attempts, 25);
    assert_eq!(job.attempts, 0);
    assert_eq!(job.key, None);
    assert_eq!(job.flags, None);
}

#[tokio::test]
async fn add_job_replace_mode_updates_run_at_and_merges_array_payload() {
    let Some((client, schema)) = test_schema("replace").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let mut spec = JobSpec::new("digest");
    spec.job_key = Some("digest:1".into());
    spec.payload = json!(["a"]);
    let first = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("first add_job should succeed");
    assert_eq!(first.payload, json!(["a"]));

    spec.payload = json!(["b"]);
    let second = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("second add_job (replace) should succeed");

    assert_eq!(second.id, first.id, "same job_key should update in place");
    // Array payloads are merged (concatenated), not replaced, by `add_jobs`'s on-conflict clause.
    assert_eq!(second.payload, json!(["a", "b"]));
}

#[tokio::test]
async fn add_job_preserve_run_at_keeps_original_run_at_until_first_failure() {
    let Some((client, schema)) = test_schema("preserve_run_at").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let mut spec = JobSpec::new("reminder");
    spec.job_key = Some("reminder:1".into());
    spec.job_key_mode = JobKeyMode::PreserveRunAt;
    let first = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("first add_job should succeed");

    let second = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("second add_job (preserve_run_at) should succeed");
    assert_eq!(
        second.run_at, first.run_at,
        "run_at should be preserved while attempts == 0"
    );
}

#[tokio::test]
async fn add_job_unsafe_dedupe_never_updates_existing_job() {
    let Some((client, schema)) = test_schema("unsafe_dedupe").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let mut spec = JobSpec::new("once");
    spec.job_key = Some("once:1".into());
    spec.job_key_mode = JobKeyMode::UnsafeDedupe;
    spec.payload = json!({"n": 1});
    let first = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("first add_job should succeed");
    assert_eq!(first.payload, json!({"n": 1}));

    spec.payload = json!({"n": 2});
    let second = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("second add_job (unsafe_dedupe) should succeed");

    assert_eq!(second.id, first.id);
    assert_eq!(
        second.payload,
        json!({"n": 1}),
        "unsafe_dedupe must not update the payload of an existing job"
    );
}

#[tokio::test]
async fn add_jobs_bulk_inserts_all_specs() {
    let Some((client, schema)) = test_schema("bulk").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let specs = vec![JobSpec::new("task_a"), JobSpec::new("task_b")];
    let jobs = pgworker_db::add_jobs(&client, &schema, &specs, false)
        .await
        .expect("add_jobs should succeed");

    assert_eq!(jobs.len(), 2);
    let mut identifiers: Vec<&str> = jobs.iter().map(|j| j.task_identifier.as_str()).collect();
    identifiers.sort_unstable();
    assert_eq!(identifiers, ["task_a", "task_b"]);
}

#[tokio::test]
async fn remove_job_deletes_unlocked_job() {
    let Some((client, schema)) = test_schema("remove_unlocked").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let mut spec = JobSpec::new("cleanup");
    spec.job_key = Some("cleanup:1".into());
    pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("add_job should succeed");

    let removed = pgworker_db::remove_job(&client, &schema, "cleanup:1")
        .await
        .expect("remove_job should succeed")
        .expect("job should have been found and removed");
    assert_eq!(removed.key, Some("cleanup:1".to_string()));

    let count: i64 = client
        .query_one(
            &format!("select count(*) from \"{schema}\".jobs where key = 'cleanup:1'"),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 0, "unlocked job should be deleted outright");
}

#[tokio::test]
async fn remove_job_on_locked_job_only_clears_key() {
    let Some((client, schema)) = test_schema("remove_locked").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let mut spec = JobSpec::new("in_progress");
    spec.job_key = Some("in_progress:1".into());
    let job = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("add_job should succeed");

    client
        .execute(
            &format!(
                "update \"{schema}\"._private_jobs set locked_at = now(), locked_by = 'worker-1' where id = $1"
            ),
            &[&job.id],
        )
        .await
        .expect("failed to simulate a locked job");

    let removed = pgworker_db::remove_job(&client, &schema, "in_progress:1")
        .await
        .expect("remove_job should succeed")
        .expect("locked job should still be returned, just with its key cleared");
    assert_eq!(removed.key, None);
    assert_eq!(removed.attempts, removed.max_attempts);

    let count: i64 = client
        .query_one(
            &format!("select count(*) from \"{schema}\"._private_jobs where id = $1"),
            &[&job.id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 1, "locked job must not be deleted, only unlinked");
}

#[tokio::test]
async fn remove_job_with_unknown_key_returns_none() {
    let Some((client, schema)) = test_schema("remove_unknown").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let removed = pgworker_db::remove_job(&client, &schema, "no-such-key")
        .await
        .expect("remove_job should succeed even with an unknown key");
    assert_eq!(removed, None);
}

#[tokio::test]
async fn every_job_field_round_trips_through_the_database() {
    let Some((client, schema)) = test_schema("round_trip").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };

    let run_at = chrono::DateTime::from_timestamp(4_102_444_800, 0).unwrap();
    let spec = JobSpec {
        payload: json!({"n": 1}),
        queue_name: Some("emails".to_string()),
        run_at: Some(run_at),
        max_attempts: Some(3),
        job_key: Some("key".to_string()),
        priority: Some(-5),
        flags: Some(vec!["b".to_string(), "a".to_string()]),
        ..JobSpec::new("send_email")
    };

    let added = pgworker_db::add_job(&client, &schema, &spec)
        .await
        .expect("add_job should succeed");
    let bulk = pgworker_db::add_jobs(&client, &schema, std::slice::from_ref(&spec), false)
        .await
        .expect("add_jobs should succeed");
    assert_eq!(bulk.len(), 1);
    assert_eq!(bulk[0].id, added.id, "the same key must reuse the job");

    for job in [&added, &bulk[0]] {
        assert_eq!(job.task_identifier, "send_email");
        assert_eq!(job.payload, json!({"n": 1}));
        assert_eq!(job.queue_name.as_deref(), Some("emails"));
        assert_eq!(job.run_at, run_at);
        assert_eq!(job.max_attempts, 3);
        assert_eq!(job.key.as_deref(), Some("key"));
        assert_eq!(job.priority, -5);
        assert_eq!(job.flags, Some(vec!["a".to_string(), "b".to_string()]));
    }
}

#[tokio::test]
async fn a_missing_schema_is_a_database_error() {
    let Some((client, _schema)) = test_schema("missing").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let missing = "pgworker_test_does_not_exist";
    let spec = JobSpec::new("t");
    let errors = [
        pgworker_db::add_job(&client, missing, &spec).await.err(),
        pgworker_db::add_jobs(&client, missing, std::slice::from_ref(&spec), false)
            .await
            .err(),
        pgworker_db::remove_job(&client, missing, "key").await.err(),
    ];
    for (idx, error) in errors.iter().enumerate() {
        assert!(
            matches!(error, Some(pgworker_types::WorkerError::Database(_))),
            "call {idx}: {error:?}"
        );
    }
}
