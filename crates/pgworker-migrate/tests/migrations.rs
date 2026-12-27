//! Integration tests against a real Postgres instance (see `CONTRIBUTING.md` for how to start
//! one via `docker compose up -d postgres`). Skips (passes trivially) if `DATABASE_URL` is unset,
//! so `cargo test` still works without a database for contributors only touching other crates.

use tokio_postgres::NoTls;

async fn connect() -> Option<tokio_postgres::Client> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let (client, connection) = tokio_postgres::connect(&url, NoTls)
        .await
        .expect("failed to connect to DATABASE_URL");
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });
    Some(client)
}

/// A schema that's dropped on creation and on drop, so each test starts and ends clean even if a
/// previous run panicked partway through.
struct TestSchema {
    name: String,
}

impl TestSchema {
    async fn create(client: &tokio_postgres::Client, suffix: &str) -> Self {
        let name = format!("pgworker_test_{suffix}");
        client
            .batch_execute(&format!("drop schema if exists \"{name}\" cascade;"))
            .await
            .expect("failed to drop pre-existing test schema");
        Self { name }
    }
}

#[tokio::test]
async fn applies_all_migrations_and_is_idempotent() {
    let Some(mut client) = connect().await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let schema = TestSchema::create(&client, "migrate_idempotent").await;

    pgworker_migrate::run_migrations(&mut client, &schema.name)
        .await
        .expect("first run_migrations should succeed");

    // Re-running against the same schema should be a no-op, not an error (migrations use plain
    // `create table`/`create function`, relying entirely on the `migrations` tracking table to
    // avoid re-applying already-installed SQL).
    pgworker_migrate::run_migrations(&mut client, &schema.name)
        .await
        .expect("second run_migrations should be a no-op");

    let applied: i64 = client
        .query_one(
            &format!("select count(*) from \"{}\".migrations", schema.name),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(applied as usize, pgworker_migrate::migrations().len());

    // Sanity check the key objects from `/tmp/gw-final-schema.sql` all exist: tables, the `jobs`
    // view, and the public functions.
    for (kind, name) in [
        ("r", "_private_jobs"),
        ("r", "_private_job_queues"),
        ("r", "_private_tasks"),
        ("r", "_private_known_crontabs"),
        ("v", "jobs"),
    ] {
        let exists: bool = client
            .query_one(
                "select exists(select 1 from pg_class c join pg_namespace n on n.oid = c.relnamespace where n.nspname = $1 and c.relname = $2 and c.relkind::text = $3)",
                &[&schema.name, &name, &kind],
            )
            .await
            .unwrap()
            .get(0);
        assert!(exists, "expected relation {name} (kind {kind}) to exist");
    }
    for name in [
        "add_job",
        "add_jobs",
        "remove_job",
        "complete_jobs",
        "permanently_fail_jobs",
        "reschedule_jobs",
        "force_unlock_workers",
    ] {
        let exists: bool = client
            .query_one(
                "select exists(select 1 from pg_proc p join pg_namespace n on n.oid = p.pronamespace where n.nspname = $1 and p.proname = $2)",
                &[&schema.name, &name],
            )
            .await
            .unwrap()
            .get(0);
        assert!(exists, "expected function {name} to exist");
    }

    client
        .batch_execute(&format!("drop schema \"{}\" cascade;", schema.name))
        .await
        .unwrap();
}

#[tokio::test]
async fn rejects_unsafe_schema_names() {
    let Some(mut client) = connect().await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let err = pgworker_migrate::run_migrations(&mut client, "bad; drop table users --")
        .await
        .unwrap_err();
    assert!(matches!(err, pgworker_types::WorkerError::Config(_)));
}

#[tokio::test]
async fn a_failing_migration_is_rolled_back_and_can_be_retried() {
    let Some(mut client) = connect().await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    let schema = TestSchema::create(&client, "migrate_rollback").await;
    let name = &schema.name;

    // Collides with a table the first migration creates after its `job_spec` type.
    client
        .batch_execute(&format!(
            "create schema \"{name}\"; create table \"{name}\"._private_jobs ();"
        ))
        .await
        .unwrap();
    let err = pgworker_migrate::run_migrations(&mut client, name)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, pgworker_types::WorkerError::Migration(m) if m.contains("0001_schema")),
        "{err}"
    );
    let row = client
        .query_one(
            &format!(
                "select (select count(*) from \"{name}\".migrations),
                        to_regtype('\"{name}\".job_spec') is null"
            ),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 0, "nothing should be recorded");
    assert!(row.get::<_, bool>(1), "partial DDL should be rolled back");

    client
        .batch_execute(&format!("drop table \"{name}\"._private_jobs;"))
        .await
        .unwrap();
    pgworker_migrate::run_migrations(&mut client, name)
        .await
        .expect("migrations should succeed once the conflict is gone");

    client
        .batch_execute(&format!("drop schema \"{name}\" cascade;"))
        .await
        .unwrap();
}
