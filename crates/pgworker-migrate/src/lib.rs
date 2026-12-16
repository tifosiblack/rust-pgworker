//! Embedded SQL migrations that install/upgrade the `<schema>.jobs` tables and functions.
//!
//! Mirrors graphile-worker's `sql/000001.sql` .. `000020.sql` sequence at the schema level (see
//! `PLAN.md` §4 and `sql/README.md` for why this crate ships 3 consolidated files rather than 20
//! historical ones): each file in `sql/` is applied in order inside a transaction, and the
//! applied version is recorded in `<schema>.migrations(id, ts, breaking)`. This crate
//! intentionally has no polling/worker logic — it only knows how to get the schema to the latest
//! version.

use pgworker_types::WorkerError;

/// One embedded migration: its 1-based sequence number, whether it is a breaking change (in which
/// case already-running workers should be notified to shut down, see `PLAN.md` §4), and its SQL.
pub struct Migration {
    pub id: i32,
    pub name: &'static str,
    pub breaking: bool,
    pub sql: &'static str,
}

/// All migrations in order. `id` must be strictly increasing and must never be reassigned to
/// different SQL once released, as `<schema>.migrations` tracks applied ids by number (matching
/// graphile-worker's own migration runner semantics).
pub fn migrations() -> &'static [Migration] {
    &[
        Migration {
            id: 1,
            name: "0001_schema",
            breaking: false,
            sql: include_str!("../sql/0001_schema.sql"),
        },
        Migration {
            id: 2,
            name: "0002_add_job",
            breaking: false,
            sql: include_str!("../sql/0002_add_job.sql"),
        },
        Migration {
            id: 3,
            name: "0003_admin_functions",
            breaking: false,
            sql: include_str!("../sql/0003_admin_functions.sql"),
        },
    ]
}

const SCHEMA_PLACEHOLDER: &str = ":PGWORKER_SCHEMA";

/// Checks `schema` is a safe, unquoted SQL identifier before it is ever interpolated into a
/// migration (migration SQL is otherwise static and trusted, but the schema name is
/// caller-supplied configuration, so it must be validated to rule out SQL injection via a
/// malicious schema name).
fn validate_schema_identifier(schema: &str) -> Result<(), WorkerError> {
    let mut chars = schema.chars();
    let starts_ok = matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_');
    let rest_ok = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if !starts_ok || !rest_ok || schema.len() > 63 {
        return Err(WorkerError::Config(format!(
            "invalid schema name {schema:?}: must be a lowercase identifier (matching \
             [a-z_][a-z0-9_]*, max 63 chars) to be safely interpolated into migration SQL"
        )));
    }
    Ok(())
}

/// Applies any outstanding migrations to `schema` on the given client, creating the schema and the
/// `migrations` table first if they do not exist yet.
///
/// Each migration runs in its own transaction, matching the upstream requirement that some DDL
/// (e.g. `ALTER TYPE ... ADD VALUE`, `LOCK TABLE`) must be the only statement in its transaction
/// block: committing each file separately before starting the next keeps every migration's
/// `batch_execute` call as a single multi-statement transaction without interference from
/// others. A `NOTIFY` is sent on `<schema>:migration` for any migration marked `breaking`, so
/// already-running workers know to shut down (see `PLAN.md` §4).
pub async fn run_migrations(
    client: &mut tokio_postgres::Client,
    schema: &str,
) -> Result<(), WorkerError> {
    validate_schema_identifier(schema)?;

    client
        .batch_execute(&format!(
            "create schema if not exists \"{schema}\";
             create table if not exists \"{schema}\".migrations (
               id int primary key,
               name text not null,
               ts timestamptz default now() not null,
               breaking bool default false not null
             );"
        ))
        .await
        .map_err(|e| WorkerError::Migration(format!("failed to prepare migrations table: {e}")))?;

    let applied_ids: Vec<i32> = client
        .query(
            &format!("select id from \"{schema}\".migrations order by id"),
            &[],
        )
        .await
        .map_err(|e| WorkerError::Migration(format!("failed to read applied migrations: {e}")))?
        .into_iter()
        .map(|row| row.get(0))
        .collect();

    for migration in migrations() {
        if applied_ids.contains(&migration.id) {
            continue;
        }

        let sql = migration.sql.replace(SCHEMA_PLACEHOLDER, schema);
        let transaction = client.transaction().await.map_err(|e| {
            WorkerError::Migration(format!(
                "failed to start transaction for migration {}: {e}",
                migration.name
            ))
        })?;

        transaction.batch_execute(&sql).await.map_err(|e| {
            WorkerError::Migration(format!(
                "migration {} ({}) failed: {e}",
                migration.id, migration.name
            ))
        })?;

        transaction
            .execute(
                &format!(
                    "insert into \"{schema}\".migrations (id, name, breaking) values ($1, $2, $3)"
                ),
                &[&migration.id, &migration.name, &migration.breaking],
            )
            .await
            .map_err(|e| {
                WorkerError::Migration(format!(
                    "failed to record migration {} ({}): {e}",
                    migration.id, migration.name
                ))
            })?;

        transaction.commit().await.map_err(|e| {
            WorkerError::Migration(format!(
                "failed to commit migration {} ({}): {e}",
                migration.id, migration.name
            ))
        })?;

        if migration.breaking {
            client
                .batch_execute(&format!(
                    "select pg_notify('{schema}:migration', '{}');",
                    migration.id
                ))
                .await
                .map_err(|e| {
                    WorkerError::Migration(format!(
                        "failed to notify after breaking migration {}: {e}",
                        migration.id
                    ))
                })?;
        }

        tracing::info!(
            migration = migration.name,
            id = migration.id,
            "applied migration"
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_simple_identifiers() {
        assert!(validate_schema_identifier("pgworker").is_ok());
        assert!(validate_schema_identifier("pgworker_test_1").is_ok());
        assert!(validate_schema_identifier("_leading_underscore").is_ok());
    }

    #[test]
    fn rejects_unsafe_identifiers() {
        assert!(validate_schema_identifier("").is_err());
        assert!(validate_schema_identifier("1starts_with_digit").is_err());
        assert!(validate_schema_identifier("has space").is_err());
        assert!(validate_schema_identifier("has\"quote").is_err());
        assert!(validate_schema_identifier("Uppercase").is_err());
        assert!(validate_schema_identifier("semi;colon").is_err());
        assert!(validate_schema_identifier(&"a".repeat(64)).is_err());
    }

    #[test]
    fn migrations_have_strictly_increasing_ids() {
        let ids: Vec<i32> = migrations().iter().map(|m| m.id).collect();
        let mut sorted = ids.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            ids, sorted,
            "migration ids must be sorted, unique and start contiguous"
        );
    }
}
