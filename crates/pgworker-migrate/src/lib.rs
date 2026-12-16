//! Embedded SQL migrations that install/upgrade the `<schema>.jobs` tables and functions.
//!
//! Mirrors graphile-worker's `sql/000001.sql` .. `000020.sql` sequence (see `PLAN.md` §4): each
//! file in `sql/` is applied in order inside a transaction, and the applied version is recorded in
//! `<schema>.migrations(id, ts, breaking)`. This crate intentionally has no polling/worker logic —
//! it only knows how to get the schema to the latest version.

use pgworker_types::WorkerError;

/// One embedded migration: its 1-based sequence number, whether it is a breaking change (in which
/// case already-running workers should be notified to shut down, see `PLAN.md` §4), and its SQL.
pub struct Migration {
    pub id: i32,
    pub breaking: bool,
    pub sql: &'static str,
}

/// All migrations in order. Populated as the schema is ported from graphile-worker (`PLAN.md`
/// milestone M1); empty for now so the workspace compiles during scaffolding.
pub fn migrations() -> &'static [Migration] {
    &[]
}

/// Applies any outstanding migrations to `schema` on the given client, creating the schema and the
/// `migrations` table first if they do not exist yet.
pub async fn run_migrations(
    _client: &tokio_postgres::Client,
    _schema: &str,
) -> Result<(), WorkerError> {
    // TODO(M1): create schema/migrations table if absent, compare against `migrations()`, apply
    // outstanding entries transactionally, NOTIFY on breaking migrations. See PLAN.md §4.
    Ok(())
}
