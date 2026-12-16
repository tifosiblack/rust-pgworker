//! Shared connection helpers: parsing a connection string into a `tokio_postgres::Config` and
//! opening a client whose background `Connection` future is driven on a spawned task (the usual
//! `tokio_postgres` pattern — see upstream's own `pg.Pool`/plain-client usage this mirrors).

use pgworker_types::WorkerError;
use tokio_postgres::NoTls;

pub(crate) fn parse_config(connection_string: &str) -> Result<tokio_postgres::Config, WorkerError> {
    connection_string
        .parse()
        .map_err(|e| WorkerError::Config(format!("invalid connection string: {e}")))
}

/// Connects and spawns the connection's driver task, returning just the client (the usual
/// `tokio-postgres` split, with the background half left to run detached).
pub(crate) async fn connect(
    pg_config: &tokio_postgres::Config,
) -> Result<tokio_postgres::Client, WorkerError> {
    let (client, connection) = pg_config
        .connect(NoTls)
        .await
        .map_err(|e| WorkerError::Database(e.to_string()))?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::warn!("postgres connection error: {e}");
        }
    });
    Ok(client)
}

/// Builds a small `deadpool_postgres` pool for admin-style call sites ([`crate::Runner::add_job`],
/// [`crate::WorkerUtils`]) that issue occasional queries rather than running a polling loop.
pub(crate) fn build_pool(
    pg_config: tokio_postgres::Config,
    max_size: usize,
) -> Result<deadpool_postgres::Pool, WorkerError> {
    let manager = deadpool_postgres::Manager::new(pg_config, NoTls);
    deadpool_postgres::Pool::builder(manager)
        .max_size(max_size.max(1))
        .build()
        .map_err(|e| WorkerError::Config(format!("failed to build connection pool: {e}")))
}
