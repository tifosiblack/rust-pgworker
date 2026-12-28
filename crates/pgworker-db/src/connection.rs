//! [`JobConnection`]: how the statements run for every job reach the database.

use std::time::{Duration, Instant};

use deadpool_postgres::{Hook, Manager, Pool};
use pgworker_types::WorkerError;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Error, NoTls, Row};

/// How long a prepared statement is used before it is prepared again.
///
/// Postgres settles on one plan for a prepared statement, and keeps it until the statistics of the
/// table change. A plan made while the queue was empty reads the whole table, which is fine then,
/// but very slow once many jobs are added at once.
const STATEMENT_LIFETIME: Duration = Duration::from_secs(1);

/// Builds a pool of connections to claim and complete jobs with. To keep plans up to date, check a
/// connection out for each statement or job rather than holding on to it.
pub fn job_pool(config: tokio_postgres::Config, max_size: usize) -> Result<Pool, WorkerError> {
    Pool::builder(Manager::new(config, NoTls))
        .max_size(max_size.max(1))
        .pre_recycle(Hook::sync_fn(|client, metrics| {
            // Counting whole lifetimes since the connection was created tells whether one ended
            // since it was last checked out.
            let lifetimes = |at: Instant| {
                at.duration_since(metrics.created).as_millis() / STATEMENT_LIFETIME.as_millis()
            };
            if lifetimes(Instant::now()) > lifetimes(metrics.recycled.unwrap_or(metrics.created)) {
                client.statement_cache.clear();
            }
            Ok(())
        }))
        .build()
        .map_err(|e| WorkerError::Config(format!("failed to build connection pool: {e}")))
}

/// A statement's parameters, along with their types.
pub type Params<'a> = [(&'a (dyn ToSql + Sync), Type)];

/// A connection the worker's own statements can run on.
///
/// Implemented by pooled connections, which prepare each statement once and then reuse it, so that
/// Postgres does not parse and plan it again for every job, and run again a statement cancelled by a
/// deadlock. Plain clients, which do neither, implement it too.
pub trait JobConnection: Sync {
    fn query_job(
        &self,
        text: &str,
        params: &Params<'_>,
    ) -> impl Future<Output = Result<Vec<Row>, Error>> + Send;

    fn execute_job(
        &self,
        text: &str,
        params: &Params<'_>,
    ) -> impl Future<Output = Result<u64, Error>> + Send;
}

/// With the parameter types given up front, `*_typed` take a single round trip instead of the three
/// (prepare, execute, close) that `query`/`execute` need when handed SQL text.
impl JobConnection for tokio_postgres::Client {
    async fn query_job(&self, text: &str, params: &Params<'_>) -> Result<Vec<Row>, Error> {
        self.query_typed(text, params).await
    }

    async fn execute_job(&self, text: &str, params: &Params<'_>) -> Result<u64, Error> {
        self.execute_typed(text, params).await
    }
}

/// How many times Postgres may cancel a statement because of others before that is an error.
const MAX_CONFLICTS: u32 = 5;

/// Whether Postgres cancelled the statement because of others running at the same time. It then had
/// no effect, and running it again is enough.
fn is_conflict(error: &Error) -> bool {
    [
        SqlState::T_R_DEADLOCK_DETECTED,
        SqlState::T_R_SERIALIZATION_FAILURE,
    ]
    .iter()
    .any(|conflict| error.code() == Some(conflict))
}

impl JobConnection for deadpool_postgres::Client {
    async fn query_job(&self, text: &str, params: &Params<'_>) -> Result<Vec<Row>, Error> {
        let (types, values) = split(params);
        for _ in 0..MAX_CONFLICTS {
            let result = async {
                let statement = self.prepare_typed_cached(text, &types).await?;
                self.query(&statement, &values).await
            }
            .await;
            match result {
                Err(e) if is_conflict(&e) => {}
                // The statement itself may be what is wrong, such as after a `DEALLOCATE ALL`:
                // preparing it again lets the next call succeed.
                result => return result.inspect_err(|_| self.statement_cache.clear()),
            }
        }
        self.query_typed(text, params).await
    }

    async fn execute_job(&self, text: &str, params: &Params<'_>) -> Result<u64, Error> {
        let (types, values) = split(params);
        for _ in 0..MAX_CONFLICTS {
            let result = async {
                let statement = self.prepare_typed_cached(text, &types).await?;
                self.execute(&statement, &values).await
            }
            .await;
            match result {
                Err(e) if is_conflict(&e) => {}
                // The statement itself may be what is wrong, such as after a `DEALLOCATE ALL`:
                // preparing it again lets the next call succeed.
                result => return result.inspect_err(|_| self.statement_cache.clear()),
            }
        }
        self.execute_typed(text, params).await
    }
}

fn split<'a>(params: &Params<'a>) -> (Vec<Type>, Vec<&'a (dyn ToSql + Sync)>) {
    params
        .iter()
        .map(|(value, param_type)| (param_type.clone(), *value))
        .unzip()
}
