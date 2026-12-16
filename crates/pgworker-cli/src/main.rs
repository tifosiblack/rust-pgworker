//! The `pgworker` CLI binary.
//!
//! Flags mirror graphile-worker's CLI 1:1 where practical (see `PLAN.md` §9 and upstream
//! `docs/cli/run.md`). Task registration via `--task-directory`-style dynamic loading is not
//! possible in compiled Rust (see `PLAN.md` §8), so the CLI is primarily useful for
//! `--schema-only`, `--cleanup` and running a statically-linked worker binary built with
//! application-specific tasks baked in via the `pgworker` library crate: this binary runs with
//! an empty [`pgworker::TaskList`], so a plain `pgworker` invocation (no `--schema-only`/
//! `--cleanup`) will start up but immediately reject itself with "no runnable tasks" — that's
//! expected; build your own binary against the `pgworker` library crate to run real jobs.

mod config;

use std::time::Duration;

use clap::Parser;
use config::{FileConfig, parse_config_file, resolve_connection_string};
use pgworker::{TaskList, WorkerOptions};

/// A PostgreSQL-backed job queue, compatible with graphile-worker's schema and SQL API.
#[derive(Parser, Debug)]
#[command(name = "pgworker", version, about)]
struct Cli {
    /// Database connection string. Falls back to the config file, then DATABASE_URL, then
    /// assembled PG* envvars (PGHOST/PGPORT/PGDATABASE/PGUSER/PGPASSWORD) if omitted.
    #[arg(short = 'c', long = "connection")]
    connection: Option<String>,

    /// The database schema in which rust-pgworker is (to be) located.
    #[arg(short = 's', long = "schema")]
    schema: Option<String>,

    /// Just install (or update) the database schema, then exit.
    #[arg(long = "schema-only", default_value_t = false)]
    schema_only: bool,

    /// Run until there are no runnable jobs left, then exit.
    #[arg(long = "once", default_value_t = false)]
    once: bool,

    /// Path to a crontab file overriding the default.
    #[arg(long = "crontab")]
    crontab: Option<String>,

    /// Number of jobs to run concurrently.
    #[arg(short = 'j', long = "jobs")]
    jobs: Option<u32>,

    /// Maximum size of the PostgreSQL pool.
    #[arg(short = 'm', long = "max-pool-size")]
    max_pool_size: Option<u32>,

    /// How long to wait between polling for jobs, in milliseconds.
    #[arg(long = "poll-interval")]
    poll_interval: Option<u64>,

    /// Path to a TOML config file.
    #[arg(short = 'C', long = "config")]
    config: Option<String>,

    /// Clean the database, then exit. Comma-separated: GC_TASK_IDENTIFIERS, GC_JOB_QUEUES,
    /// DELETE_PERMAFAILED_JOBS.
    #[arg(long = "cleanup")]
    cleanup: Option<String>,
}

fn std_env_lookup(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();

    match run(cli).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(message) => {
            tracing::error!("{message}");
            eprintln!("error: {message}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), String> {
    let file_config = match &cli.config {
        Some(path) => {
            let contents = std::fs::read_to_string(path)
                .map_err(|e| format!("failed to read config file '{path}': {e}"))?;
            parse_config_file(&contents)?
        }
        None => FileConfig::default(),
    };

    let connection_string = resolve_connection_string(
        cli.connection.as_deref(),
        file_config.connection.as_deref(),
        &std_env_lookup,
    )
    .ok_or_else(|| {
        "no database connection configured: pass -c/--connection, set it in the config file, \
         set DATABASE_URL, or set PGDATABASE (+ optionally PGHOST/PGPORT/PGUSER/PGPASSWORD)"
            .to_string()
    })?;

    if let Some(targets) = &cli.cleanup {
        let schema = cli
            .schema
            .clone()
            .or(file_config.schema.clone())
            .unwrap_or_else(|| pgworker_types::DEFAULT_SCHEMA.to_string());
        return cleanup(&connection_string, &schema, targets).await;
    }

    let schema = cli
        .schema
        .or(file_config.schema)
        .unwrap_or_else(|| pgworker_types::DEFAULT_SCHEMA.to_string());

    let mut options = WorkerOptions::new(connection_string, TaskList::new()).schema(schema);
    if let Some(jobs) = cli.jobs.or(file_config.jobs) {
        options = options.concurrency(jobs);
    }
    if let Some(max_pool_size) = cli.max_pool_size.or(file_config.max_pool_size) {
        options = options.max_pool_size(max_pool_size as usize);
    }
    if let Some(poll_interval) = cli.poll_interval.or(file_config.poll_interval) {
        options = options.poll_interval(Duration::from_millis(poll_interval));
    }

    if cli.schema_only {
        return pgworker::run_migrations(&options)
            .await
            .map_err(|e| e.to_string());
    }

    let crontab_path = cli.crontab.or(file_config.crontab);
    if let Some(path) = crontab_path {
        let contents = std::fs::read_to_string(&path)
            .map_err(|e| format!("failed to read crontab file '{path}': {e}"))?;
        options = options.crontab(contents);
    }

    if cli.once {
        pgworker::run_once(options).await.map_err(|e| e.to_string())
    } else {
        let runner = pgworker::run(options).await.map_err(|e| e.to_string())?;
        runner.wait().await;
        Ok(())
    }
}

/// Parses `--cleanup`'s comma-separated task list, connects, runs them, then exits. This
/// binary has no dynamic task-directory loading (see the module doc comment), so there is no
/// "tasks this deploy still needs" list to pass as `task_identifiers_to_keep` — every currently
/// unused task identifier is eligible for `GC_TASK_IDENTIFIERS`.
async fn cleanup(connection_string: &str, schema: &str, targets: &str) -> Result<(), String> {
    let tasks: Vec<pgworker::CleanupTask> = targets
        .split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(pgworker::CleanupTask::parse)
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())?;

    let utils = pgworker::WorkerUtils::connect(connection_string, schema)
        .await
        .map_err(|e| e.to_string())?;
    utils.cleanup(&tasks, &[]).await.map_err(|e| e.to_string())
}
