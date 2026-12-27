//! The `pgworker` CLI binary.
//!
//! Flags mirror graphile-worker's CLI 1:1 where practical (see `PLAN.md` §9 and upstream
//! `docs/cli/run.md`). The tasks come from a directory of TypeScript or JavaScript files, run by
//! Node.js or Bun (see [`task_host`]). Tasks written in Rust cannot be loaded at runtime: build your
//! own binary against the `pgworker` library crate for those.

mod config;
mod task_host;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use config::{FileConfig, parse_config_file, resolve_connection_string};
use pgworker::{CleanupTask, TaskList, WorkerOptions, WorkerUtils};
use task_host::TaskHost;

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

    /// Directory of the TypeScript or JavaScript tasks to run. Defaults to `tasks` if it exists.
    #[arg(long = "task-directory")]
    task_directory: Option<String>,

    /// What runs the task directory: `node`, `bun`, or the path of either. Falls back to the config
    /// file, then PGWORKER_RUNTIME, then `node`.
    #[arg(long = "runtime")]
    runtime: Option<String>,
}

/// The task directory used when none is configured, like graphile-worker's.
const DEFAULT_TASK_DIRECTORY: &str = "tasks";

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

    let schema = cli
        .schema
        .or(file_config.schema)
        .unwrap_or_else(|| pgworker_types::DEFAULT_SCHEMA.to_string());
    let task_directory = cli
        .task_directory
        .or(file_config.task_directory)
        .map(PathBuf::from)
        .or_else(|| {
            let default = Path::new(DEFAULT_TASK_DIRECTORY);
            default.is_dir().then(|| default.to_path_buf())
        });
    let runtime = cli
        .runtime
        .or(file_config.runtime)
        .or_else(|| std_env_lookup("PGWORKER_RUNTIME"))
        .unwrap_or_else(|| "node".to_string());
    let start_host = async || -> Result<Option<Arc<TaskHost>>, String> {
        let Some(directory) = &task_directory else {
            return Ok(None);
        };
        let utils = WorkerUtils::connect(&connection_string, &schema)
            .await
            .map_err(|e| e.to_string())?;
        TaskHost::start(runtime.clone(), directory, utils)
            .await
            .map(Some)
    };

    if let Some(targets) = &cli.cleanup {
        let targets = parse_cleanup_targets(targets)?;
        // The identifiers this deployment still needs are those of its task directory.
        let mut keep = Vec::new();
        if targets.contains(&CleanupTask::GcTaskIdentifiers)
            && let Some(host) = start_host().await?
        {
            host.stop().await;
            keep = host.identifiers().to_vec();
        }
        let utils = WorkerUtils::connect(&connection_string, &schema)
            .await
            .map_err(|e| e.to_string())?;
        return utils
            .cleanup(&targets, &keep)
            .await
            .map_err(|e| e.to_string());
    }

    let mut options = WorkerOptions::new(&connection_string, TaskList::new()).schema(&schema);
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

    let Some(host) = start_host().await? else {
        return Err(format!(
            "no runnable tasks: create a '{DEFAULT_TASK_DIRECTORY}' directory or pass --task-directory"
        ));
    };
    options.tasks = host.task_list();
    let result = work(options, cli.once).await;
    host.stop().await;
    result.map_err(|e| e.to_string())
}

async fn work(options: WorkerOptions, once: bool) -> Result<(), pgworker::WorkerError> {
    if once {
        pgworker::run_once(options).await
    } else {
        pgworker::run(options).await?.wait().await;
        Ok(())
    }
}

/// Parses `--cleanup`'s comma-separated list.
fn parse_cleanup_targets(targets: &str) -> Result<Vec<CleanupTask>, String> {
    targets
        .split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(CleanupTask::parse)
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())
}
