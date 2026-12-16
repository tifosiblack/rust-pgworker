//! The `pgworker` CLI binary.
//!
//! Flags mirror graphile-worker's CLI 1:1 where practical (see `PLAN.md` §9 and upstream
//! `docs/cli/run.md`). Task registration via `--task-directory`-style dynamic loading is not
//! possible in compiled Rust (see `PLAN.md` §8), so the CLI is primarily useful for
//! `--schema-only`, `--cleanup` and running a statically-linked worker binary built with
//! application-specific tasks baked in via the `pgworker` library crate.

use clap::Parser;

/// A PostgreSQL-backed job queue, compatible with graphile-worker's schema and SQL API.
// Most fields are parsed but not yet consumed; wired up in milestone M4 (see `PLAN.md` §9).
#[derive(Parser, Debug)]
#[command(name = "pgworker", version, about)]
#[allow(dead_code)]
struct Cli {
    /// Database connection string, defaults to the DATABASE_URL envvar.
    #[arg(short = 'c', long = "connection", env = "DATABASE_URL")]
    connection: Option<String>,

    /// The database schema in which rust-pgworker is (to be) located.
    #[arg(short = 's', long = "schema", default_value = pgworker_types::DEFAULT_SCHEMA)]
    schema: String,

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
    #[arg(short = 'j', long = "jobs", default_value_t = 1)]
    jobs: u32,

    /// Maximum size of the PostgreSQL pool.
    #[arg(short = 'm', long = "max-pool-size", default_value_t = 10)]
    max_pool_size: u32,

    /// How long to wait between polling for jobs, in milliseconds.
    #[arg(long = "poll-interval", default_value_t = 2000)]
    poll_interval: u64,

    /// Path to a TOML config file.
    #[arg(short = 'C', long = "config")]
    config: Option<String>,

    /// Clean the database, then exit. Comma-separated: GC_TASK_IDENTIFIERS, GC_JOB_QUEUES,
    /// DELETE_PERMAFAILED_JOBS.
    #[arg(long = "cleanup")]
    cleanup: Option<String>,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    tracing::info!(schema = %cli.schema, jobs = cli.jobs, "pgworker starting (scaffolding, see PLAN.md milestone M4)");
    // TODO(M4): wire this up to `pgworker::run`/`run_once`/`run_migrations` once the library's
    // task-loading story (PLAN.md §8) and config-file precedence (PLAN.md §9) are implemented.
    std::process::ExitCode::SUCCESS
}
