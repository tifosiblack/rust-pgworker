//! Tests for how [`pgworker::Runner::wait`] reacts to signals, against a real Postgres instance
//! (see `CONTRIBUTING.md`). Skips (passes trivially) if `DATABASE_URL` is unset.
//!
//! A signal reaches a whole process, so each test runs the worker in a child process: this same
//! test binary, asked to run only [`worker_process`].
#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;

use pgworker::{JobSpec, TaskList, WorkerOptions};
use tokio_postgres::NoTls;

const SCHEMA_VAR: &str = "PGWORKER_TEST_SIGNALS_SCHEMA";
const READY: &str = "worker is waiting for a signal";

/// Not a test of its own: the worker the tests below run in a child process.
#[tokio::test]
async fn worker_process() {
    let Ok(schema) = std::env::var(SCHEMA_VAR) else {
        return;
    };
    let url = std::env::var("DATABASE_URL").expect("the parent process checked it");
    let tasks = TaskList::new()
        .task("takes_a_second", |_job| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(())
        })
        .task("never_finishes", |_job| std::future::pending());
    let mut options = WorkerOptions::new(url, tasks).schema(schema);
    // Far longer than the tests: only a second signal can cut a stuck job short.
    options.graceful_shutdown_timeout = Duration::from_secs(600);
    let runner = pgworker::run(options).await.expect("run should succeed");
    // `join!` polls in order, so `wait` is already listening when this gets printed.
    tokio::join!(runner.wait(), async { println!("\n{READY}") });
}

/// A worker process, killed if a failing test leaves it running.
struct Worker(Child);

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Worker {
    fn send(&self, signal: &str) {
        let status = Command::new("kill")
            .args([signal, &self.0.id().to_string()])
            .status()
            .expect("failed to run kill");
        assert!(status.success(), "kill {signal} failed");
    }

    /// Waits up to `timeout` for the process to end.
    async fn exit_status(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let status = self.0.try_wait().expect("failed to wait for the worker");
            if status.is_some() || tokio::time::Instant::now() >= deadline {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Starts a worker process on a fresh schema and waits until it is running a `task` job.
async fn start_worker(
    suffix: &str,
    task: &str,
) -> Option<(tokio_postgres::Client, String, Worker)> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let (client, connection) = tokio_postgres::connect(&url, NoTls)
        .await
        .expect("failed to connect to DATABASE_URL");
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("postgres connection error: {e}");
        }
    });
    let schema = format!("pgworker_test_signals_{suffix}");
    client
        .batch_execute(&format!("drop schema if exists \"{schema}\" cascade;"))
        .await
        .expect("failed to drop pre-existing test schema");

    let child = Command::new(std::env::current_exe().expect("test binary path"))
        .args(["--exact", "worker_process", "--nocapture"])
        .env(SCHEMA_VAR, &schema)
        .stdout(Stdio::piped())
        .spawn()
        .expect("failed to start the worker process");
    let mut worker = Worker(child);
    let mut lines = BufReader::new(worker.0.stdout.take().expect("stdout is piped")).lines();
    assert!(
        lines.any(|line| line.is_ok_and(|line| line == READY)),
        "the worker process stopped before being ready"
    );
    // Keeps the pipe open: the child still prints its test result.
    std::thread::spawn(move || lines.for_each(drop));

    pgworker::quick_add_job(&url, &schema, &JobSpec::new(task))
        .await
        .expect("quick_add_job should succeed");
    for _ in 0..500 {
        let locked: i64 = client
            .query_one(
                &format!("select count(*) from \"{schema}\".jobs where locked_by is not null"),
                &[],
            )
            .await
            .expect("count query should succeed")
            .get(0);
        if locked == 1 {
            return Some((client, schema, worker));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the worker never claimed the job");
}

async fn assert_signal_lets_the_job_finish(signal: &str, suffix: &str) {
    let Some((client, schema, mut worker)) = start_worker(suffix, "takes_a_second").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    worker.send(signal);
    let status = worker.exit_status(Duration::from_secs(10)).await;
    assert!(
        status.is_some_and(|status| status.success()),
        "the worker should exit normally, got {status:?}"
    );
    let left: i64 = client
        .query_one(&format!("select count(*) from \"{schema}\".jobs"), &[])
        .await
        .expect("count query should succeed")
        .get(0);
    assert_eq!(left, 0, "the running job should have been completed");
}

#[tokio::test]
async fn sigterm_lets_the_running_job_finish() {
    assert_signal_lets_the_job_finish("-TERM", "term").await;
}

#[tokio::test]
async fn sigint_lets_the_running_job_finish() {
    assert_signal_lets_the_job_finish("-INT", "int").await;
}

#[tokio::test]
async fn a_second_signal_returns_the_running_job_to_the_queue() {
    let Some((client, schema, mut worker)) = start_worker("second", "never_finishes").await else {
        eprintln!("DATABASE_URL not set, skipping");
        return;
    };
    worker.send("-TERM");
    let early = worker.exit_status(Duration::from_millis(500)).await;
    assert_eq!(early, None, "the first signal should wait for the job");

    worker.send("-TERM");
    let status = worker.exit_status(Duration::from_secs(10)).await;
    assert!(
        status.is_some_and(|status| status.success()),
        "the worker should exit normally, got {status:?}"
    );
    let row = client
        .query_one(
            &format!("select attempts, locked_by from \"{schema}\".jobs"),
            &[],
        )
        .await
        .expect("the job should still be in the queue");
    assert_eq!(row.get::<_, i16>(0), 0, "the attempt must not be counted");
    assert_eq!(row.get::<_, Option<String>>(1), None);
}
