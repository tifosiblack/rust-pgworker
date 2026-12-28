//! The rust-pgworker side of `conformance/benchmark.mjs`, which starts it: runs jobs that do
//! nothing until it receives SIGTERM, then writes what it saw to `BENCH_OUT`. The equivalent of
//! `conformance/bench/tasks/bench.mjs` for tasks written in Rust.

use std::error::Error;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pgworker::{LocalQueueOptions, TaskList, WorkerOptions};
use serde_json::json;

#[derive(Default)]
struct Seen {
    count: u64,
    first: f64,
    last: f64,
    latencies: Vec<f64>,
}

/// Milliseconds since the Unix epoch.
fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is set after 1970")
        .as_secs_f64()
        * 1000.0
}

fn number(name: &str) -> Result<Option<u32>, Box<dyn Error>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value.parse().map_err(|e| format!("{name}: {e}"))?)),
        Err(_) => Ok(None),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let tasks = TaskList::new().task("bench", {
        let seen = Arc::clone(&seen);
        move |job| {
            let seen = Arc::clone(&seen);
            async move {
                let now = now();
                let mut seen = seen.lock().unwrap();
                if seen.count == 0 {
                    seen.first = now;
                }
                seen.count += 1;
                seen.last = now;
                if let Some(added_at) = job.payload["addedAt"].as_f64() {
                    seen.latencies.push(now - added_at);
                }
                Ok(())
            }
        }
    });

    let concurrency = number("BENCH_CONCURRENCY")?.unwrap_or(1);
    let mut options = WorkerOptions::new(std::env::var("DATABASE_URL")?, tasks)
        .concurrency(concurrency)
        .max_pool_size(concurrency as usize + 1);
    if let Some(size) = number("BENCH_LOCAL_QUEUE")? {
        options = options
            .local_queue(LocalQueueOptions {
                size: size.try_into()?,
                refetch_delay: Duration::from_millis(10),
                ..LocalQueueOptions::default()
            })
            .complete_job_batch_delay(Duration::ZERO);
    }
    pgworker::run(options).await?.wait().await;

    let seen = seen.lock().unwrap();
    let result = json!({
        "count": seen.count,
        "first": seen.first,
        "last": seen.last,
        "latencies": seen.latencies,
    });
    let out = std::env::var("BENCH_OUT")?;
    std::fs::write(
        format!("{out}/{}.json", std::process::id()),
        result.to_string(),
    )?;
    Ok(())
}
