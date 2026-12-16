//! rust-pgworker example: a small ops API over the admin functions (`WorkerUtils`), covering
//! `complete_jobs`, `permanently_fail_jobs`, `reschedule_jobs`, `force_unlock_workers` and
//! `cleanup` — see `docs/admin-functions.md`.
//!
//! Like `embedded-axum`, this focuses on the request-validation-then-call-admin-function flow
//! rather than taking on a real HTTP framework dependency: imagine each `handle_*` function
//! below as the body of an `axum`/`actix-web` handler, with `req` already deserialized from the
//! request's JSON body. Request bodies are validated with [`zod-rs`](https://zod.rs) before
//! calling into `WorkerUtils`, so malformed requests fail fast with a field-path error instead of
//! an opaque database error.

use pgworker::{CleanupTask, JobSpec, RescheduleOptions, TaskList, WorkerOptions, WorkerUtils};
use serde::{Deserialize, Serialize};
use serde_json::json;
use zod_rs::prelude::*;

/// `POST /jobs/complete` request body.
#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct CompleteJobsRequest {
    #[zod(min_length(1))]
    job_ids: Vec<i64>,
}

/// `POST /jobs/permanently-fail` request body.
#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct PermanentlyFailRequest {
    #[zod(min_length(1))]
    job_ids: Vec<i64>,
    #[zod(min_length(1), max_length(500))]
    reason: Option<String>,
}

/// `POST /jobs/reschedule` request body.
#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct RescheduleRequest {
    #[zod(min_length(1))]
    job_ids: Vec<i64>,
    priority: Option<i16>,
}

/// `POST /workers/force-unlock` request body.
#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct ForceUnlockRequest {
    #[zod(min_length(1))]
    worker_ids: Vec<String>,
}

/// `POST /cleanup` request body. `tasks` holds the raw `GC_JOB_QUEUES`/`GC_TASK_IDENTIFIERS`/
/// `DELETE_PERMAFAILED_JOBS` spellings; see [`CleanupTask::parse`].
#[derive(Debug, Serialize, Deserialize, ZodSchema)]
struct CleanupRequest {
    #[zod(min_length(1))]
    tasks: Vec<String>,
    keep: Vec<String>,
}

/// Validates `req` and, if valid, completes the given jobs.
async fn handle_complete_jobs(utils: &WorkerUtils, req: &serde_json::Value) {
    match CompleteJobsRequest::validate_and_parse(req) {
        Ok(body) => match utils.complete_jobs(&body.job_ids).await {
            Ok(jobs) => println!("completed {} job(s)", jobs.len()),
            Err(e) => println!("complete_jobs failed: {e}"),
        },
        Err(e) => println!("invalid /jobs/complete body: {e}"),
    }
}

/// Validates `req` and, if valid, permanently fails the given jobs.
async fn handle_permanently_fail(utils: &WorkerUtils, req: &serde_json::Value) {
    match PermanentlyFailRequest::validate_and_parse(req) {
        Ok(body) => {
            match utils
                .permanently_fail_jobs(&body.job_ids, body.reason.as_deref())
                .await
            {
                Ok(jobs) => {
                    for job in &jobs {
                        println!(
                            "job {} permanently failed: {:?}",
                            job.id,
                            job.last_error.as_deref().unwrap_or("")
                        );
                    }
                }
                Err(e) => println!("permanently_fail_jobs failed: {e}"),
            }
        }
        Err(e) => println!("invalid /jobs/permanently-fail body: {e}"),
    }
}

/// Validates `req` and, if valid, reschedules the given jobs' priority.
async fn handle_reschedule(utils: &WorkerUtils, req: &serde_json::Value) {
    match RescheduleRequest::validate_and_parse(req) {
        Ok(body) => {
            let options = RescheduleOptions {
                priority: body.priority,
                ..RescheduleOptions::default()
            };
            match utils.reschedule_jobs(&body.job_ids, &options).await {
                Ok(jobs) => {
                    for job in &jobs {
                        println!("job {} rescheduled: priority={}", job.id, job.priority);
                    }
                }
                Err(e) => println!("reschedule_jobs failed: {e}"),
            }
        }
        Err(e) => println!("invalid /jobs/reschedule body: {e}"),
    }
}

/// Validates `req` and, if valid, force-unlocks the given worker ids.
async fn handle_force_unlock(utils: &WorkerUtils, req: &serde_json::Value) {
    match ForceUnlockRequest::validate_and_parse(req) {
        Ok(body) => match utils.force_unlock_workers(&body.worker_ids).await {
            Ok(()) => println!("force-unlocked worker(s): {:?}", body.worker_ids),
            Err(e) => println!("force_unlock_workers failed: {e}"),
        },
        Err(e) => println!("invalid /workers/force-unlock body: {e}"),
    }
}

/// Validates `req` and, if valid, runs the requested cleanup tasks.
async fn handle_cleanup(utils: &WorkerUtils, req: &serde_json::Value) {
    match CleanupRequest::validate_and_parse(req) {
        Ok(body) => {
            let tasks: Result<Vec<CleanupTask>, _> =
                body.tasks.iter().map(|t| CleanupTask::parse(t)).collect();
            match tasks {
                Ok(tasks) => match utils.cleanup(&tasks, &body.keep).await {
                    Ok(()) => println!("ran cleanup task(s): {:?}", body.tasks),
                    Err(e) => println!("cleanup failed: {e}"),
                },
                Err(e) => println!("invalid /cleanup body: {e}"),
            }
        }
        Err(e) => println!("invalid /cleanup body: {e}"),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let connection_string =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres:///pgworker".to_string());
    let schema = "pgworker";

    // Admin tooling doesn't run a worker loop, but the schema must exist; an empty `TaskList` is
    // enough to run migrations.
    pgworker::run_migrations(&WorkerOptions::new(&connection_string, TaskList::new())).await?;

    let utils = WorkerUtils::connect(&connection_string, schema).await?;

    let invoice_a = utils
        .add_job(&JobSpec {
            payload: json!({ "invoice_id": 1 }),
            ..JobSpec::new("send_invoice")
        })
        .await?;
    let invoice_b = utils
        .add_job(&JobSpec {
            payload: json!({ "invoice_id": 2 }),
            ..JobSpec::new("send_invoice")
        })
        .await?;
    let reminder = utils
        .add_job(&JobSpec {
            payload: json!({ "customer_id": 42 }),
            ..JobSpec::new("send_reminder")
        })
        .await?;
    let legacy = utils.add_job(&JobSpec::new("legacy_report")).await?;

    // POST /jobs/complete
    handle_complete_jobs(&utils, &json!({ "job_ids": [invoice_a.id] })).await;

    // POST /jobs/permanently-fail
    handle_permanently_fail(
        &utils,
        &json!({ "job_ids": [invoice_b.id], "reason": "customer account closed" }),
    )
    .await;

    // POST /jobs/reschedule
    handle_reschedule(&utils, &json!({ "job_ids": [reminder.id], "priority": 10 })).await;

    // POST /workers/force-unlock (no worker actually holds this id here; shown for completeness)
    handle_force_unlock(&utils, &json!({ "worker_ids": ["stale-worker-1"] })).await;

    // Finish the legacy job so its task identifier becomes eligible for GC_TASK_IDENTIFIERS.
    handle_complete_jobs(&utils, &json!({ "job_ids": [legacy.id] })).await;

    // POST /cleanup — runs in the fixed safe order (permafailed jobs, then task identifiers,
    // then job queues) regardless of the list order given here, and keeps `send_invoice` and
    // `send_reminder` since this deployment still enqueues those tasks.
    handle_cleanup(
        &utils,
        &json!({
            "tasks": ["DELETE_PERMAFAILED_JOBS", "GC_TASK_IDENTIFIERS", "GC_JOB_QUEUES"],
            "keep": ["send_invoice", "send_reminder"],
        }),
    )
    .await;

    // A request that fails validation before ever touching the database.
    handle_complete_jobs(&utils, &json!({ "job_ids": [] })).await;

    Ok(())
}
