//! rust-pgworker example: a small HTTP API over the admin functions (`WorkerUtils` equivalent).
//!
//! Full behaviour lands with milestone M6 (admin functions); see `PLAN.md` §8.

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // TODO(M6): expose complete_jobs/permanently_fail_jobs/reschedule_jobs/force_unlock_workers/
    // cleanup over a small HTTP API, e.g. with axum, backed by a `WorkerUtils`-equivalent handle.
    println!("admin-dashboard example scaffolded; see PLAN.md milestone M6 to make this runnable");
    Ok(())
}
