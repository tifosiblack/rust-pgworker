//! Task registration: the Rust equivalent of graphile-worker's directory-based task loading (see
//! `PLAN.md` §8, which documents this as the primary deviation from upstream). A [`TaskList`] maps
//! task identifiers to async handler functions; `pgworker-runtime` only needs to know which
//! identifiers exist (to filter the polling query) and how to invoke them, so this type lives here
//! rather than in the `pgworker` library crate. The builder pattern below (`TaskList::new().task(...)`)
//! is the whole public surface for now; an ergonomic `#[pgworker::task]` attribute macro is a
//! possible future addition, not currently planned.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;

use futures_util::FutureExt;
use pgworker_types::Job;

/// A future returned by a task handler, boxed so [`TaskList`] can store handlers of different
/// concrete future types in one map.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The outcome of running a task. `Err` carries the message recorded as the job's `last_error`
/// and triggers the exponential back-off retry, matching upstream exactly: graphile-worker also
/// has no handler-side way to force a job to fail permanently without retrying (that's only
/// available from outside the handler, via `WorkerUtils::permanently_fail_jobs` in the `pgworker`
/// crate). A handler that panics is treated as if it had returned an `Err` with the panic message.
pub type TaskResult = Result<(), String>;

/// A boxed, cloneable task handler.
pub type TaskFn = Arc<dyn Fn(Job) -> BoxFuture<'static, TaskResult> + Send + Sync>;

/// A registry of task identifier -> handler, built with a small builder, e.g.:
///
/// ```
/// use pgworker_runtime::TaskList;
///
/// let tasks = TaskList::new().task("send_email", |job| async move {
///     println!("sending email for job {}", job.id);
///     Ok(())
/// });
/// ```
#[derive(Clone, Default)]
pub struct TaskList {
    tasks: HashMap<String, TaskFn>,
}

impl TaskList {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a handler under `identifier`, overwriting any previous handler for the same
    /// name.
    pub fn task<F, Fut>(mut self, identifier: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Job) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = TaskResult> + Send + 'static,
    {
        self.tasks.insert(
            identifier.into(),
            Arc::new(move |job| {
                // The handler can panic both while creating its future and while running it.
                match catch_unwind(AssertUnwindSafe(|| handler(job))) {
                    Ok(future) => {
                        Box::pin(AssertUnwindSafe(future).catch_unwind().map(|result| {
                            result.unwrap_or_else(|panic| Err(panic_message(&*panic)))
                        }))
                    }
                    Err(panic) => Box::pin(std::future::ready(Err(panic_message(&*panic)))),
                }
            }),
        );
        self
    }

    pub fn get(&self, identifier: &str) -> Option<&TaskFn> {
        self.tasks.get(identifier)
    }

    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// All registered identifiers, in no particular order; used to build the `task_id = any(..)`
    /// filter for the polling query (see [`pgworker_db::register_tasks`]).
    pub fn identifiers(&self) -> Vec<String> {
        self.tasks.keys().cloned().collect()
    }
}

/// Describes a caught panic, for the job's `last_error`.
fn panic_message(panic: &(dyn Any + Send)) -> String {
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown cause");
    format!("task handler panicked: {message}")
}

impl std::fmt::Debug for TaskList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskList")
            .field("identifiers", &self.identifiers())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;

    fn dummy_job(task_identifier: &str) -> Job {
        Job {
            id: 1,
            task_identifier: task_identifier.to_string(),
            payload: json!({}),
            queue_name: None,
            run_at: Utc::now(),
            attempts: 1,
            max_attempts: 25,
            last_error: None,
            created_at: Utc::now(),
            key: None,
            priority: 0,
            flags: None,
        }
    }

    #[tokio::test]
    async fn registers_and_invokes_handlers_by_identifier() {
        let tasks = TaskList::new()
            .task("a", |_job| async { Ok(()) })
            .task("b", |_job| async { Err("boom".to_string()) });

        assert!(tasks.get("a").is_some());
        assert!(tasks.get("b").is_some());
        assert!(tasks.get("missing").is_none());

        let result_a = (tasks.get("a").unwrap())(dummy_job("a")).await;
        assert_eq!(result_a, Ok(()));
        let result_b = (tasks.get("b").unwrap())(dummy_job("b")).await;
        assert_eq!(result_b, Err("boom".to_string()));
    }

    #[tokio::test]
    async fn a_panic_becomes_a_task_error() {
        let tasks = TaskList::new()
            .task("while_running", |job| async move {
                panic!("job {} is cursed", job.id)
            })
            .task("before_running", |job| {
                assert_eq!(job.id, 0, "no future yet");
                async { Ok(()) }
            })
            .task("not_a_string", |_job| async { std::panic::panic_any(42) });
        let run = async |name: &str| {
            (tasks.get(name).unwrap())(dummy_job(name))
                .await
                .unwrap_err()
        };

        assert_eq!(
            run("while_running").await,
            "task handler panicked: job 1 is cursed"
        );
        assert!(run("before_running").await.contains("no future yet"));
        assert_eq!(
            run("not_a_string").await,
            "task handler panicked: unknown cause"
        );
    }

    #[test]
    fn identifiers_lists_every_registered_task() {
        let tasks = TaskList::new()
            .task("a", |_job| async { Ok(()) })
            .task("b", |_job| async { Ok(()) });
        let mut ids = tasks.identifiers();
        ids.sort();
        assert_eq!(ids, vec!["a".to_string(), "b".to_string()]);
    }
}
