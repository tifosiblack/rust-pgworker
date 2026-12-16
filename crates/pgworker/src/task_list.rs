//! Task registration, replacing graphile-worker's filesystem-based task directory loading.
//!
//! This is the main deliberate deviation from upstream noted in `PLAN.md` §8 and (once written)
//! `docs/deviations.md`: compiled Rust has no equivalent to dynamically `import()`-ing files from a
//! `tasks/` directory, so task handlers are registered by name at startup instead.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use serde_json::Value;

/// The signature every task handler must implement. `TODO(M4)`: replace `()` with a `JobHelpers`
/// type carrying a logger, the job row, and a database connection, matching upstream's `helpers`.
pub type TaskFn = Arc<
    dyn Fn(Value) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// A registry of task identifier -> handler, built before calling [`crate::run`].
#[derive(Clone, Default)]
pub struct TaskList {
    tasks: HashMap<String, TaskFn>,
}

impl TaskList {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a handler under `identifier`, matching graphile-worker's task-identifier naming
    /// rules (`/^[A-Za-z0-9_-]+(\/[A-Za-z0-9_-]+)*$/`, validated once M1 lands).
    pub fn task<F, Fut>(mut self, identifier: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        self.tasks.insert(
            identifier.into(),
            Arc::new(move |payload| Box::pin(handler(payload))),
        );
        self
    }

    pub fn get(&self, identifier: &str) -> Option<&TaskFn> {
        self.tasks.get(identifier)
    }

    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }
}

impl fmt::Debug for TaskList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskList")
            .field("identifiers", &self.tasks.keys().collect::<Vec<_>>())
            .finish()
    }
}
