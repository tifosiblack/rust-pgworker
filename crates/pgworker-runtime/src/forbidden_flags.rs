//! Forbidden-flags configuration: either a static list, or an async closure re-evaluated before
//! every poll (and before every local-queue refill). Mirrors upstream's `forbiddenFlagsFn` option
//! (see `PLAN.md` §6), which exists alongside the simpler static `forbiddenFlags` list so an
//! application can, for example, pause a whole class of jobs at runtime without restarting the
//! worker.

use std::sync::Arc;

use crate::task::BoxFuture;

/// A closure returning the current set of forbidden flags, called fresh before every poll.
pub type ForbiddenFlagsFn = Arc<dyn Fn() -> BoxFuture<'static, Vec<String>> + Send + Sync>;

/// Either a fixed list of flags that are never claimable, or a closure re-evaluated every time
/// the worker is about to poll (or the local queue is about to refill).
#[derive(Clone)]
pub enum ForbiddenFlags {
    Static(Vec<String>),
    Dynamic(ForbiddenFlagsFn),
}

impl ForbiddenFlags {
    /// Resolves the current list of forbidden flags, invoking the closure for the [`Dynamic`]
    /// variant.
    ///
    /// [`Dynamic`]: ForbiddenFlags::Dynamic
    pub async fn resolve(&self) -> Vec<String> {
        match self {
            Self::Static(flags) => flags.clone(),
            Self::Dynamic(f) => f().await,
        }
    }
}

impl Default for ForbiddenFlags {
    fn default() -> Self {
        Self::Static(Vec::new())
    }
}

impl From<Vec<String>> for ForbiddenFlags {
    fn from(flags: Vec<String>) -> Self {
        Self::Static(flags)
    }
}

impl std::fmt::Debug for ForbiddenFlags {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Static(flags) => f.debug_tuple("Static").field(flags).finish(),
            Self::Dynamic(_) => f.write_str("Dynamic(..)"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn static_resolves_to_the_fixed_list() {
        let flags = ForbiddenFlags::Static(vec!["a".to_string(), "b".to_string()]);
        assert_eq!(
            flags.resolve().await,
            vec!["a".to_string(), "b".to_string()]
        );
    }

    #[tokio::test]
    async fn default_resolves_to_an_empty_list() {
        let flags = ForbiddenFlags::default();
        assert_eq!(flags.resolve().await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn dynamic_is_reevaluated_on_every_call() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        let flags: ForbiddenFlags = ForbiddenFlags::Dynamic(Arc::new(move || {
            let calls = Arc::clone(&calls_clone);
            Box::pin(async move {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    vec!["first".to_string()]
                } else {
                    vec!["second".to_string()]
                }
            })
        }));

        assert_eq!(flags.resolve().await, vec!["first".to_string()]);
        assert_eq!(flags.resolve().await, vec!["second".to_string()]);
    }

    #[test]
    fn from_vec_produces_static() {
        let flags: ForbiddenFlags = vec!["x".to_string()].into();
        assert!(matches!(flags, ForbiddenFlags::Static(v) if v == vec!["x".to_string()]));
    }
}
