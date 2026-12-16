# Forbidden flags

Jobs can carry a `flags: Vec<String>` set when they are added (`JobSpec::flags`). A running
worker can be given `forbidden_flags`; any job whose flags intersect the forbidden set is skipped
(left for another poll, or another worker) rather than claimed.

`WorkerOptions::forbidden_flags` accepts a fixed list, set once:

```rust,no_run
use pgworker::{TaskList, WorkerOptions};
# let tasks = TaskList::new();
let options = WorkerOptions::new("postgres:///my_db", tasks)
    .forbidden_flags(vec!["maintenance-mode".to_string()]);
```

`WorkerOptions::forbidden_flags_fn` accepts an async closure instead, re-evaluated fresh before
every poll (and before every [local-queue](local-queue.md) refill) — matching upstream's
`forbiddenFlagsFn` — so flags can be forbidden or allowed again at runtime without restarting the
worker:

```rust,no_run
use std::sync::Arc;
use pgworker::{TaskList, WorkerOptions};
# let tasks = TaskList::new();
let options = WorkerOptions::new("postgres:///my_db", tasks).forbidden_flags_fn(Arc::new(|| {
    Box::pin(async { vec!["sms:rate-limited".to_string()] })
}));
```

Because the closure is called before every poll, it should resolve quickly — maintain a cache (a
shared counter, as below, or a value updated periodically) rather than computing it from scratch
on every call. This is the primitive behind rate limiting; see
[`examples/rate-limiting`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples/rate-limiting),
which gates an `"sms:rate-limited"` flag on a shared token bucket that refills over time.
