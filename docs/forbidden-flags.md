# Forbidden flags

Jobs can carry a `flags: Vec<String>` set when they are added. A running worker can be given a
`forbidden_flags` function; any job whose flags intersect the forbidden set is skipped (left for
another worker, or for later) rather than claimed.

```rust,no_run
use pgworker::WorkerOptions;
# let tasks = pgworker::TaskList::new();
let mut options = WorkerOptions::new("postgres:///my_db", tasks);
// options.forbidden_flags = Some(Box::new(|| async { vec!["sms:rate-limited".to_string()] }));
```

`forbidden_flags` is re-evaluated on each poll, so it should resolve quickly — maintain a cache
updated periodically (e.g. once a second) rather than computing it fresh every call. This is the
primitive behind rate limiting; see
[`examples/rate-limiting`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples/rate-limiting).

> **Status**: tracked in `PLAN.md` milestone M5; `forbidden_flags` is not yet a real field on
> `WorkerOptions`.
