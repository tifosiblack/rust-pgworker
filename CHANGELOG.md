# Changelog

All notable changes to rust-pgworker are documented here. Format loosely follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## Unreleased

## 0.6.0

### Changed

- **Breaking for library users**: the minimum supported Rust version is now 1.101 (previously 1.95).

## 0.5.0

### Changed

- **Breaking for library users**: the minimum supported Rust version is now 1.95 (previously 1.89).
- Dependencies are updated to their latest compatible versions.

## 0.4.1

### Fixed

- The GitHub release has its binaries again, including macOS arm64: 0.4.0 was published on npm and as
  a container image only, because GitHub had no arm64 macOS machine to build it. The worker itself is
  unchanged since 0.4.0.

## 0.4.0

### Added

- `complete_job_batch_delay` removes completed jobs in batches, like graphile-worker's
  `completeJobBatchDelay`. With the local queue, it multiplies the throughput of short tasks by
  about 5. See [Batched completion](docs/configuration.md#batched-completion) for the trade-off.

### Changed

- The worker processes 2.6 to 3.9 times as many jobs per second with default settings, and more than
  graphile-worker. It prepares its queries once per connection, and completes a job and claims the
  next one in a single transaction. See the [benchmarks](docs/benchmarks.md).
- **Breaking for library users**: `WorkerOptions` and `RuntimeOptions` have a new field,
  `complete_job_batch_delay`. Code that lists every field must add it (`None` keeps the current
  behaviour).

## 0.3.3

### Security

- The npm packages are published with trusted publishing: a short-lived credential, tied to the
  release workflow, replaces the long-lived token.

## 0.3.2

### Fixed

- The npm package is now `@tifosiblack/pgworker`. It was announced as `pgworker` in 0.3.0 but never
  published, because npm refused that name for being too similar to an existing package.

## 0.3.1

### Fixed

- The npm package `pgworker` could not be published with 0.3.0, because npm refused the name of its
  Windows package. That one is now `pgworker-windows-x64`.

## 0.3.0

### Added

- Tasks can be written in TypeScript or JavaScript: the CLI runs the files of a `tasks` directory
  with Node.js or Bun. See the
  [guide](https://tifosiblack.github.io/rust-pgworker/typescript.html), and the new
  `--task-directory` and `--runtime` options.
- The CLI is published on npm as `pgworker`, with the types for writing tasks.

### Changed

- `pgworker --cleanup GC_TASK_IDENTIFIERS` keeps the identifiers of the task directory, if there is
  one.

## 0.2.0

### Fixed

- `LISTEN` was never actually sent, so idle workers only discovered new jobs at the next
  `poll_interval` (up to 2 seconds by default). They now start within milliseconds.
- Stopping an idle worker with the local queue enabled no longer waits for each slot's
  `refetch_delay` in turn.
- A failed job no longer loses its payload: it was overwritten with `null`, so every retry ran
  without its data. Jobs that already failed keep the `null` payload they were given.
- A task handler that panics now fails its job, which is retried, instead of stopping the polling
  slot (or making `run_once` return an error) and leaving the job locked for 4 hours.
- Jobs still waiting in the local queue at shutdown are returned to the database, uncounted,
  instead of staying locked for 4 hours.
- `run` checks the crontab before starting anything. An invalid one used to return an error while
  leaving a worker pool running in the background.
- The CLI percent-encodes `PGUSER`, `PGPASSWORD` and `PGDATABASE`, so a password containing `@` or
  `/` works. If you had encoded these values yourself as a workaround, set the plain ones again.
- A `?fill=` duration too long to represent is rejected instead of overflowing, and a very long one
  no longer slows down startup.
- `Runner::wait` now shuts down gracefully on `SIGTERM` too, as documented. `docker stop` or a
  Kubernetes rollout used to leave running jobs locked for up to 4 hours. A second signal returns
  them to the queue at once instead of waiting for the graceful-shutdown timeout.

### Changed

- Claiming, completing, failing and returning a job, and `add_job`, each take one round trip per
  statement instead of up to three.
- A burst of notifications received while a slot is busy now costs one extra poll, not one each.
- With the local queue enabled, idle slots share an empty refill instead of each repeating it.
- Routine dependency maintenance: `tokio` 1.54→1.55, `thiserror` 2.0.21→2.0.24 and transitive
  crates in `Cargo.lock`, `marked` 18.4.2→18.4.4 (documentation site), and
  `docker/setup-qemu-action` 3→4 (release workflow).

### Documentation

- Clarified in `docs/deviations.md` that `--no-prepared-statements` (for PgBouncer
  transaction-pooling compatibility) is a deliberate, tracked gap rather than an oversight.

## 0.1.1

### Added

- Published container images are now multi-arch (`linux/amd64` + `linux/arm64`), built via
  QEMU-backed `buildx`; verified locally that both variants compile and run correctly.

### Changed

- Conformance suite's reference implementation bumped from `graphile-worker` 0.16.6 to 0.18.1;
  all 7 conformance checks re-verified passing against the newer version.
- Routine dependency maintenance: `deadpool-postgres` 0.14→0.15, `toml` 0.8→1.2, and several
  GitHub Actions bumped (`download-artifact`, `configure-pages`, `deploy-pages`,
  `upload-pages-artifact`); all re-verified against `cargo fmt`/`clippy`/`test` before merging.

## 0.1.0

The first tagged release: a complete Rust reimplementation of
[graphile-worker](https://worker.graphile.org) 0.16, conformance-tested against the real
JavaScript implementation (see `conformance/`).

### Added

- **Schema & core SQL** (`pgworker-migrate`, `pgworker-db`): 3 consolidated migrations producing a
  schema identical to upstream's (modulo the documented `pgworker` vs. `graphile_worker` name);
  `add_job`/`add_jobs`/`remove_job` SQL functions with full `job_key_mode` support
  (`replace`/`preserve_run_at`/`unsafe_dedupe`), including array-payload merging.
- **Worker runtime** (`pgworker-runtime`): `SKIP LOCKED` polling, `LISTEN`/`NOTIFY` wake-ups,
  exponential back-off (`exp(least(attempt, 10))` seconds), graceful and forceful shutdown, a
  stale-lock sweep for crashed workers, an optional local queue for high-throughput batched
  claiming, and `ForbiddenFlags` (static or dynamic) for runtime job filtering.
- **Cron** (`pgworker-cron`): crontab parsing, scheduling with backfill, and duplicate-identifier
  validation; distributed-safe across multiple running instances.
- **Library API & CLI** (`pgworker`, `pgworker-cli`): `run`/`run_once`/`run_migrations`,
  `WorkerUtils` (`add_job`, `complete_jobs`, `permanently_fail_jobs`, `reschedule_jobs`,
  `force_unlock_workers`, `cleanup`, `migrate`), task registration via `TaskList`, an events
  channel (`WorkerEvent`) for observability, and a CLI binary with flags and a TOML config file.
- **Admin functions & cleanup**: `complete_jobs`/`permanently_fail_jobs`/`reschedule_jobs`/
  `force_unlock_workers` SQL functions, plus the 3-statement cleanup routine (permanently-failed
  jobs, orphaned task identifiers, orphaned job queues) ported from upstream's raw SQL.
- **Documentation site** (`website/`): a generated static site from this README and `docs/*.md`
  (quickstart, configuration, tasks, cron, job-key, admin-functions, events, local-queue,
  forbidden-flags, error-handling, migration-from-graphile-worker, deviations, benchmarks, docker),
  published to GitHub Pages on every push to `main`.
- **Examples**: `hello-task` (minimal), `cron-digest` (recurring jobs), `batch-debounce`
  (job-key array-payload merging), `embedded-axum` (library usage inside a web server),
  `admin-dashboard` (`WorkerUtils`-backed ops API), and `rate-limiting` (forbidden flags); all use
  [`zod-rs`](https://crates.io/crates/zod-rs) to validate task payloads.
- **Conformance harness** (`conformance/`): installs real graphile-worker and rust-pgworker's
  schemas side by side and diffs schema, behaviour, cron scheduling, back-off, admin functions,
  cleanup, and concurrent job claiming; runs on a daily schedule and on every tag push.
- **Packaging & releases**: tagging `vX.Y.Z` builds binaries for Linux (x86_64/aarch64), macOS
  (x86_64/aarch64) and Windows (x86_64) with checksums, builds and pushes a
  `ghcr.io/tifosiblack/rust-pgworker` container image, and cuts a GitHub release from this
  changelog.
- 17 measured, deliberate deviations from upstream graphile-worker are documented in
  `docs/deviations.md`; everything else matches upstream exactly, verified by the conformance
  harness.

### Project

- Minimum supported Rust version: 1.89.
