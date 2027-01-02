# rust-pgworker

[![CI](https://github.com/tifosiblack/rust-pgworker/actions/workflows/ci.yml/badge.svg)](https://github.com/tifosiblack/rust-pgworker/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/tifosiblack/rust-pgworker?include_prereleases&sort=semver)](https://github.com/tifosiblack/rust-pgworker/releases)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

rust-pgworker is a PostgreSQL-backed job queue for Rust: run background jobs (emails, PDFs,
webhooks, data roll-ups) outside the request/response cycle. It is a Rust reimplementation of
[graphile-worker](https://worker.graphile.org), reusing its database schema and SQL API so existing
triggers and application code that call `add_job` keep working, and pairs naturally with
[rustgraphile](https://github.com/tifosiblack/rustgraphile) (PostGraphile in Rust) or any other
Postgres-backed application.

- Jobs, named queues (serial execution per queue), priorities and scheduled (`run_at`) jobs.
- Exponential back-off on failure, job keys for replace/debounce/throttle/dedupe, and flags.
- Crontab-based recurring jobs with backfill, distributed-safe across multiple instances.
- `SKIP LOCKED` polling plus `LISTEN`/`NOTIFY` wake-ups; an optional local queue for high throughput.
- Administrative functions for building an ops UI: complete, permanently fail, reschedule, force
  unlock, and cleanup.
- Usable as a library (embed the worker in a Rust service) or as a standalone CLI binary.
- Tasks in Rust, or in [TypeScript](docs/typescript.md) with Node.js or Bun.

## Status

**Early development.** The database schema, SQL API and worker runtime described in this README are
the target, ported from graphile-worker feature-for-feature; see the milestones tracked internally
as this is built out. Until the first tagged release, expect large gaps between what's documented
and what runs — each crate under `crates/` currently compiles but most functions are stubs.

## Documentation

| document | for |
|---|---|
| [Quickstart](docs/quickstart.md) | running a worker against a database |
| [Configuration](docs/configuration.md) | CLI flags, config file, and library options |
| [Task executors](docs/tasks.md) | registering task handlers (and how this differs from graphile-worker) |
| [TypeScript tasks](docs/typescript.md) | writing tasks in TypeScript or JavaScript, with the npm package |
| [Recurring tasks (crontab)](docs/cron.md) | scheduling jobs on a cron-like schedule |
| [Job key](docs/job-key.md) | replacing, debouncing, throttling and deduplicating jobs |
| [Admin functions](docs/admin-functions.md) | building an operations UI |
| [Events](docs/events.md) | observing a running worker |
| [Local queue](docs/local-queue.md) | trading latency for throughput under load |
| [Forbidden flags](docs/forbidden-flags.md) | rate limiting and skipping jobs at runtime |
| [Error handling](docs/error-handling.md) | retries, back-off, shutdown, and stale locks |
| [Migrating from graphile-worker](docs/migration.md) | moving an existing deployment |
| [Deviations](docs/deviations.md) | measured differences from graphile-worker, with reasons |
| [Benchmarks](docs/benchmarks.md) | throughput, latency and memory compared with graphile-worker |
| [Docker](docs/docker.md) | building and running the container image |

## Quick start

```sh
docker compose up -d
export DATABASE_URL=postgres://postgres:postgres@localhost:55450/pgworker
cargo run -p pgworker-cli -- --schema-only
```

See the [quickstart](docs/quickstart.md) for registering a task and queueing a job, and
[`examples/`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples) for runnable programs
covering cron jobs, batching/debouncing, embedding in a web server, an admin dashboard, and rate
limiting.

## Install

- **npm.** `npm install @tifosiblack/pgworker`, to run [tasks written in TypeScript](docs/typescript.md).
- **Binaries.** Once releases start, download the archive for your platform from the
  [Releases](https://github.com/tifosiblack/rust-pgworker/releases) page. Linux (x86_64, arm64),
  macOS (Apple silicon, Intel) and Windows (x86_64) are published, each with a `.sha256` file.
- **Container.** `docker run --rm -e DATABASE_URL=postgres://... ghcr.io/tifosiblack/rust-pgworker`.
  See [docs/docker.md](docs/docker.md).
- **From source.** Requires Rust 1.101 or newer:

  ```sh
  cargo install --git https://github.com/tifosiblack/rust-pgworker pgworker-cli
  ```

## Development

```sh
docker compose up -d                        # fixture database on port 55450
export DATABASE_URL=postgres://postgres:postgres@localhost:55450/pgworker
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The documentation site is generated from this README and `docs/*.md`, published at
[tifosiblack.github.io/rust-pgworker](https://tifosiblack.github.io/rust-pgworker/) on every push
to `main`:

```sh
cd website && npm install && npm run build   # writes website/dist, fails on broken internal links
```

## Contributing

Bug reports, feature requests and pull requests are welcome. Read
[CONTRIBUTING.md](https://github.com/tifosiblack/rust-pgworker/blob/main/CONTRIBUTING.md) first. To
report a security issue, follow
[SECURITY.md](https://github.com/tifosiblack/rust-pgworker/blob/main/SECURITY.md) instead of
opening a public issue.

## License

rust-pgworker is dual-licensed under the
[MIT license](https://github.com/tifosiblack/rust-pgworker/blob/main/LICENSE-MIT) and the
[Apache License 2.0](https://github.com/tifosiblack/rust-pgworker/blob/main/LICENSE-APACHE), at
your option.
