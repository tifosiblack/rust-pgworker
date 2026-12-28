# Benchmarks

rust-pgworker, at the version of this page, against graphile-worker 0.18.1, on the same machine and
the same PostgreSQL server. In short, **both process jobs at a similar speed, and rust-pgworker uses
less memory**:

- With default settings, rust-pgworker runs 77% to 88% as many jobs per second as graphile-worker.
- With batching (the [local queue](local-queue.md) and
  [batched completion](configuration.md#batched-completion)), it runs 5% more, and 13% more with
  four processes.
- A rust-pgworker process peaks at 6 to 9 MiB, against 95 to 112 MiB. With tasks written for
  Node.js, it is 56 to 58 MiB, Node.js included.
- An idle worker of either kind starts a new job in about 1.1 ms.

The jobs of this benchmark do nothing, so it measures only the overhead of the queue: 0.3 to 0.4 ms
per job, one job at a time. When tasks take tens of milliseconds or more, their own duration
dominates.

## Throughput

Median of 5 runs. "Batching" is a local queue of 500 jobs, with a refetch delay of 10 ms, and a
batch delay of 0 for completed jobs, as in graphile-worker's own `perfTest/`.
"4 × 10" is 4 processes with 10 concurrent jobs each.

| Scenario | Worker | Jobs/s | min–max | CPU per job (µs) | Peak memory (MiB) |
|---|---|---:|---:|---:|---:|
| 1 job at a time | graphile-worker | 3,242 | 3,127–3,312 | 148 | 95 |
| 1 job at a time | rust-pgworker, Rust tasks | 2,821 | 2,810–3,017 | 42 | 6 |
| 1 job at a time | rust-pgworker, Node.js tasks | 2,334 | 2,232–2,384 | 116 | 56 |
| 10 concurrent jobs | graphile-worker | 10,210 | 9,982–10,415 | 82 | 101 |
| 10 concurrent jobs | rust-pgworker, Rust tasks | 7,853 | 7,786–7,918 | 50 | 6 |
| 10 concurrent jobs | rust-pgworker, Node.js tasks | 6,596 | 6,547–6,615 | 101 | 57 |
| 24 concurrent jobs | graphile-worker | 10,490 | 10,137–10,682 | 80 | 107 |
| 24 concurrent jobs | rust-pgworker, Rust tasks | 9,277 | 9,206–9,313 | 39 | 7 |
| 24 concurrent jobs | rust-pgworker, Node.js tasks | 8,264 | 8,182–8,300 | 76 | 58 |
| 24, batching | graphile-worker | 77,637 | 75,598–77,831 | 11 | 112 |
| 24, batching | rust-pgworker, Rust tasks | 81,268 | 80,859–83,324 | 4 | 9 |
| 4 × 10, batching | graphile-worker | 146,684 | 143,943–149,781 | 11 | 442 |
| 4 × 10, batching | rust-pgworker, Rust tasks | 165,119 | 156,547–165,814 | 2 | 35 |

CPU time and memory are those of the worker processes, startup included, without PostgreSQL. The CLI,
which runs the Node.js tasks, has no option for batching.

## Latency

Time from just before the call to `add_job` to the start of the task, on an idle worker woken up by
`NOTIFY`. Median of 5 runs of 500 jobs each, added every 5 to 15 ms.

| Scenario | Worker | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---:|---:|---:|
| 10 concurrent jobs | graphile-worker | 1.12 | 1.49 | 1.69 |
| 10 concurrent jobs | rust-pgworker, Rust tasks | 1.15 | 1.55 | 2.00 |
| 10 concurrent jobs | rust-pgworker, Node.js tasks | 1.23 | 1.61 | 1.97 |
| 10, batching | graphile-worker | 1.15 | 1.53 | 1.72 |
| 10, batching | rust-pgworker, Rust tasks | 6.44 | 11.77 | 12.47 |

With batching, rust-pgworker waits out the refetch delay (here 10 ms, by default 1 s) after each
fetch that found nothing, even when a new job is announced.

## What makes the difference

Jobs per second of rust-pgworker 0.3.3, which had neither of the following, measured the same way:

| Rust tasks | 0.3.3 | Now |
|---|---:|---:|
| 1 job at a time | 1,385 | 2,821 |
| 10 concurrent jobs | 4,464 | 7,853 |
| 24 concurrent jobs | 5,258 | 9,277 |
| 24, batching | 16,558 | 81,268 |
| 4 × 10, batching | 19,451 | 165,119 |

- **Prepared statements**: the queries run for every job are prepared once per connection, instead
  of being parsed and planned again each time. They are prepared again every second, because
  PostgreSQL otherwise keeps a plan made for an empty queue, which is very slow after many jobs are
  added at once.
- **Batched completion**: with `complete_job_batch_delay`, one query removes up to 100 completed
  jobs.

## Method

- PostgreSQL 16.16 with its default configuration, Node.js 22.24, on a virtual machine with 4 CPUs
  shared by the server, the worker and the benchmark. Commits are fast there (well under 1 ms). A
  slower disk or a remote server lowers every number, and changes the ratios.
- Every job is in the queue before the worker starts. The time is measured from the start of the
  first job to the start of the last one, so it leaves out the startup of the worker.
- The workers take turns, so that a slow moment of the machine affects them all. Each run checks that
  as many jobs ran as were added.
- Neither worker logs its jobs. Both have a pool of one connection more than their concurrency.

Not measured: named queues, failing jobs, large payloads, and wake-ups by polling alone.

## Running it

With PostgreSQL started by `docker compose up -d`, or any other server without data to keep in
`CONFORMANCE_DATABASE_URL`:

```sh
docker compose exec postgres createdb -U postgres pgworker_conformance
cargo build --release -p pgworker-cli
cargo build --release -p pgworker --example bench_worker
cd conformance
npm install
PGWORKER_CLI_BIN=../target/release/pgworker npm run install-schema   # drops both schemas first
npm run benchmark   # about 7 minutes; `-- --runs 1 --scale 0.2` for a quick look
```

The CPU and memory columns need Linux.
