# Benchmarks

rust-pgworker, at the version of this page, against graphile-worker 0.18.1, on the same machine and
the same PostgreSQL server. In short, **rust-pgworker processes more jobs per second, and uses less
memory**:

- With default settings and tasks in Rust, it runs 22% to 51% more jobs per second than
  graphile-worker. With tasks written for Node.js, it is between 2% less and 15% more.
- With batching (the [local queue](local-queue.md) and
  [batched completion](configuration.md#batched-completion)), it runs 7% more, and 11% more with
  four processes.
- A rust-pgworker process peaks at 6 to 9 MiB, against 91 to 112 MiB. With tasks written for
  Node.js, it is 55 to 58 MiB, Node.js included.
- An idle worker of either kind starts a new job in about 1.1 ms.

The jobs of this benchmark do nothing, so it measures only the overhead of the queue: 0.2 to 0.3 ms
per job, one job at a time. When tasks take tens of milliseconds or more, their own duration
dominates.

## Throughput

Median of 5 runs. "Batching" is a local queue of 500 jobs, with a refetch delay of 10 ms, and a
batch delay of 0 for completed jobs, as in graphile-worker's own `perfTest/`.
"4 × 10" is 4 processes with 10 concurrent jobs each.

| Scenario | Worker | Jobs/s | min–max | CPU per job (µs) | Peak memory (MiB) |
|---|---|---:|---:|---:|---:|
| 1 job at a time | graphile-worker | 3,569 | 3,458–3,613 | 140 | 91 |
| 1 job at a time | rust-pgworker, Rust tasks | 5,395 | 5,149–5,529 | 42 | 6 |
| 1 job at a time | rust-pgworker, Node.js tasks | 3,847 | 3,581–3,893 | 112 | 55 |
| 10 concurrent jobs | graphile-worker | 10,783 | 10,451–11,114 | 78 | 102 |
| 10 concurrent jobs | rust-pgworker, Rust tasks | 13,114 | 12,962–13,283 | 40 | 6 |
| 10 concurrent jobs | rust-pgworker, Node.js tasks | 10,550 | 10,311–10,694 | 81 | 57 |
| 24 concurrent jobs | graphile-worker | 10,783 | 10,675–10,995 | 78 | 100 |
| 24 concurrent jobs | rust-pgworker, Rust tasks | 13,835 | 13,641–13,998 | 32 | 7 |
| 24 concurrent jobs | rust-pgworker, Node.js tasks | 12,410 | 12,127–12,592 | 64 | 58 |
| 24, batching | graphile-worker | 78,442 | 77,400–79,431 | 10 | 112 |
| 24, batching | rust-pgworker, Rust tasks | 83,908 | 83,529–84,610 | 4 | 9 |
| 4 × 10, batching | graphile-worker | 149,885 | 148,425–151,809 | 10 | 447 |
| 4 × 10, batching | rust-pgworker, Rust tasks | 166,578 | 161,216–170,332 | 2 | 35 |

CPU time and memory are those of the worker processes, startup included, without PostgreSQL. The CLI,
which runs the Node.js tasks, has no option for batching.

## Latency

Time from just before the call to `add_job` to the start of the task, on an idle worker woken up by
`NOTIFY`. Median of 5 runs of 500 jobs each, added every 5 to 15 ms.

| Scenario | Worker | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---:|---:|---:|
| 10 concurrent jobs | graphile-worker | 1.11 | 1.44 | 1.74 |
| 10 concurrent jobs | rust-pgworker, Rust tasks | 1.11 | 1.50 | 1.88 |
| 10 concurrent jobs | rust-pgworker, Node.js tasks | 1.28 | 1.62 | 2.01 |
| 10, batching | graphile-worker | 1.13 | 1.41 | 1.74 |
| 10, batching | rust-pgworker, Rust tasks | 6.27 | 11.77 | 12.30 |

With batching, rust-pgworker waits out the refetch delay (here 10 ms, by default 1 s) after each
fetch that found nothing, even when a new job is announced.

## What makes the difference

Jobs per second of rust-pgworker 0.3.3, which had none of the following, measured the same way:

| Rust tasks | 0.3.3 | Now |
|---|---:|---:|
| 1 job at a time | 1,385 | 5,395 |
| 10 concurrent jobs | 4,464 | 13,114 |
| 24 concurrent jobs | 5,258 | 13,835 |
| 24, batching | 16,558 | 83,908 |
| 4 × 10, batching | 19,451 | 166,578 |

- **Prepared statements**: the queries run for every job are prepared once per connection, instead
  of being parsed and planned again each time. They are prepared again every second, because
  PostgreSQL otherwise keeps a plan made for an empty queue, which is very slow after many jobs are
  added at once.
- **One transaction per job**: completing a job and claiming the next one are done together, so
  PostgreSQL writes to disk once instead of twice. See [Deviations](deviations.md) for when they are
  not.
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
