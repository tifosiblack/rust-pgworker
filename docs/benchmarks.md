# Benchmarks

rust-pgworker 0.3.3 against graphile-worker 0.18.1, on the same machine and the same PostgreSQL
server. In short, **graphile-worker processes more jobs per second, and rust-pgworker uses less
memory**:

- With default settings, graphile-worker runs 2 to 2.3 times as many jobs per second.
- With batching (the [local queue](local-queue.md)), it runs 4.6 times as many, and 7.2 times as
  many with four processes.
- A rust-pgworker process peaks at 5 to 10 MiB, against 91 to 116 MiB. With tasks written for
  Node.js, it is 56 to 58 MiB, Node.js included.
- An idle worker starts a new job in about 2 ms with rust-pgworker and 1.3 ms with graphile-worker.

The jobs of this benchmark do nothing, so it measures only the overhead of the queue: 0.3 to 0.8 ms
per job, one job at a time. When tasks take tens of milliseconds or more, their own duration
dominates.

## Throughput

Median of 5 runs. "Batching" is a local queue of 500 jobs, with a refetch delay of 10 ms. For
graphile-worker, it also sets `completeJobBatchDelay: 0`, as its own `perfTest/` does.
"4 × 10" is 4 processes with 10 concurrent jobs each.

| Scenario | Worker | Jobs/s | min–max | CPU per job (µs) | Peak memory (MiB) |
|---|---|---:|---:|---:|---:|
| 1 job at a time | graphile-worker | 3,250 | 3,199–3,499 | 144 | 96 |
| 1 job at a time | rust-pgworker, Rust tasks | 1,385 | 1,338–1,422 | 46 | 5 |
| 1 job at a time | rust-pgworker, Node.js tasks | 1,220 | 1,195–1,247 | 134 | 56 |
| 10 concurrent jobs | graphile-worker | 10,148 | 9,742–10,740 | 80 | 91 |
| 10 concurrent jobs | rust-pgworker, Rust tasks | 4,464 | 4,428–4,479 | 61 | 6 |
| 10 concurrent jobs | rust-pgworker, Node.js tasks | 3,909 | 3,905–3,934 | 118 | 57 |
| 24 concurrent jobs | graphile-worker | 10,492 | 10,363–10,510 | 82 | 104 |
| 24 concurrent jobs | rust-pgworker, Rust tasks | 5,258 | 5,245–5,335 | 45 | 7 |
| 24 concurrent jobs | rust-pgworker, Node.js tasks | 4,849 | 4,786–4,992 | 85 | 58 |
| 24, batching | graphile-worker | 76,860 | 74,556–77,342 | 11 | 116 |
| 24, batching | rust-pgworker, Rust tasks | 16,558 | 16,397–16,583 | 19 | 10 |
| 4 × 10, batching | graphile-worker | 139,967 | 129,405–144,447 | 12 | 453 |
| 4 × 10, batching | rust-pgworker, Rust tasks | 19,451 | 17,843–19,575 | 22 | 36 |

CPU time and memory are those of the worker processes, startup included, without PostgreSQL. The CLI,
which runs the Node.js tasks, has no option for the local queue.

## Latency

Time from just before the call to `add_job` to the start of the task, on an idle worker woken up by
`NOTIFY`. Median of 5 runs of 500 jobs each, added every 5 to 15 ms.

| Scenario | Worker | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---:|---:|---:|
| 10 concurrent jobs | graphile-worker | 1.25 | 1.62 | 1.96 |
| 10 concurrent jobs | rust-pgworker, Rust tasks | 1.93 | 2.41 | 2.68 |
| 10 concurrent jobs | rust-pgworker, Node.js tasks | 2.08 | 2.48 | 2.72 |
| 10, batching | graphile-worker | 1.25 | 1.59 | 1.76 |
| 10, batching | rust-pgworker, Rust tasks | 6.72 | 12.34 | 12.75 |

With batching, rust-pgworker waits out the refetch delay (here 10 ms, by default 1 s) after each
fetch that found nothing, even when a new job is announced.

## Where the difference comes from

Turning features of graphile-worker off, one at a time, brings it close to rust-pgworker (jobs per
second, median of 3 runs):

| Worker | 1 job at a time | 10 concurrent jobs | 24, batching |
|---|---:|---:|---:|
| graphile-worker | 3,180 | 9,982 | 76,381 |
| … without prepared statements | 1,685 | 5,066 | 72,980 |
| … without batched completion | 3,214 | 10,145 | 25,555 |
| … without either | 1,657 | 5,088 | 21,752 |
| rust-pgworker, Rust tasks | 1,307 | 4,378 | 16,259 |

- **Prepared statements**: graphile-worker prepares its queries once per connection. rust-pgworker
  sends their text for each job, so PostgreSQL parses and plans them again every time. This accounts
  for most of the difference without batching.
- **Batched completion**: graphile-worker can delete many completed jobs with one query
  (`completeJobBatchDelay`). rust-pgworker always uses one query per job, even with the local queue.
  This accounts for most of the difference with batching.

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
