# Benchmarks

> **Status**: no benchmark numbers yet — rust-pgworker is pre-M1 (see `PLAN.md`). This page will be
> filled in once the worker runtime (milestone M2) is functional enough to measure.

## Planned methodology

Mirroring rustgraphile's approach of benchmarking against the system it replaces:

- Throughput (jobs/second) at various concurrency levels, with and without the [local
  queue](local-queue.md), against the same Postgres instance and the same job payload sizes used by
  graphile-worker's own `perfTest/` suite.
- Memory and CPU usage of the worker process under sustained load.
- Latency from `add_job` to task start, for both polling-only and `LISTEN`/`NOTIFY`-driven wake-ups.
- A comparison table against graphile-worker under identical hardware and job mix.
