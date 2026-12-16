# Benchmarks

> **Status**: no numbers yet. A fair comparison needs the same side-by-side setup used by the
> [conformance phase](https://github.com/tifosiblack/rust-pgworker/tree/main/conformance)
> (`PLAN.md` milestone M8), which installs real graphile-worker next to this project against the
> same Postgres instance — this page will be filled in once that harness exists and gains a
> throughput mode.

## Planned methodology

Mirroring rustgraphile's approach of benchmarking against the system it replaces:

- Throughput (jobs/second) at various concurrency levels, with and without the [local
  queue](local-queue.md), against the same Postgres instance and the same job payload sizes used by
  graphile-worker's own `perfTest/` suite.
- Memory and CPU usage of the worker process under sustained load.
- Latency from `add_job` to task start, for both polling-only and `LISTEN`/`NOTIFY`-driven wake-ups.
- A comparison table against graphile-worker under identical hardware and job mix.
