// The job of the benchmark, which does nothing. Both graphile-worker (graphile-worker.mjs) and the
// pgworker CLI run this file. What it saw is written to BENCH_OUT when the process exits.
import { writeFileSync } from "node:fs";

const seen = { count: 0, first: 0, last: 0, latencies: [] };

export default async function bench({ addedAt }) {
  const now = performance.timeOrigin + performance.now();
  if (seen.count++ === 0) seen.first = now;
  seen.last = now;
  if (addedAt) seen.latencies.push(now - addedAt);
}

process.on("exit", () => {
  writeFileSync(`${process.env.BENCH_OUT}/${process.pid}.json`, JSON.stringify(seen));
});
