// The graphile-worker side of ../benchmark.mjs, which starts it: runs jobs until it gets SIGTERM.
import { Logger, run } from "graphile-worker";

import bench from "./tasks/bench.mjs";

const concurrentJobs = Number(process.env.BENCH_CONCURRENCY ?? 1);
const size = Number(process.env.BENCH_LOCAL_QUEUE ?? 0);

const runner = await run({
  taskList: { bench },
  noHandleSignals: true,
  preset: {
    worker: {
      connectionString: process.env.DATABASE_URL,
      concurrentJobs,
      maxPoolSize: concurrentJobs + 1,
      // rust-pgworker logs nothing per job, so neither does graphile-worker here.
      logger: new Logger(() => (level, message) => {
        if (level === "error" || level === "warning") console.error(message);
      }),
      // The settings of graphile-worker's own perfTest/graphile.config.js.
      ...(size && {
        localQueue: { size, refetchDelay: { durationMs: 10 } },
        completeJobBatchDelay: 0,
        failJobBatchDelay: 0,
      }),
    },
  },
});

process.once("SIGTERM", async () => {
  await runner.stop();
  process.exit(0);
});
