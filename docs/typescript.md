# TypeScript tasks

The `pgworker` CLI runs tasks written in TypeScript or JavaScript. The Rust binary does the queue
work (claiming jobs, retries, cron, shutdown) and hands each job to a Node.js or Bun process that
runs your code.

## Set up

```sh
npm install @tifosiblack/pgworker
```

This needs Node.js 22.18 or newer, or Bun. Binaries are available for Linux and macOS (x64, arm64)
and Windows (x64).

Each file of the `tasks` directory is a task, named after the file:

```ts
// tasks/send_email.ts
import type { Task } from "@tifosiblack/pgworker";

const task: Task<{ to: string }> = async ({ to }, { job, addJob }) => {
  console.log(`sending an email to ${to}, attempt ${job.attempts}`);
  await addJob("log_email", { to });
};

export default task;
```

Run the worker, then queue a job from SQL:

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/my_db
npx pgworker
```

```sql
SELECT pgworker.add_job('send_email', json_build_object('to', 'someone@example.com'));
```

A complete project is in
[`examples/typescript-tasks`](https://github.com/tifosiblack/rust-pgworker/tree/main/examples/typescript-tasks).

## The task directory

- `tasks` is used by default; choose another one with `--task-directory` or `task_directory` in the
  [config file](configuration.md).
- Files ending in `.ts`, `.mts`, `.cts`, `.js`, `.mjs` and `.cjs` are loaded, and each must export a
  function as its default export. Keep helper modules outside the directory.
- Subdirectories are part of the name: `tasks/billing/invoice.ts` is the task `billing/invoice`.
- Tasks are loaded once: restart the worker after a change.

## Writing a task

A task receives the payload of its job, and an object with:

- `job`: the job itself (`id`, `attempts`, `max_attempts`, `run_at`, `key`, ...);
- `addJob(identifier, payload, spec)`: queues another job. `spec` takes `queueName`, `runAt`,
  `maxAttempts`, `jobKey`, `jobKeyMode`, `priority` and `flags`.

The job succeeds when the function returns, or when the promise it returns resolves. If it throws,
the error is printed and stored in `last_error`, and the job is
[retried later](error-handling.md#task-failure).

The type given to `Task` is not checked at runtime. Validate payloads you do not control, for
example with [Zod](https://zod.dev).

Tasks have no built-in database access: open a pool in a module of your own and import it.

## Node.js or Bun

Tasks run on what started the worker: Node.js with `npx pgworker`, Bun with `bunx --bun pgworker`.
To choose explicitly, pass `--runtime node`, `--runtime bun` or the path of either, set `runtime` in
the config file, or set `PGWORKER_RUNTIME`.

Node.js [removes the types](https://nodejs.org/api/typescript.html) without compiling, so enums,
parameter properties, decorators and the `paths` of `tsconfig.json` do not work. For those, use Bun,
or load [tsx](https://tsx.hirok.io/): `NODE_OPTIONS="--import tsx" npx pgworker`. Neither checks the
types; run `tsc --noEmit` for that.

## Concurrency

`--jobs` sets how many jobs run at the same time. They share a single JavaScript thread, which suits
tasks that wait for a network or a database. A task computing for a long time holds up the others:
run several workers in that case.

If a task ends the process, by `process.exit` or an uncaught exception, every job running at that
moment fails and is retried later. The worker starts a new process for the next jobs.

## In production

Start the worker with `node_modules/.bin/pgworker` rather than `npx`, so that `SIGTERM` reaches it
directly and running jobs can finish. The published container image contains neither Node.js nor
Bun, so build yours from a Node.js or Bun image:

```dockerfile
FROM node:24-slim
WORKDIR /app
COPY package*.json ./
RUN npm ci --omit=dev
COPY . .
USER node
CMD ["node_modules/.bin/pgworker"]
```

The binary from the [releases](https://github.com/tifosiblack/rust-pgworker/releases) runs task
directories too, with `node` or `bun` from the `PATH`. The npm package then only provides the types.
