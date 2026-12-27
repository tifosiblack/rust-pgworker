# @tifosiblack/pgworker

A PostgreSQL job queue: a Rust engine running tasks written in TypeScript or JavaScript, with
Node.js (22.18 or newer) or Bun. It uses the database schema and SQL API of
[graphile-worker](https://worker.graphile.org).

```sh
npm install @tifosiblack/pgworker
```

```ts
// tasks/send_email.ts
import type { Task } from "@tifosiblack/pgworker";

const task: Task<{ to: string }> = async ({ to }) => {
  console.log(`sending an email to ${to}`);
};

export default task;
```

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/my_db
npx pgworker            # or: bunx --bun pgworker
```

```sql
SELECT pgworker.add_job('send_email', json_build_object('to', 'someone@example.com'));
```

See the [guide](https://tifosiblack.github.io/rust-pgworker/typescript.html), and
[rust-pgworker](https://github.com/tifosiblack/rust-pgworker) for the source.
