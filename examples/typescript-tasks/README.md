# typescript-tasks

Tasks written in TypeScript, one of them scheduled by a crontab and adding a job of its own.

```sh
docker compose up -d        # from the root of the repository
export DATABASE_URL=postgres://postgres:postgres@localhost:55450/pgworker
cd examples/typescript-tasks
npm install
npm start
```

Queue a job yourself:

```sh
psql "$DATABASE_URL" -c "select pgworker.add_job('hello', '{\"name\": \"world\"}')"
```

See [TypeScript tasks](../../docs/typescript.md) for the details, including how to use Bun.
