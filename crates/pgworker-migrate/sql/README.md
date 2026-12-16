# SQL migrations

Each file here will become one embedded migration (`pgworker-migrate`), applied in order and
recorded in `<schema>.migrations`. Ported from graphile-worker's `sql/000001.sql` .. `000020.sql`
during milestone M1 (see `PLAN.md`); kept empty during scaffolding (M0).
