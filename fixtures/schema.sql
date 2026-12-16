-- Fixture database for rust-pgworker's CI and local development.
--
-- This only creates an unrelated sample table used by example triggers; the pgworker schema
-- itself (migrations, jobs tables/views, SQL functions) is installed by `pgworker --schema-only`
-- / `run_migrations()`, not by this file. See PLAN.md milestone M1.

create table if not exists users (
    id bigserial primary key,
    email text not null unique,
    created_at timestamptz not null default now()
);
