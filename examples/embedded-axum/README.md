# embedded-axum

Runs the worker pool inside an Axum web server, sharing a single Postgres pool between HTTP
handlers (which call `add_job`) and the worker loop.

Status: scaffolding only until `PLAN.md` milestone M4 lands.
