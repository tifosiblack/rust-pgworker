# Docker

A multi-stage `Dockerfile` builds a static musl binary and copies it into a minimal Alpine image
running as a non-root user.

## Build

```sh
docker build -t pgworker .
```

## Run

```sh
docker run --rm -e DATABASE_URL=postgres://... pgworker --schema-only
docker run --rm -e DATABASE_URL=postgres://... pgworker
```

## Published image

Each tagged release publishes `ghcr.io/tifosiblack/rust-pgworker:<version>` (and a `<major>.<minor>`
tag) via the release workflow; see `.github/workflows/release.yml`. Images are multi-arch
(`linux/amd64` and `linux/arm64`), so `docker pull`/`docker run` picks the right variant
automatically on both platforms.

The image has no JavaScript runtime. For [TypeScript tasks](typescript.md#in-production), build your
own from a Node.js or Bun image.

## Local development

`docker-compose.yml` starts a PostgreSQL 16 instance on port `55450` with `fixtures/schema.sql`
preloaded, used by `cargo test --workspace` and the examples.
