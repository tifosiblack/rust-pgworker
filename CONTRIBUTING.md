# Contributing to rust-pgworker

Thanks for taking the time to contribute. This guide covers how to build, test and send a change.

## Set up

You need a stable Rust toolchain (pinned in `rust-toolchain.toml`) and Docker for the fixture
database. Node.js 24 is needed only for the documentation site.

```sh
docker compose up -d                        # PostgreSQL 16 with fixtures/schema.sql on port 55450
export DATABASE_URL=postgres://postgres:postgres@localhost:55450/pgworker
cargo test --workspace
```

## Before you open a pull request

CI runs these checks, so run them locally first:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The TypeScript tasks have their own tests, which need `DATABASE_URL`, `psql`, Node.js 22.18 or newer
and Bun:

```sh
cargo build -p pgworker-cli
cd packages/pgworker && npm ci && npm run typecheck && npm test
```

One more check applies when you touch `README.md`, `docs/`, or `website/`:

```sh
cd website && npm install && npm run build   # fails on broken internal links
```

## Behaviour and compatibility

rust-pgworker targets graphile-worker's database schema, SQL API and runtime behaviour. If a change
departs from graphile-worker, record it in `docs/deviations.md` with the reason. Add a regression
test for each bug fix, preferably next to the existing test that covers the same area.

## Changelog

Add a line under **Unreleased** in `CHANGELOG.md` for any user-visible change. Mark breaking changes
for library users explicitly, as the existing entries do.

## Releases

Maintainers release from GitHub: **Actions > Create release > Run workflow**, on `main`. The workflow

1. checks that CI passed on the last commit of `main`;
2. picks the version from the headings under *Unreleased* in `CHANGELOG.md`: a patch if there are
   only *Fixed*, *Security* and *Documentation* entries, otherwise a minor (a major for a *Breaking*
   entry, from 1.0.0 on). Choose a bump or type a version to override it;
3. moves those entries under the new version, bumps the crates, and pushes the commit and the tag
   `vX.Y.Z`;
4. starts the workflows that publish the binaries, the container image, the GitHub release and the
   npm packages, and that run the conformance suite.

Tick *dry run* to see only the version and the notes. If a workflow does not start, run *Release*,
*Release npm packages* or *Conformance* by hand on the tag.

Publishing to npm uses [trusted publishing](https://docs.npmjs.com/trusted-publishers), not a token:
in its settings on npmjs.com, each package trusts the workflow `release-npm.yml` of this repository.
A new package has to be published by hand once before it can be set up the same way.

To release by hand, run `node scripts/release.mjs [auto|patch|minor|major|X.Y.Z]`, commit the result,
and push a matching `vX.Y.Z` tag.

## Reporting security issues

Do not open a public issue. See
[SECURITY.md](https://github.com/tifosiblack/rust-pgworker/blob/main/SECURITY.md).

## License

By contributing you agree that your contribution is licensed under the MIT and Apache-2.0 licenses
of this project, as described in
[LICENSE-MIT](https://github.com/tifosiblack/rust-pgworker/blob/main/LICENSE-MIT) and
[LICENSE-APACHE](https://github.com/tifosiblack/rust-pgworker/blob/main/LICENSE-APACHE).
