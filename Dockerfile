# Build stage: compiles a static musl binary with the pinned toolchain.
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p pgworker-cli

# Runtime stage: the binary and nothing else.
FROM alpine:3
COPY --from=build /src/target/release/pgworker /usr/local/bin/pgworker
USER nobody
ENTRYPOINT ["pgworker"]
