# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    protobuf-compiler \
    cmake \
    clang \
    g++ \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Copy crate sources (build.rs compiles proto/cluster.proto; Cargo.toml declares benches)
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto ./proto
COPY benches ./benches
COPY src ./src

# Override .cargo/config.toml target-cpu=native so the binary is portable across cloud CPUs
ENV RUSTFLAGS="-C target-cpu=x86-64"
ENV CARGO_BUILD_JOBS=2
ENV OPENSSL_NO_VENDOR=1

RUN cargo build --release --bin miracledb \
    && strip /src/target/release/miracledb

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --home-dir /var/lib/miracledb --shell /usr/sbin/nologin miracledb \
    && mkdir -p /var/lib/miracledb/data /var/lib/miracledb/backups \
    && chown -R miracledb:miracledb /var/lib/miracledb

COPY --from=builder /src/target/release/miracledb /usr/local/bin/miracledb

USER miracledb
WORKDIR /var/lib/miracledb

ENV MIRACLEDB_ENV=production
ENV MIRACLEDB_PG_PORT=0
ENV PORT=8080
ENV RUST_LOG=info

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -sf "http://127.0.0.1:${PORT}/health" || exit 1

CMD ["sh", "-c", "mkdir -p data backups && exec miracledb start --port \"${PORT:-8080}\" --pg-port \"${MIRACLEDB_PG_PORT:-0}\""]
