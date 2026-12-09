FROM rust:1-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY benches ./benches

ARG CARGO_FLAGS=""
RUN cargo build --release ${CARGO_FLAGS}

FROM debian:bookworm-slim

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates; \
    rm -rf /var/lib/apt/lists/*; \
    useradd --system --create-home --uid 10001 kvns

COPY --from=builder /app/target/release/kvns /usr/local/bin/kvns

RUN mkdir -p /data && chown -R kvns:kvns /data

USER kvns

ENV KVNS_HOST=0.0.0.0 \
    KVNS_PORT=6480 \
    KVNS_METRICS_HOST=0.0.0.0 \
    KVNS_METRICS_PORT=9090 \
    KVNS_DATA_DIR=/data/kvns \
    _RJEM_MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0

EXPOSE 6480 7480 9090

VOLUME ["/data"]

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 CMD ["kvns", "--healthcheck"]

ENTRYPOINT ["kvns"]
