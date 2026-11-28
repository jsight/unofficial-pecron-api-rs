FROM rust:1.85-alpine3.21 AS builder

# Build vendored D-Bus C sources with baseline ARMv8.0 atomics. Rust's static
# musl link does not provide the GCC outline-atomic helpers emitted by Alpine.
ENV CFLAGS_aarch64_unknown_linux_musl="-mno-outline-atomics"

RUN apk add --no-cache build-base musl-dev
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY README.md ./README.md
COPY src ./src
RUN cargo build --release --locked --no-default-features --features ha-addon --bin pecron-addon

FROM ghcr.io/home-assistant/base:3.24

COPY --from=builder /build/target/release/pecron-addon /usr/local/bin/pecron-addon
COPY rootfs/ /
RUN chmod 0755 /etc/services.d/pecron/run

HEALTHCHECK --interval=60s --timeout=5s --start-period=120s --retries=3 \
  CMD ["/usr/local/bin/pecron-addon", "health"]
