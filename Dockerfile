FROM rust:1.85-alpine3.21 AS builder

ARG TARGETARCH

RUN apk add --no-cache build-base dbus-dev musl-dev pkgconf
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY README.md ./README.md
COPY src ./src
RUN if [ "$TARGETARCH" = "arm64" ]; then \
      CFLAGS_aarch64_unknown_linux_musl="-mno-outline-atomics" cargo build --release --locked --no-default-features --features ha-addon --bin pecron-addon; \
    else \
      cargo build --release --locked --no-default-features --features ha-addon --bin pecron-addon; \
    fi

FROM ghcr.io/home-assistant/base:3.24

RUN apk add --no-cache dbus-libs
COPY --from=builder /build/target/release/pecron-addon /usr/local/bin/pecron-addon
COPY rootfs/ /
RUN chmod 0755 /etc/services.d/pecron/run

HEALTHCHECK --interval=60s --timeout=5s --start-period=120s --retries=3 \
  CMD ["/usr/local/bin/pecron-addon", "health"]
