# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --bin guaramq

FROM debian:bookworm-slim
RUN useradd --uid 10001 --create-home guaramq && mkdir -p /data && chown guaramq /data
COPY --from=build /src/target/release/guaramq /usr/local/bin/guaramq
USER guaramq
ENV GUARAMQ_DATA_DIR=/data
EXPOSE 5672 8080 9090
VOLUME ["/data"]
# RLIMIT_NOFILE must be raised by the runtime (see deploy/kubernetes).
ENTRYPOINT ["/usr/local/bin/guaramq"]
