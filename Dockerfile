# syntax=docker/dockerfile:1
ARG GAT_RUST_BUILDER=ghcr.io/jr200-labs/gat-rust-builder@sha256:e2e3eb2f0b384d31935cc9ace203464280ba8c7cb4fead455051792f60a974a8
ARG RUNTIME=gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
FROM ${GAT_RUST_BUILDER} AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release --bin gantry
RUN --network=none if env -i target/release/gantry > /tmp/startup 2>&1; then exit 1; fi && grep -F KUBERNETES_SERVICE_HOST /tmp/startup

FROM ${RUNTIME} AS runtime
COPY --from=build /src/target/release/gantry /usr/local/bin/gantry
USER 10001:10001
RUN --network=none ["/usr/local/bin/gantry", "--help"]
ENTRYPOINT ["/usr/local/bin/gantry"]
