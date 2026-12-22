# The zeta-bench image, for load tests inside a Kubernetes cluster
# (scripts/k8s-smoke.sh). Build from the repository root:
#   docker build -f deploy/bench.Dockerfile -t zeta-bench:dev .
# Without the FoundationDB target, which needs libfdb_c.
ARG RUST_VERSION=1.100.1
FROM rust:${RUST_VERSION}-bookworm AS build
RUN apt-get update -qq && apt-get install -y -qq protobuf-compiler >/dev/null
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release -p zeta-bench && cp target/release/zeta-bench /zeta-bench

# Distroless, as the server's image (deploy/Dockerfile).
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /zeta-bench /usr/local/bin/zeta-bench
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/zeta-bench"]
