# The zeta-server image, with the zeta command. Build from the repository root:
#   docker build -f deploy/Dockerfile -t zeta:dev .
ARG RUST_VERSION=1.100.1
FROM rust:${RUST_VERSION}-bookworm AS build
RUN apt-get update -qq && apt-get install -y -qq protobuf-compiler >/dev/null
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release -p zeta-server -p zeta-cli \
    && cp target/release/zeta-server target/release/zeta / \
    && mkdir /data

# Distroless: glibc, libgcc, CA certificates and time zones, the only
# things the binaries need from the system; no shell or package manager.
# Its glibc is Debian 12's, as in the build stage. `kubectl debug` gives
# a shell beside the container when one is needed.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /zeta-server /usr/local/bin/zeta-server
# The zeta command, so `kubectl exec <pod> -- zeta nodes` works.
COPY --from=build /zeta /usr/local/bin/zeta
COPY --from=build --chown=65532:65532 /data /data
# Not root (the image's nonroot user); the chart's fsGroup makes the data
# volume writable.
USER 65532:65532
# Clients and peers; the admin endpoint (health, readiness, metrics).
EXPOSE 7400 8400
ENTRYPOINT ["/usr/local/bin/zeta-server"]
CMD ["--listen", "0.0.0.0:7400", "--data", "/data"]
