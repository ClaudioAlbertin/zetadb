#!/usr/bin/env bash
# Build Linux release binaries of zeta-server and zeta-bench inside Docker.
# Output: target/linux/release/{zeta-server,zeta-bench,libfdb_c.so}, for
# Docker's own platform. PLATFORM=linux/amd64 builds for x86 servers
# instead, into target/linux-amd64 (emulated on an Arm Mac, so slower).
# Copies without debug information, for uploading to remote servers, go
# to <output>/stripped; the code is the same, only smaller.
#
# zeta-bench's FoundationDB target links FoundationDB's C client library. We
# take it from the official server image of the version we benchmark, so
# client and server match exactly and nothing is downloaded from elsewhere.
# The cargo feature `fdb-7_4` of the `foundationdb` crate (workspace
# Cargo.toml) must match the major.minor of FDB_VERSION. The library is left
# next to the binaries; the benchmark containers load it from there.
set -euo pipefail
cd "$(dirname "$0")/.."
FDB_VERSION=${FDB_VERSION:-7.4.11}
TOOLCHAIN=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
PLATFORM=${PLATFORM:-}
OUT=target/linux${PLATFORM:+-${PLATFORM#linux/}}
# Always named: without it, Docker uses whatever platform it last pulled an
# image for, which after a build for remote servers is the wrong one.
PLAT=(--platform "${PLATFORM:-linux/$(docker version --format '{{.Server.Arch}}')}")

mkdir -p "$OUT/release"
if [[ ! -f $OUT/release/libfdb_c.so || "$(cat "$OUT/release/libfdb_c.version" 2>/dev/null)" != "$FDB_VERSION" ]]; then
  cid=$(docker create "${PLAT[@]}" "foundationdb/foundationdb:${FDB_VERSION}")
  docker cp "$cid:/usr/lib/libfdb_c.so" "$OUT/release/libfdb_c.so"
  docker rm "$cid" >/dev/null
  echo "$FDB_VERSION" > "$OUT/release/libfdb_c.version"
fi

docker run --rm "${PLAT[@]}" \
  -v "$PWD":/src -w /src \
  -v zeta-cargo-registry:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR="/src/$OUT" \
  -e FDB_CLIENT_LIB_PATH="/src/$OUT/release" \
  "rust:${TOOLCHAIN}-bookworm" \
  bash -c "command -v protoc >/dev/null || (apt-get update -qq && apt-get install -y -qq protobuf-compiler >/dev/null); \
           ldconfig -p | grep -q libclang || apt-get install -y -qq libclang-dev >/dev/null; \
           cargo build --release -p zeta-server -p zeta-bench --features zeta-bench/fdb && \
           mkdir -p '/src/$OUT/stripped' && \
           for b in zeta-server zeta-bench; do objcopy --strip-debug '/src/$OUT/release/'\$b '/src/$OUT/stripped/'\$b; done && \
           cp '/src/$OUT/release/libfdb_c.so' '/src/$OUT/stripped/'"
