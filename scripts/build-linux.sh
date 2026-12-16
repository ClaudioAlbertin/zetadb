#!/usr/bin/env bash
# Build Linux release binaries of zeta-server and zeta-bench inside Docker.
# Output: target/linux/release/{zeta-server,zeta-bench}
set -euo pipefail
cd "$(dirname "$0")/.."
TOOLCHAIN=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
docker run --rm \
  -v "$PWD":/src -w /src \
  -v zeta-cargo-registry:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/src/target/linux \
  "rust:${TOOLCHAIN}-bookworm" \
  bash -c "command -v protoc >/dev/null || (apt-get update -qq && apt-get install -y -qq protobuf-compiler >/dev/null); \
           cargo build --release -p zeta-server -p zeta-bench"
