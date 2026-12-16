#!/usr/bin/env bash
# Compare Zeta's storage engine with fjall and RocksDB on Linux, each in a
# container limited like a server node (2 CPUs, 2 GiB) on its own volume.
# Usage: scripts/bench-engines.sh [keys] [engines]
#   engines: comma-separated subset of zeta,fjall,rocksdb (default: all)
set -euo pipefail
cd "$(dirname "$0")/.."
KEYS=${1:-1000000}
ENGINES=${2:-zeta,fjall,rocksdb}
TOOLCHAIN=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
OUT=bench/engines/target/linux

docker run --rm \
  -v "$PWD":/src -w /src/bench/engines \
  -v zeta-cargo-registry:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/src/$OUT \
  "rust:${TOOLCHAIN}-bookworm" \
  bash -c "(command -v protoc >/dev/null && command -v clang >/dev/null) || \
             (apt-get update -qq && apt-get install -y -qq protobuf-compiler clang libclang-dev >/dev/null); \
           cargo build --release"

for e in ${ENGINES//,/ }; do
  docker volume rm -f zeta-engine-data >/dev/null 2>&1 || true
  docker run --rm --cpus 2 --memory 2g \
    -v zeta-engine-data:/data -v "$PWD/$OUT/release":/bin/ec:ro debian:bookworm-slim \
    env ${BENCH_ENV:-} /bin/ec/engine-compare "$e" "$KEYS" /data
done
docker volume rm -f zeta-engine-data >/dev/null 2>&1 || true
