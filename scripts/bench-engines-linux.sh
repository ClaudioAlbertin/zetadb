#!/usr/bin/env bash
# The storage-engine comparison (bench/engines) on Linux, in a container:
# the Linux kernel's page cache, readahead and fsync, which macOS runs
# cannot show.
#
#   scripts/bench-engines-linux.sh <out.jsonl> [rounds] [engines] [configs]
#
# Builds engine-compare for Linux (target/linux-engines), then runs
# scripts/bench-engines.sh inside a container with MEM of memory (default
# 1g) and CPUS cpus (default 4), on a named volume on the VM's own disk.
# The memory limit caps the page cache as well, so data beyond the
# engines' own caches costs device reads, as in a pod with a memory
# limit. ENGINE_DIRECT is not used: Zeta has no O_DIRECT path, so RocksDB
# alone would skip the page cache. Under OrbStack the volume is still a
# file on macOS: device latency and fsync cost are the host's, so compare
# engines, not hosts. Every engine allocates with jemalloc: the Rust ones
# through engine-compare's global allocator (the server's, E-0106),
# RocksDB's C++ through the C library's malloc, which LD_PRELOAD points
# at the system's libjemalloc, as RocksDB is commonly deployed.
set -euo pipefail
cd "$(dirname "$0")/.."
out=${1:?usage: bench-engines-linux.sh <out.jsonl> [rounds] [engines] [configs]}
TOOLCHAIN=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
IMG="rust:${TOOLCHAIN}-bookworm"
VOL=zeta-engines-data

docker run --rm \
  -v "$PWD":/src -w /src \
  -v zeta-cargo-registry:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/src/target/linux-engines \
  "$IMG" \
  bash -c "command -v protoc >/dev/null || (apt-get update -qq && apt-get install -y -qq protobuf-compiler >/dev/null); \
           ldconfig -p | grep -q libclang || apt-get install -y -qq libclang-dev clang >/dev/null; \
           cargo build --release --manifest-path bench/engines/Cargo.toml"

docker volume create "$VOL" >/dev/null
docker run --rm --cpus "${CPUS:-4}" --memory "${MEM:-1g}" --memory-swap "${MEM:-1g}" \
  -v "$PWD":/src:ro -v "$PWD/bench-results":/out -v "$VOL":/data -w /src \
  -e ENGINE_BIN=/src/target/linux-engines/release/engine-compare \
  -e LABEL="${LABEL:-linux}" -e ROUND0="${ROUND0:-0}" \
  -e ENGINE_HOT=1 \
  "$IMG" \
  bash -c "(command -v python3 && ldconfig -p | grep -q libjemalloc) >/dev/null || (apt-get update -qq && apt-get install -y -qq python3 libjemalloc2 >/dev/null); \
           export LD_PRELOAD=\$(ldconfig -p | awk '/libjemalloc.so.2 /{print \$NF; exit}'); \
           scripts/bench-engines.sh /out/$(basename "$out") ${2:-1} ${3:-zeta,rocksdb,rocksdb-blob} ${4:-1000000:1024,4000000:128} /data"
