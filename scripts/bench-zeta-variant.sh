#!/usr/bin/env bash
# Benchmark one Zeta server configuration in a container (for experiments).
# Usage: scripts/bench-zeta-variant.sh "<server flags>" "<bench flags>"
set -euo pipefail
cd "$(dirname "$0")/.."
BIN="$PWD/target/linux/release"; NET=zeta-bench
docker network create $NET >/dev/null 2>&1 || true
docker rm -f zeta-srv >/dev/null 2>&1 || true; docker volume rm -f zeta-srv-data >/dev/null 2>&1 || true
trap 'docker rm -f zeta-srv >/dev/null 2>&1; docker volume rm -f zeta-srv-data >/dev/null 2>&1' EXIT
docker run -d --name zeta-srv --network $NET --cpus 4 --memory 4g -v zeta-srv-data:/data -v "$BIN":/bin/zeta:ro \
  debian:bookworm-slim /bin/zeta/zeta-server --listen 0.0.0.0:7400 --data /data/zeta.redb --cache-mb 1024 $1 >/dev/null
sleep 2
ADDR="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' zeta-srv):7400"
docker run --rm --network $NET --cpus 4 -v "$BIN":/bin/zeta:ro debian:bookworm-slim /bin/zeta/zeta-bench --target zeta --addr "$ADDR" $2
