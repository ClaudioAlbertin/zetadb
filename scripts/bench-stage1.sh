#!/usr/bin/env bash
# Stage 1 baseline: single-node Zeta vs single-node Postgres, both in Linux
# containers with the same CPU and memory limits, same driver, same data.
# Both commit durably before acknowledging (Postgres: synchronous_commit=on).
#
# Usage: scripts/bench-stage1.sh [duration_s] [records] [concurrency]
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION=${1:-30}
RECORDS=${2:-200000}
CONCURRENCY=${3:-64}
CPUS=4
MEM=4g
NET=zeta-bench
OUT="bench-results/stage1-$(date +%Y%m%d-%H%M%S).jsonl"
BIN="$PWD/target/linux/release"

scripts/build-linux.sh

cleanup() { docker rm -f zeta-srv zeta-pg >/dev/null 2>&1 || true; docker volume rm -f zeta-srv-data zeta-pg-data >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
docker network create $NET >/dev/null 2>&1 || true

run_bench() { # target, extra args...
  local target=$1; shift
  docker run --rm --network $NET --cpus 4 -v "$BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    debian:bookworm-slim /bin/zeta/zeta-bench --target "$target" --records "$RECORDS" \
    --duration "$DURATION" --warmup 5 --concurrency "$CONCURRENCY" --out "/out/$(basename "$OUT")" --label stage1 "$@"
}

echo "== Zeta"
docker run -d --name zeta-srv --network $NET --cpus $CPUS --memory $MEM -v zeta-srv-data:/data -v "$BIN":/bin/zeta:ro \
  debian:bookworm-slim /bin/zeta/zeta-server --listen 0.0.0.0:7400 --data /data/zeta.redb --cache-mb 1024 >/dev/null
sleep 2
run_bench zeta --addr "$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' zeta-srv):7400"
docker rm -f zeta-srv >/dev/null

echo "== Postgres"
docker run -d --name zeta-pg --network $NET --cpus $CPUS --memory $MEM -v zeta-pg-data:/var/lib/postgresql/data \
  -e POSTGRES_PASSWORD=postgres postgres:17 -c shared_buffers=1GB -c max_connections=300 -c synchronous_commit=on >/dev/null
for i in $(seq 1 60); do docker exec zeta-pg pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
sleep 2
run_bench postgres --pg "host=zeta-pg user=postgres password=postgres dbname=postgres"

echo "results: $OUT"
