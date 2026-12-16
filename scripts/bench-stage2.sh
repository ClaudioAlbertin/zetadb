#!/usr/bin/env bash
# Stage 2 benchmark: Zeta as a 1-node and a 3-node Raft group against
# Postgres, Redis and SQLite, all in Linux containers with the same per-node
# CPU and memory limits, the same driver and the same data. Every system
# acknowledges a write only once it is durable: Postgres synchronous_commit=on,
# Redis appendfsync always, SQLite WAL with synchronous=FULL. SQLite runs in
# process, inside the load generator's container (4 CPUs). TiKV (one store,
# plus PD on 1 CPU) syncs its Raft log on every write by default and is driven
# through its transactional API, as TiDB uses it.
#
# Caveat: all containers share one host disk, so the 3 Zeta nodes' fsyncs
# contend with each other in a way they would not on 3 machines.
#
# Usage: scripts/bench-stage2.sh [duration_s] [records] [concurrency] [targets]
#   targets: comma-separated subset of zeta1,zeta3,zeta1lsm,zeta3lsm,
#            postgres,redis,sqlite,tikv (default: all but the *lsm ones,
#            which run Zeta on its experimental LSM engine, E-0042)
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION=${1:-20}
RECORDS=${2:-200000}
CONCURRENCY=${3:-64}
TARGETS=${4:-zeta1,zeta3,postgres,redis,sqlite,tikv}
CPUS=2
MEM=2g
NET=zeta-bench
OUT="bench-results/stage2-$(date +%Y%m%d-%H%M%S).jsonl"
BIN="$PWD/target/linux/release"
IMG=debian:bookworm-slim

scripts/build-linux.sh

NODES="zeta-n1 zeta-n2 zeta-n3 zeta-pg zeta-redis zeta-sqlite zeta-pd zeta-tikv"
cleanup() {
  docker rm -f $NODES >/dev/null 2>&1 || true
  for n in $NODES; do docker volume rm -f "$n-data" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT
cleanup
docker network create $NET >/dev/null 2>&1 || true

run_bench() { # target, label, extra args...
  local target=$1 label=$2; shift 2
  docker run --rm --network $NET --cpus 4 -v "$BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    -v zeta-sqlite-data:/sqlite $IMG \
    /bin/zeta/zeta-bench --target "$target" --records "$RECORDS" --duration "$DURATION" --warmup 5 \
    --concurrency "$CONCURRENCY" --out "/out/$(basename "$OUT")" --label "$label" "$@"
}

start_zeta() { # n: number of nodes, extra server args...
  local n=$1 peers=""; shift
  for i in $(seq 1 "$n"); do peers="$peers${peers:+,}$i=zeta-n$i:7400"; done
  for i in $(seq 1 "$n"); do
    docker run -d --name "zeta-n$i" --network $NET --cpus $CPUS --memory $MEM \
      -v "zeta-n$i-data":/data -v "$BIN":/bin/zeta:ro $IMG \
      /bin/zeta/zeta-server --listen 0.0.0.0:7400 --data /data --id "$i" --peers "$peers" --cache-mb 1024 "$@" >/dev/null
  done
  sleep 3
}

stop_zeta() {
  docker rm -f zeta-n1 zeta-n2 zeta-n3 >/dev/null 2>&1 || true
  for i in 1 2 3; do docker volume rm -f "zeta-n$i-data" >/dev/null 2>&1 || true; done
}

if [[ ",$TARGETS," == *",zeta1,"* ]]; then
  echo "== Zeta, 1 node"
  start_zeta 1
  run_bench zeta zeta-1node --addr zeta-n1:7400
  stop_zeta
fi

if [[ ",$TARGETS," == *",zeta3,"* ]]; then
  echo "== Zeta, 3 nodes"
  start_zeta 3
  run_bench zeta zeta-3node --addr zeta-n1:7400,zeta-n2:7400,zeta-n3:7400
  stop_zeta
fi

if [[ ",$TARGETS," == *",zeta1lsm,"* ]]; then
  echo "== Zeta, 1 node, LSM engine"
  start_zeta 1 --engine lsm
  run_bench zeta zeta-1node-lsm --addr zeta-n1:7400
  stop_zeta
fi

if [[ ",$TARGETS," == *",zeta3lsm,"* ]]; then
  echo "== Zeta, 3 nodes, LSM engine"
  start_zeta 3 --engine lsm
  run_bench zeta zeta-3node-lsm --addr zeta-n1:7400,zeta-n2:7400,zeta-n3:7400
  stop_zeta
fi

if [[ ",$TARGETS," == *",postgres,"* ]]; then
  echo "== Postgres, 1 node"
  docker run -d --name zeta-pg --network $NET --cpus $CPUS --memory $MEM -v zeta-pg-data:/var/lib/postgresql/data \
    -e POSTGRES_PASSWORD=postgres postgres:17 -c shared_buffers=512MB -c max_connections=300 -c synchronous_commit=on >/dev/null
  for _ in $(seq 1 60); do docker exec zeta-pg pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
  sleep 2
  run_bench postgres postgres-1node --pg "host=zeta-pg user=postgres password=postgres dbname=postgres"
fi

if [[ ",$TARGETS," == *",redis,"* ]]; then
  echo "== Redis, 1 node"
  docker run -d --name zeta-redis --network $NET --cpus $CPUS --memory $MEM -v zeta-redis-data:/data \
    redis:7 redis-server --appendonly yes --appendfsync always --save "" >/dev/null
  sleep 2
  run_bench redis redis-1node --redis redis://zeta-redis:6379
fi

if [[ ",$TARGETS," == *",sqlite,"* ]]; then
  echo "== SQLite, in process"
  run_bench sqlite sqlite --sqlite /sqlite/bench.sqlite
fi

if [[ ",$TARGETS," == *",tikv,"* ]]; then
  echo "== TiKV, 1 store"
  docker run -d --name zeta-pd --network $NET --cpus 1 --memory 1g -v zeta-pd-data:/data pingcap/pd:v8.5.4 \
    --name=pd --data-dir=/data --client-urls=http://0.0.0.0:2379 --advertise-client-urls=http://zeta-pd:2379 \
    --peer-urls=http://0.0.0.0:2380 --advertise-peer-urls=http://zeta-pd:2380 --initial-cluster=pd=http://zeta-pd:2380 >/dev/null
  sleep 3
  docker exec zeta-pd /pd-ctl -u http://127.0.0.1:2379 config set max-replicas 1 >/dev/null
  docker run -d --name zeta-tikv --network $NET --cpus $CPUS --memory $MEM -v zeta-tikv-data:/data pingcap/tikv:v8.5.4 \
    --addr=0.0.0.0:20160 --advertise-addr=zeta-tikv:20160 --status-addr=0.0.0.0:20180 --data-dir=/data \
    --pd=zeta-pd:2379 >/dev/null
  sleep 10
  run_bench tikv tikv-1store --pd zeta-pd:2379
fi

echo "results: $OUT"
