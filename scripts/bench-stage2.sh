#!/usr/bin/env bash
# Stage 2 benchmark: Zeta as a 1-node and a 3-node Raft group against
# Postgres, Redis and SQLite, all in Linux containers with the same per-node
# CPU and memory limits, the same driver and the same data. Every system
# acknowledges a write only once it is durable: Postgres synchronous_commit=on,
# Redis appendfsync always, SQLite WAL with synchronous=FULL. SQLite runs in
# process, inside the load generator's container (4 CPUs). TiKV (one store,
# plus PD on 1 CPU) syncs its Raft log on every write by default and is driven
# through its transactional API, as TiDB uses it. FoundationDB (one fdbserver
# process, `single` redundancy, `ssd` storage engine) commits only after its
# transaction log is fsynced, which is its default and cannot be switched off.
#
# `pgsync` is Postgres shaped like 3 Zeta nodes: a primary and two
# standbys, each with the same limits, and quorum commit
# (synchronous_standby_names = 'ANY 1 (...)'): a commit waits until two of
# the three copies are flushed, as a Raft majority. Losing a machine loses
# no acknowledged write, and both pay the same price for sharing one disk.
#
# `tigerbeetle` (run only when named) is a 3-replica TigerBeetle cluster (2 CPUs each) running
# its own `benchmark` command: accounts, then transfers in batches of 8,189,
# each transfer one record and two balance updates, committed once a
# replication quorum has it durable. It is a ledger, not a key-value store,
# so it cannot run W1-W5, and its numbers (transfers/s, latency per batch)
# are not comparable with theirs until both run a common ledger workload
# (ROADMAP). It gets 3 GiB per replica: it allocates about 2.3 GiB up front
# even with the smallest grid cache, and 2 GiB is killed for lack of memory.
#
# `redis3` is one Redis Cluster shard, a primary and two replicas, each
# fsyncing every write, with WAITAOF making a write wait until two of the
# three have it on disk: Zeta's guarantee, though Redis's failover can still
# lose acknowledged writes (it is not consensus).
#
# Postgres checkpoints as often as Zeta: about every 64 MiB of WAL
# (max_wal_size 128MB with checkpoint_completion_target 0.9; Zeta
# checkpoints every 64 MiB of log), so both bound crash recovery alike and
# both write their table data during a run. With its defaults (1 GB, 5
# minutes) a 20 s run ends before Postgres writes a single table page,
# leaving that cost out of its numbers (E-0091, T-036). PG_DEFAULTS=1 runs
# Postgres with its defaults instead.
#
# Caveat: all containers share one host disk and the host's CPUs, so the
# replicas' fsyncs contend with each other in a way they would not on
# separate machines, and the network between them has almost no latency.
#
# `zeta3r` (run only when named) is 3 Zeta nodes with the data spread over
# 12 keyspaces, run twice: as one range, then as RANGES ranges (default 6),
# whose leaders spread over the nodes (R-PART-5). Only the range count
# differs. W7 is left out: its keyspaces may lie in different ranges.
#
# Usage: scripts/bench-stage2.sh [duration_s] [records] [concurrency] [targets]
#   targets: comma-separated subset of zeta1,zeta3,postgres,pgsync,redis,redis3,
#            sqlite,tikv,fdb (default), and zeta3r and tigerbeetle (only on
#            request; tigerbeetle is deferred, see ROADMAP)
# WORKLOADS (default w1,w2,w3,w4,w5,w7) picks the workloads; W7, the
# ledger transfer, and W7z, the same with hot accounts, run only on Zeta
# and Postgres and are left out for the rest.
# INFLIGHT (default 1) is how many requests each client keeps outstanding
# on its connection; above 1, the clients pipeline.
# ZETA_BIN, a directory holding zeta-server, zeta-bench and libfdb_c.so,
# runs those binaries instead of building this checkout (to compare
# builds).
# FDB_VERSION (default 7.4.11) picks the FoundationDB server image, and the
# client library taken from it (scripts/build-linux.sh).
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION=${1:-20}
RECORDS=${2:-200000}
CONCURRENCY=${3:-64}
TARGETS=${4:-zeta1,zeta3,postgres,pgsync,redis,redis3,sqlite,tikv,fdb}
WORKLOADS=${WORKLOADS:-w1,w2,w3,w4,w5,w7}
INFLIGHT=${INFLIGHT:-1}
CPUS=2
MEM=2g
NET=zeta-bench
OUT="bench-results/stage2-$(date +%Y%m%d-%H%M%S).jsonl"
BIN=${ZETA_BIN:-$PWD/target/linux/release}
IMG=debian:bookworm-slim
# Postgres's checkpoints, matched to Zeta's (see the header).
if [ -n "${PG_DEFAULTS:-}" ]; then
  PG_CKPT=()
else
  PG_CKPT=(-c max_wal_size=128MB -c checkpoint_completion_target=0.9)
fi
export FDB_VERSION=${FDB_VERSION:-7.4.11}
TB_IMG=ghcr.io/tigerbeetle/tigerbeetle:${TB_VERSION:-0.18.1}
TB_TRANSFERS=${TB_TRANSFERS:-2000000}

[ -n "${ZETA_BIN:-}" ] || scripts/build-linux.sh

NODES="zeta-client zeta-n1 zeta-n2 zeta-n3 zeta-pg zeta-pg2 zeta-pg3 zeta-redis zeta-redis2 zeta-redis3 zeta-sqlite zeta-pd zeta-tikv zeta-fdb zeta-tb1 zeta-tb2 zeta-tb3"
cleanup() {
  docker rm -f $NODES >/dev/null 2>&1 || true
  [ -z "${FDB_DIR:-}" ] || rm -rf "$FDB_DIR"
  for n in $NODES; do docker volume rm -f "$n-data" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT
cleanup
docker network create $NET >/dev/null 2>&1 || true

run_bench() { # target, label, extra args...
  local target=$1 label=$2 w=$WORKLOADS; shift 2
  case $target in
    zeta|postgres) ;;
    *) w=$(echo "$w" | tr ',' '\n' | grep -v '^w7z*$' | paste -sd, - || true) ;;
  esac
  [ -n "$w" ] || return 0
  # Named, so that cleanup also stops a load generator an interrupted run
  # left behind, which would otherwise write into the next run's servers.
  docker run --rm --name zeta-client --network $NET --cpus 4 -v "$BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    -v zeta-sqlite-data:/sqlite -v "${FDB_DIR:-$PWD/bench-results}":/fdb -e LD_LIBRARY_PATH=/bin/zeta $IMG \
    /bin/zeta/zeta-bench --target "$target" --records "$RECORDS" --duration "$DURATION" --warmup 5 \
    --concurrency "$CONCURRENCY" --inflight "$INFLIGHT" --workload "$w" --out "/out/$(basename "$OUT")" --label "$label" "$@"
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

# The primary's checkpoints since it started (loading included), to show
# that its table pages were written during the run.
pg_checkpoints() {
  docker exec -u postgres zeta-pg psql -tA -F ' ' -c \
    "select 'postgres checkpoints:', num_timed, 'timed,', num_requested, 'by WAL volume,', buffers_written, 'buffers written' from pg_stat_checkpointer" \
    || true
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

if [[ ",$TARGETS," == *",zeta3r,"* ]]; then
  ranged=$(echo "$WORKLOADS" | tr ',' '\n' | grep -v '^w7z*$' | paste -sd, - || true)
  for r in 1 "${RANGES:-6}"; do
    echo "== Zeta, 3 nodes, 12 keyspaces, $r range(s)"
    start_zeta 3 --ranges "$r"
    WORKLOADS=$ranged run_bench zeta "zeta-3node-${r}ranges" \
      --addr zeta-n1:7400,zeta-n2:7400,zeta-n3:7400 --keyspaces 12
    stop_zeta
  done
fi

if [[ ",$TARGETS," == *",postgres,"* ]]; then
  echo "== Postgres, 1 node"
  docker run -d --name zeta-pg --network $NET --cpus $CPUS --memory $MEM -v zeta-pg-data:/var/lib/postgresql/data \
    -e POSTGRES_PASSWORD=postgres postgres:17 -c shared_buffers=512MB -c max_connections=300 -c synchronous_commit=on \
    ${PG_CKPT[@]+"${PG_CKPT[@]}"} >/dev/null
  for _ in $(seq 1 60); do docker exec zeta-pg pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
  sleep 2
  run_bench postgres postgres-1node --pg "host=zeta-pg user=postgres password=postgres dbname=postgres"
  pg_checkpoints
  docker rm -f zeta-pg >/dev/null; docker volume rm -f zeta-pg-data >/dev/null
fi

if [[ ",$TARGETS," == *",pgsync,"* ]]; then
  echo "== Postgres, primary and two standbys, quorum commit"
  docker run -d --name zeta-pg --network $NET --cpus $CPUS --memory $MEM -v zeta-pg-data:/var/lib/postgresql/data \
    -e POSTGRES_PASSWORD=postgres postgres:17 -c shared_buffers=512MB -c max_connections=300 -c synchronous_commit=on \
    ${PG_CKPT[@]+"${PG_CKPT[@]}"} >/dev/null
  for _ in $(seq 1 60); do docker exec zeta-pg pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done
  sleep 2
  docker exec zeta-pg bash -c "echo 'host replication all all scram-sha-256' >> /var/lib/postgresql/data/pg_hba.conf"
  docker exec -u postgres zeta-pg psql -q -c "select pg_reload_conf()" >/dev/null
  # Each standby copies the primary, then streams from it under its
  # cluster_name, which names it in synchronous_standby_names.
  for i in 2 3; do
    docker run -d --name "zeta-pg$i" --network $NET --cpus $CPUS --memory $MEM -v "zeta-pg$i-data":/var/lib/postgresql/data \
      -u postgres -e PGPASSWORD=postgres --entrypoint bash postgres:17 -c "
        chmod 700 /var/lib/postgresql/data
        pg_basebackup -h zeta-pg -U postgres -D /var/lib/postgresql/data -R -X stream
        exec postgres -c cluster_name=s$i -c shared_buffers=512MB -c max_connections=300 ${PG_CKPT[*]}" >/dev/null
  done
  # A commit waits for the primary and any one standby to flush it: two
  # of three copies on disk, as a Raft majority.
  docker exec -u postgres zeta-pg psql -q -c "alter system set synchronous_standby_names = 'ANY 1 (s2, s3)'" \
    -c "select pg_reload_conf()" >/dev/null
  for _ in $(seq 1 90); do
    [ "$(docker exec -u postgres zeta-pg psql -tAc "select count(*) from pg_stat_replication where sync_state = 'quorum'" 2>/dev/null)" = 2 ] && break
    sleep 1
  done
  [ "$(docker exec -u postgres zeta-pg psql -tAc "select count(*) from pg_stat_replication where sync_state = 'quorum'")" = 2 ] \
    || { echo "standbys are not in the commit quorum"; exit 1; }
  run_bench postgres postgres-3node --pg "host=zeta-pg user=postgres password=postgres dbname=postgres"
  pg_checkpoints
  docker rm -f zeta-pg zeta-pg2 zeta-pg3 >/dev/null
  docker volume rm -f zeta-pg-data zeta-pg2-data zeta-pg3-data >/dev/null
fi

if [[ ",$TARGETS," == *",redis,"* ]]; then
  echo "== Redis, 1 node"
  docker run -d --name zeta-redis --network $NET --cpus $CPUS --memory $MEM -v zeta-redis-data:/data \
    redis:7 redis-server --appendonly yes --appendfsync always --save "" >/dev/null
  sleep 2
  run_bench redis redis-1node --redis redis://zeta-redis:6379
  docker rm -f zeta-redis >/dev/null
  docker volume rm -f zeta-redis-data >/dev/null
fi

if [[ ",$TARGETS," == *",redis3,"* ]]; then
  echo "== Redis, primary and 2 replicas, WAITAOF 1 1"
  # One Redis Cluster shard. Every node appends and fsyncs each write; the
  # driver follows each write with WAITAOF 1 1, which returns once it is
  # fsynced on the primary and on one replica: a majority, as Raft. One
  # connection per client, so WAITAOF waits for that client's write only;
  # it costs one more round trip on this network than a pipeline would.
  for n in zeta-redis zeta-redis2 zeta-redis3; do
    if [ $n = zeta-redis ]; then of=(); else of=(--replicaof zeta-redis 6379); fi
    docker run -d --name $n --network $NET --cpus $CPUS --memory $MEM -v $n-data:/data \
      redis:7 redis-server --appendonly yes --appendfsync always --save "" ${of[@]+"${of[@]}"} >/dev/null
  done
  for _ in $(seq 1 30); do
    [ "$(docker exec zeta-redis redis-cli info replication | grep -c 'state=online')" = 2 ] && break
    sleep 1
  done
  if [ "$(docker exec zeta-redis redis-cli info replication | grep -c 'state=online')" != 2 ]; then
    echo "the replicas did not come online" >&2
    exit 1
  fi
  run_bench redis redis-3node --redis redis://zeta-redis:6379 --redis-waitaof 1,1 --connections "$CONCURRENCY"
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

if [[ ",$TARGETS," == *",fdb,"* ]]; then
  echo "== FoundationDB $FDB_VERSION, 1 process"
  # One fdbserver (one core, like every FDB process) holding every role, 1 GiB
  # of page cache (Zeta gets --cache-mb 1024) inside the 2 GiB limit. It has
  # no replicas to keep, so redundancy is `single`; the `ssd` engine is the
  # B-tree one meant for durable data. The image's own start script, minus
  # its fixed memory defaults.
  docker run -d --name zeta-fdb --network $NET --cpus $CPUS --memory $MEM -v zeta-fdb-data:/var/fdb/data \
    --entrypoint bash "foundationdb/foundationdb:$FDB_VERSION" -c '
      ip=$(hostname -i | awk "{print \$1}")
      echo "docker:docker@$ip:4500" > /var/fdb/fdb.cluster
      exec fdbserver --cluster-file /var/fdb/fdb.cluster --listen-address 0.0.0.0:4500 --public-address "$ip:4500" \
        --datadir /var/fdb/data --logdir /var/fdb/logs --memory 2GiB --cache-memory 1GiB \
        --knob_disable_posix_kernel_aio=1' >/dev/null
  sleep 3
  docker exec zeta-fdb fdbcli -C /var/fdb/fdb.cluster --exec "configure new single ssd" >/dev/null
  for _ in $(seq 1 60); do
    docker exec zeta-fdb fdbcli -C /var/fdb/fdb.cluster --exec status 2>/dev/null | grep -q "Replication health" && break
    sleep 1
  done
  FDB_DIR=$(mktemp -d)
  docker cp zeta-fdb:/var/fdb/fdb.cluster "$FDB_DIR/fdb.cluster"
  run_bench fdb fdb-1process --fdb /fdb/fdb.cluster
fi

if [[ ",$TARGETS," == *",tigerbeetle,"* ]]; then
  echo "== TigerBeetle ${TB_VERSION:-0.18.1}, 3 replicas"
  # io_uring needs seccomp off; IPC_LOCK lets it lock its memory. Started
  # idle first, since every replica needs every replica's address.
  for i in 1 2 3; do
    docker run -d --name zeta-tb$i --network $NET --cpus $CPUS --memory 3g --security-opt seccomp=unconfined \
      --cap-add IPC_LOCK -v zeta-tb$i-data:/data --entrypoint sleep $TB_IMG infinity >/dev/null
  done
  TB_ADDR=$(for i in 1 2 3; do
    echo -n "$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' zeta-tb$i):3000,"
  done)
  TB_ADDR=${TB_ADDR%,}
  for i in 0 1 2; do
    docker exec zeta-tb$((i + 1)) /tigerbeetle format --cluster=0 --replica=$i --replica-count=3 \
      /data/0_$i.tigerbeetle >/dev/null 2>&1
    docker exec -d zeta-tb$((i + 1)) sh -c "/tigerbeetle start --cache-grid=256MiB --addresses=$TB_ADDR \
      /data/0_$i.tigerbeetle > /data/log 2>&1"
  done
  sleep 5
  # Uniform accounts, then hot ones (Zipf), where per-key contention shows.
  # Accounts persist across runs, so the second creates its own.
  for dist in uniform zipfian; do
    log=$(docker run --rm --network $NET --cpus 4 --security-opt seccomp=unconfined --cap-add IPC_LOCK $TB_IMG \
      benchmark --addresses="$TB_ADDR" --account-count="$RECORDS" --account-distribution=$dist \
      --transfer-count="$TB_TRANSFERS" 2>&1)
    echo "$log" | grep -E "load accepted|batch latency"
    for i in 1 2 3; do
      if docker exec zeta-tb$i grep -q "oom_kill [1-9]" /sys/fs/cgroup/memory.events; then
        echo "TigerBeetle replica $i ran out of memory" >&2
        exit 1
      fi
    done
    echo "$log" | awk -v label=tigerbeetle-3node -v dist=$dist -v records="$RECORDS" '
      /load accepted/ { ops = $4 }
      /batch latency p50 / { p50 = $5 }
      /batch latency p99 / { p99 = $5 }
      /batch latency p100 / { max = $5 }
      /transfer batch size/ { batch = $5 }
      END {
        if (ops == "") exit 1
        printf "{\"label\":\"%s\",\"target\":\"tigerbeetle\",\"workload\":\"tb-transfers-%s\",", label, dist
        printf "\"records\":%s,\"batch\":%s,\"ops_per_s\":%s,", records, batch, ops
        printf "\"p50_ms\":%s,\"p99_ms\":%s,\"max_ms\":%s,\"latency_of\":\"batch\"}\n", p50, p99, max
      }' >> "$OUT"
  done
fi

echo "results: $OUT"
