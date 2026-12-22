# ScyllaDB 2026.1, driven through its own Rust driver at QUORUM.
#
# scylla1  one node, replication factor 1.
# scylla3  three nodes, replication factor 3: a write is acknowledged once
#          two of the three have it in their commit log.
#
# Every node syncs its commit log before acknowledging a write
# (commitlog_sync: batch). ScyllaDB's default syncs every 10 s, which gives
# no RPO 0 even at QUORUM, since the replicas can fail together.
#
# W2 and W3 run with lightweight transactions (Paxos on one partition), so
# that an insert refuses a duplicate and an update bumps the version it
# read, as on the other targets; then W2, W3 and W5 run again with plain
# writes, where the last write wins (label suffix -plain), ScyllaDB's usual
# path. W7 and W8 are sagas of single-partition LWTs in the client
# (crates/zeta-bench/src/target/scylla.rs says how).
#
# Each node gets CPUS cores (--smp) and three quarters of MEM for its own
# allocator, the rest left to the container. --overprovisioned because the
# containers share a host's cores; --developer-mode because the disk is
# not measured with iotune first, so the I/O scheduler runs without
# per-disk limits.

SCYLLA_IMG=scylladb/scylla:2026.1

# Three quarters of MEM (2g, 7168m, 1.5g) in MiB, for ScyllaDB's own
# allocator.
scylla_mem() {
  case $MEM in
    *g | *G) awk -v m="${MEM%[gG]}" 'BEGIN { printf "%d", m * 1024 * 3 / 4 }' ;;
    *m | *M) awk -v m="${MEM%[mM]}" 'BEGIN { printf "%d", m * 3 / 4 }' ;;
    *) echo "MEM is in g or m, not $MEM" >&2; exit 2 ;;
  esac
}

# CPUS (2, 1.5) as whole cores for --smp: rounded up, at least 1.
scylla_smp() {
  awk -v c="$CPUS" 'BEGIN { n = int(c); if (n < c) n++; if (n < 1) n = 1; print n }'
}

# Nodes that report themselves up and normal: scylla_up NODE COUNT.
scylla_up() {
  [ "$(docker exec "$1" nodetool status 2>/dev/null | grep -c '^UN')" = "$2" ]
}

start_scylla() { # names...
  local seed=$1 n i=0
  for n in "$@"; do
    i=$((i + 1))
    node "$n" -v "$(vol "$n-data")":/var/lib/scylla $SCYLLA_IMG \
      --smp "$(scylla_smp)" --memory "$(scylla_mem)M" --overprovisioned 1 --developer-mode 1 \
      --seeds "$seed" --commitlog-sync batch
    # One at a time: a node joins once the ones before it are up.
    wait_for 300 "ScyllaDB node $n to join" scylla_up "$seed" "$i"
  done
  wait_for 60 "CQL on $seed" docker exec "$seed" cqlsh -e "SELECT now() FROM system.local"
}

# What each run's settings were, from the first node's REST API.
scylla_config() {
  echo "scylla commitlog_sync: $(docker exec "$1" curl -s localhost:10000/v2/config/commitlog_sync || true)"
}

# W2, W3 and W5 again with plain writes, on the data the first run left.
scylla_plain() { # label url
  local w
  w=$(echo "$WORKLOADS" | tr ',' '\n' | grep -E '^w[235]$' | paste -sd, - || true)
  [ -z "$w" ] || client scylla "$1-plain" "$w" --no-load --write-style plain --url "$2"
}

run_scylla1() {
  echo "== ScyllaDB, 1 node"
  start_scylla zeta-scylla
  scylla_config zeta-scylla
  run_bench scylla scylla-1node --url zeta-scylla:9042
  scylla_plain scylla-1node zeta-scylla:9042
  stop zeta-scylla
}

run_scylla3() {
  local url=zeta-scylla1:9042,zeta-scylla2:9042,zeta-scylla3:9042
  echo "== ScyllaDB, 3 nodes"
  start_scylla zeta-scylla1 zeta-scylla2 zeta-scylla3
  scylla_config zeta-scylla1
  run_bench scylla scylla-3node --url "$url"
  scylla_plain scylla-3node "$url"
  stop zeta-scylla1 zeta-scylla2 zeta-scylla3
}
