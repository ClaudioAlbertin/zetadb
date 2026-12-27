# Zeta.
#
# zeta1    one node.
# zeta3    three nodes: a write is acknowledged once two of the three have
#          it fsynced. This and the other plain targets keep every keyspace
#          in one range (`--ranges 1`), as the results in BENCHMARKS.md do.
# zeta3r   (on request) three nodes with the records over 12 keyspaces, run
#          once per range count in RANGES (default "1 6"); the leaders of
#          several ranges spread over the nodes (R-PART-5). Only the range
#          count differs. W7 and W8 keyspaces may lie in different ranges, so
#          their transactions may span ranges.
# zeta1r   (on request) the same on one node, whose replica threads drive
#          the ranges in parallel, one per core at most.
#
# zeta3p   (on request) three nodes, W7 and W7z only, over 12 ledgers placed on
#          purpose (zeta-bench --help, --placement): what a transfer costs
#          that crosses ranges, with the work spread alike. PLACEMENTS lists
#          RANGES:PLACEMENT pairs, run in turn ROUNDS times (default 5), so
#          that other load on the machine does not hit one of them alone.
#          While each runs, the most locks held across ranges are noted;
#          `together` must have none.
#
# zeta3mem (on request) three nodes with `--ack memory` (E-0185,
#          E-0187): a write is acknowledged once two of the three have it
#          in their page cache, and fsynced in the background.
#
# Every node gets a 1 GiB block cache. ZETA_ARGS adds server flags, for
# experiments with one configuration.

ZETA3="zeta-n1:7400,zeta-n2:7400,zeta-n3:7400"

start_zeta() { # nodes, extra server flags...
  local n=$1 i peers=""
  shift
  for i in $(seq 1 "$n"); do peers="$peers${peers:+,}$i=zeta-n$i:7400"; done
  for i in $(seq 1 "$n"); do
    # shellcheck disable=SC2086 # ZETA_ARGS is a list of flags
    node "zeta-n$i" -e ZETA_ORDER="${ZETA_ORDER:-0}" -v "$(vol "zeta-n$i-data")":/data -v "$BIN":/bin/zeta:ro $IMG \
      /bin/zeta/zeta-server --listen 0.0.0.0:7400 --data /data --id "$i" --peers "$peers" --cache-mb 1024 \
      ${ZETA_ARGS:-} "$@"
  done
  sleep 3
}

run_zeta1() {
  echo "== Zeta, 1 node"
  start_zeta 1 --ranges 1
  run_bench zeta zeta-1node --url zeta-n1:7400
  stop zeta-n1
}

run_zeta3() {
  echo "== Zeta, 3 nodes"
  start_zeta 3 --ranges 1
  run_bench zeta zeta-3node --url "$ZETA3"
  stop zeta-n1 zeta-n2 zeta-n3
}

run_zeta3mem() {
  echo "== Zeta, 3 nodes, --ack memory"
  start_zeta 3 --ranges 1 --ack memory
  run_bench zeta zeta-3node-ack-memory --url "$ZETA3"
  stop zeta-n1 zeta-n2 zeta-n3
}

run_ranged() { # nodes
  local n=$1 i r url nodes=()
  for i in $(seq 1 "$n"); do nodes+=("zeta-n$i"); done
  url=$(printf '%s:7400,' "${nodes[@]}")
  for r in ${RANGES:-1 6}; do
    [[ $r =~ ^[1-9][0-9]*$ ]] || { echo "RANGES holds range counts, not $r" >&2; exit 2; }
    echo "== Zeta, $n node(s), 12 keyspaces, $r range(s)"
    start_zeta "$n" --ranges "$r"
    run_bench zeta "zeta-${n}node-${r}ranges" --url "${url%,}" --keyspaces 12
    stop "${nodes[@]}"
  done
}

run_zeta1r() { run_ranged 1; }
run_zeta3r() { run_ranged 3; }

run_zeta3p() {
  local round p r how nodes=(zeta-n1 zeta-n2 zeta-n3)
  # A multiple of 24, so that each of 12 ledgers has two equal halves.
  local RECORDS=${RECORDS_GIVEN:-240000} WORKLOADS=${WORKLOADS_GIVEN:-w7,w7z}
  for round in $(seq 1 "${ROUNDS:-5}"); do
    for p in ${PLACEMENTS:-1:together 3:together 3:apart 3:split 6:together 6:apart 6:split 12:together 12:apart 12:split}; do
      r=${p%%:*} how=${p#*:}
      echo "== Zeta, 3 nodes, $r range(s), $how, round $round"
      start_zeta 3 --ranges "$r"
      watch_locks &
      local watch=$!
      run_bench zeta "zeta-3node-${r}ranges-$how" --url "$ZETA3" --ranges "$r" --placement "$how"
      wait "$watch" || true
      stop "${nodes[@]}"
    done
  done
}

# Until the load generator is gone, look at how many keys are locked across
# ranges, and print the most seen.
watch_locks() {
  # On rented servers the metrics are out of this machine's reach.
  [ -z "${BENCH_REMOTE:-}" ] || return 0
  local n=0 most=0 url
  url=http://$(ip_of zeta-n1):8400/metrics
  sleep 2
  while docker inspect zeta-client >/dev/null 2>&1; do
    n=$(curl -s --max-time 2 "$url" | awk '/^zeta_range_cross_locks/ { s += $2 } END { print s + 0 }')
    [ "${n:-0}" -le "$most" ] || most=$n
    sleep 1
  done
  echo "most keys locked across ranges at once, on one node: $most"
}
