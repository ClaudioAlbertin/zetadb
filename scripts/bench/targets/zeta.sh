# Zeta.
#
# zeta1    one node.
# zeta3    three nodes: a write is acknowledged once two of the three have
#          it fsynced. This and the other plain targets keep every keyspace
#          in one group (`--groups 1`), as the results in BENCHMARKS.md do.
# zeta3x   three nodes with three groups, W7, W7z and W8 only: their keyspaces
#          lie in different groups, so every transaction crosses groups.
#          zeta3 runs the same within one group.
# zeta3r   (on request) three nodes with the records over 12 keyspaces, run
#          once per group count in GROUP_COUNTS (default "1 6"); the leaders of
#          several groups spread over the nodes (R-PART-5). Only the group
#          count differs. W7 and W8 keyspaces may lie in different groups, so
#          their transactions may span groups.
# zeta1r   (on request) the same on one node, whose replica threads drive
#          the groups in parallel, one per core at most.
#
# zeta3p   (on request) three nodes, W7 and W7z only, over 12 ledgers placed on
#          purpose (zeta-bench --help, --placement): what a transfer costs
#          that crosses groups, with the work spread alike. PLACEMENTS lists
#          GROUPS:PLACEMENT pairs, run in turn ROUNDS times (default 5), so
#          that other load on the machine does not hit one of them alone.
#
# zeta3mem (on request) three nodes with `--ack memory` (E-0185,
#          E-0187): a write is acknowledged once two of the three have it
#          in their page cache, and fsynced in the background.
#
# Every node gets a 1 GiB block cache, but for the setup `disk`. ZETA_ARGS adds server flags, for
# experiments with one configuration.

ZETA3="zeta-n1:7400,zeta-n2:7400,zeta-n3:7400"

start_zeta() { # nodes, extra server flags...
  local n=$1 i peers=""
  shift
  for i in $(seq 1 "$n"); do peers="$peers${peers:+,}$i=zeta-n$i:7400"; done
  for i in $(seq 1 "$n"); do
    # shellcheck disable=SC2086 # ZETA_ARGS is a list of flags
    node "zeta-n$i" -v "$(vol "zeta-n$i-data")":/data -v "$BIN":/bin/zeta:ro $IMG \
      /bin/zeta/zeta-server --listen 0.0.0.0:7400 --data /data --id "$i" --peers "$peers" --cache-mb "$CACHE_MB" \
      ${ZETA_ARGS:-} "$@"
  done
  sleep 3
}

run_zeta1() {
  echo "== Zeta, 1 node"
  start_zeta 1 --groups 1
  run_bench zeta zeta-1node --url zeta-n1:7400
  stop zeta-n1
}

run_zeta3() {
  echo "== Zeta, 3 nodes"
  start_zeta 3 --groups 1
  run_bench zeta zeta-3node --url "$ZETA3"
  stop zeta-n1 zeta-n2 zeta-n3
}

run_zeta3x() {
  local WORKLOADS=$WORKLOADS
  WORKLOADS=$(only '^w(7|7z|8)$' "$WORKLOADS")
  [ -n "$WORKLOADS" ] || return 0
  echo "== Zeta, 3 nodes, 3 groups, transactions across them"
  start_zeta 3 --groups 3
  run_bench zeta zeta-3node-across --url "$ZETA3"
  stop zeta-n1 zeta-n2 zeta-n3
}

run_zeta3mem() {
  echo "== Zeta, 3 nodes, --ack memory"
  start_zeta 3 --groups 1 --ack memory
  run_bench zeta zeta-3node-ack-memory --url "$ZETA3"
  stop zeta-n1 zeta-n2 zeta-n3
}

run_ranged() { # nodes
  local n=$1 i r url nodes=()
  for i in $(seq 1 "$n"); do nodes+=("zeta-n$i"); done
  url=$(printf '%s:7400,' "${nodes[@]}")
  for r in ${GROUP_COUNTS:-1 6}; do
    [[ $r =~ ^[1-9][0-9]*$ ]] || { echo "GROUP_COUNTS holds group counts, not $r" >&2; exit 2; }
    echo "== Zeta, $n node(s), 12 keyspaces, $r group(s)"
    start_zeta "$n" --groups "$r"
    # A client sends its requests to the groups' leaders, at most one node
    # per group. If the first node leads none, a client also keeps the
    # connection to it that it asked for the leaders, idle.
    run_bench zeta "zeta-${n}node-${r}groups" --url "${url%,}" --keyspaces 12 --nodes $((r < n ? r : n))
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
      echo "== Zeta, 3 nodes, $r group(s), $how, round $round"
      start_zeta 3 --groups "$r"
      run_bench zeta "zeta-3node-${r}groups-$how" --url "$ZETA3" --groups "$r" --placement "$how"
      stop "${nodes[@]}"
    done
  done
}
