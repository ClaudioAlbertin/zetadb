# Zeta.
#
# zeta1    one node.
# zeta3    three nodes, one Raft group: a write is acknowledged once two of
#          the three have it fsynced.
# zeta3r   (on request) three nodes with the records over 12 keyspaces, run
#          twice: as one range, then as RANGES ranges (default 6) whose
#          leaders spread over the nodes (R-PART-5). Only the range count
#          differs. No W7: its keyspaces may lie in different ranges.
#
# zeta3repl (on request) three nodes with `--durability replicated`
#          (E-0185): a write is acknowledged once two of the three have it
#          in their page cache, and fsynced in the background.
#
# Every node gets a 1 GiB block cache. ZETA_ARGS adds server flags, for
# experiments with one configuration.

ZETA3="zeta-n1:7400,zeta-n2:7400,zeta-n3:7400"

start_zeta() { # nodes, extra server flags...
  local n=$1 peers=""
  shift
  for i in $(seq 1 "$n"); do peers="$peers${peers:+,}$i=zeta-n$i:7400"; done
  for i in $(seq 1 "$n"); do
    # shellcheck disable=SC2086 # ZETA_ARGS is a list of flags
    node "zeta-n$i" -v "$(vol "zeta-n$i-data")":/data -v "$BIN":/bin/zeta:ro $IMG \
      /bin/zeta/zeta-server --listen 0.0.0.0:7400 --data /data --id "$i" --peers "$peers" --cache-mb 1024 \
      ${ZETA_ARGS:-} "$@"
  done
  sleep 3
}

run_zeta1() {
  echo "== Zeta, 1 node"
  start_zeta 1
  run_bench zeta zeta-1node --url zeta-n1:7400
  stop zeta-n1
}

run_zeta3() {
  echo "== Zeta, 3 nodes"
  start_zeta 3
  run_bench zeta zeta-3node --url "$ZETA3"
  stop zeta-n1 zeta-n2 zeta-n3
}

run_zeta3repl() {
  echo "== Zeta, 3 nodes, replicated durability"
  start_zeta 3 --durability replicated
  run_bench zeta zeta-3node-replicated --url "$ZETA3"
  stop zeta-n1 zeta-n2 zeta-n3
}

run_zeta3r() {
  local r ranged
  ranged=$(echo "$WORKLOADS" | tr ',' '\n' | grep -v '^w7z*$' | paste -sd, - || true)
  for r in 1 "${RANGES:-6}"; do
    echo "== Zeta, 3 nodes, 12 keyspaces, $r range(s)"
    start_zeta 3 --ranges "$r"
    WORKLOADS=$ranged run_bench zeta "zeta-3node-${r}ranges" --url "$ZETA3" --keyspaces 12
    stop zeta-n1 zeta-n2 zeta-n3
  done
}
