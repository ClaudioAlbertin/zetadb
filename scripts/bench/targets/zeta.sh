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
# zeta1mem, zeta3mem (on request) the same on tmpfs: writes reach memory
#          and fsyncs return at once. Stand-ins for the durability modes
#          (proposals/durability-modes.md): zeta3mem bounds `replicated`
#          from above, and zeta1, a leader that commits
#          alone, bounds `async`, with zeta1mem as `async` without even
#          the leader's fsync. Each node gets 3 GiB more memory to hold
#          its data.
#
# Every node gets a 1 GiB block cache. ZETA_ARGS adds server flags, for
# experiments with one configuration.

ZETA3="zeta-n1:7400,zeta-n2:7400,zeta-n3:7400"

start_zeta() { # nodes, extra server flags...; ZETA_TMPFS=1 keeps /data in memory
  local n=$1 peers="" MEM=$MEM disk
  shift
  [ "${ZETA_TMPFS:-0}" = 0 ] || MEM=$(( ${MEM%g} + 3 ))g
  for i in $(seq 1 "$n"); do peers="$peers${peers:+,}$i=zeta-n$i:7400"; done
  for i in $(seq 1 "$n"); do
    if [ "${ZETA_TMPFS:-0}" = 1 ]; then
      disk=(--tmpfs /data:rw,size=3g)
    else
      disk=(-v "$(vol "zeta-n$i-data")":/data)
    fi
    # shellcheck disable=SC2086 # ZETA_ARGS is a list of flags
    node "zeta-n$i" "${disk[@]}" -v "$BIN":/bin/zeta:ro $IMG \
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

run_zeta1mem() {
  echo "== Zeta, 1 node, on tmpfs"
  ZETA_TMPFS=1 start_zeta 1
  run_bench zeta zeta-1node-tmpfs --url zeta-n1:7400
  stop zeta-n1
}

run_zeta3mem() {
  echo "== Zeta, 3 nodes, on tmpfs"
  ZETA_TMPFS=1 start_zeta 3
  run_bench zeta zeta-3node-tmpfs --url "$ZETA3"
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
