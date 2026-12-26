# Sourced by lib.sh for runs on remote servers: the benchmark's Docker
# commands go to the server that holds the container, or volume, they name,
# so the target scripts run unchanged. The servers form a Docker swarm
# whose attachable overlay network is $NET, so containers on different
# servers reach each other by name, as on one host.
#
# Where a container runs, by its name: zeta-client and the volumes only it
# uses on the load generator; a name ending in a digit N (zeta-n2, zeta-pg3) on
# database server N; any other (zeta-pg, zeta-redis) on database server 1.
# Commands that name no container run on the load generator.
#
# Bind mounts name paths on the server: do.sh copies the binaries to the
# same path there ($BIN), and the results are written to bench-results on
# the load generator and copied back after the run.

# shellcheck source=ssh.sh
source "$(dirname "${BASH_SOURCE[0]}")/ssh.sh"

# The server for a container or volume name.
server_of() {
  local n=${1%-data} i
  case $n in
    zeta-client | zeta-sqlite) host_ip client; return ;;
  esac
  i=${n##*[!0-9]}
  host_ip "db${i:-1}"
}

docker() {
  local host a
  host=$(host_ip client)
  # $NET is also the label every container carries ($TAG), so neither
  # names a container.
  for a in "$@"; do
    if [[ $a != "$NET" && $a != "$TAG" && $a =~ ^zeta-[a-z0-9]+(-data)?$ ]]; then
      host=$(server_of "$a")
      break
    fi
  done
  remote "$host" docker "$@"
}

# What lib.sh's cleanup does, on every server.
cleanup() {
  local h
  for h in $(all_hosts); do
    remote "$h" sh -c "
      c=\$(docker ps -aq --filter label=$TAG); [ -z \"\$c\" ] || docker rm -f \$c >/dev/null
      v=\$(docker volume ls -q --filter label=$TAG); [ -z \"\$v\" ] || docker volume rm -f \$v >/dev/null"
  done
}

# Results from targets that do not run zeta-bench join the others there.
record() {
  remote "$(host_ip client)" sh -c "cat >>'$PWD/$OUT'"
}

# The time a server's disk takes to append 4 KiB and sync them, as JSON
# fields, from 500 appends or 10 s of them: fsync_ms ADDRESS
fsync_ms() {
  remote "$1" python3 - "$PWD/bench-results/fsync.tmp" <<'EOF'
import os, sys, time
path, took = sys.argv[1], []
fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
end = time.monotonic() + 10
while len(took) < 500 and time.monotonic() < end:
    t = time.monotonic()
    os.write(fd, b"x" * 4096)
    os.fdatasync(fd)
    took.append((time.monotonic() - t) * 1000)
os.close(fd)
os.unlink(path)
took.sort()
at = lambda q: took[int(q * (len(took) - 1))]
print('"fsync_p50_ms":%.3f,"fsync_p99_ms":%.3f,"fsync_max_ms":%.3f' % (at(0.5), at(0.99), took[-1]))
EOF
}

# A server's CPU ticks since it booted: those stolen by its host, and all.
cpu_ticks() {
  remote "$1" awk '/^cpu / { for (i = 2; i <= 9; i++) all += $i; printf "%.0f %.0f\n", $9, all }' /proc/stat
}

# Runs a target, and records how each server's disk and CPU fared: one row
# per server, once the target is done. Steal covers the whole target,
# starting and loading included, so it understates a burst during a workload.
run_target() {
  local target=$1 roles role i row fsync=() before=() after
  local out=${OUT%.jsonl}.servers.ndjson
  roles=$(awk '{ print $1 }' "$BENCH_REMOTE/hosts")
  for role in $roles; do
    fsync+=("$(fsync_ms "$(host_ip "$role")")")
    # Shown now too, in case the target fails.
    echo "$role: ${fsync[${#fsync[@]}-1]}"
    before+=("$(cpu_ticks "$(host_ip "$role")")")
  done
  "run_$target"
  i=0 # only now: the target files use i too
  for role in $roles; do
    after=$(cpu_ticks "$(host_ip "$role")")
    row=$(echo "${before[$i]} $after" |
      awk '{ all = $4 - $2; printf "\"steal_pct\":%.2f", (all > 0 ? 100 * ($3 - $1) / all : 0) }')
    row="{\"run_target\":\"$target\",\"value_size\":$VALUE_SIZE,\"server\":\"$role\",${fsync[$i]},$row}"
    echo "$row" >>"$out"
    echo "server: $row"
    i=$((i + 1))
  done
}

# The results file is on the load generator until do.sh copies it back.
summary() {
  docker run --rm -v "$BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    -e LD_LIBRARY_PATH=/bin/zeta $IMG /bin/zeta/zeta-bench report "/out/$(basename "$OUT")" || true
  echo "results: $OUT; the servers' fsync latency and CPU steal: ${OUT%.jsonl}.servers.ndjson"
}
