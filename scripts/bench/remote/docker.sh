# Sourced by lib.sh for runs on remote servers: the benchmark's Docker
# commands go to the server that holds the container, or volume, they name,
# so the target scripts run unchanged. The servers form a Docker swarm
# whose attachable overlay network is $NET, so containers on different
# servers reach each other by name, as on one host.
#
# Where a container runs, by its name: zeta-client and the SQLite volume on
# the load generator; a name ending in a digit N (zeta-n2, zeta-pg3) on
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

# The results file is on the load generator until do.sh copies it back.
summary() {
  docker run --rm -v "$BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    -e LD_LIBRARY_PATH=/bin/zeta $IMG /bin/zeta/zeta-bench report "/out/$(basename "$OUT")" || true
  echo "results: $OUT"
}
