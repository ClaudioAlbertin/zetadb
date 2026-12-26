#!/usr/bin/env bash
# Checks which binaries run.sh runs with ZETA_BIN set, that the results
# name them, and that do.sh refuses it; and that on remote servers every
# container and file lands on the right one. Stand-ins for Docker and SSH
# record the commands, so nothing is built or measured.
set -euo pipefail
cd "$(dirname "$0")/../.."
tmp=$(cd "$(mktemp -d)" && pwd -P) # macOS: a symlink
trap 'rm -rf "$tmp"' EXIT

fail() {
  echo "scripts/bench/test.sh: $*" >&2
  [ ! -s "$tmp/log" ] || cat "$tmp/log" >&2
  exit 1
}

mkdir "$tmp/path" "$tmp/build"
printf '#!/bin/sh\necho "$*" >>"%s/log"\n' "$tmp" >"$tmp/path/docker"
printf '#!/bin/sh\n' >"$tmp/path/sleep"
chmod +x "$tmp/path/docker" "$tmp/path/sleep"
: >"$tmp/log"
repo=$PWD
# With a relative ZETA_BIN, which is relative to the caller's directory,
# and none of the caller's own benchmark settings. The home directory is
# $home if set, else one that does not hold $tmp.
run() {
  (cd "$tmp" && env -i PATH="$tmp/path:$PATH" HOME="${home:-/nonexistent}" ZETA_BIN=build "$repo/scripts/bench/run.sh" zeta1) >"$tmp/out" 2>&1
}

# An incomplete directory is refused before Docker is touched.
touch "$tmp/build/zeta-server" "$tmp/build/zeta-bench"
if run; then fail "ran without libfdb_c.so"; fi
grep -q "no libfdb_c.so" "$tmp/out" || fail "does not name the missing file: $(cat "$tmp/out")"
[ ! -s "$tmp/log" ] || fail "called docker with an incomplete ZETA_BIN"

# A complete one serves the server and the load generator; nothing is built.
touch "$tmp/build/libfdb_c.so"
run || fail "failed: $(cat "$tmp/out")"
for b in zeta-server zeta-bench; do
  grep -q -- "-v $tmp/build:/bin/zeta:ro .*/bin/zeta/$b" "$tmp/log" || fail "$b does not come from ZETA_BIN"
done
if grep -q "cargo build" "$tmp/log"; then fail "built this checkout"; fi

# The results name the directory, without the home directory's path, and
# the server's checksum, here that of an empty file.
grep -q -- "--build $tmp/build zeta-server:e3b0c44298fc " "$tmp/log" || fail "the results do not name the build"
echo other >"$tmp/build/zeta-server"
: >"$tmp/log"
home=$tmp run || fail "failed: $(cat "$tmp/out")"
grep -q -- "--build ~/build zeta-server:[0-9a-f]\{12\} " "$tmp/log" || fail "names the home directory"
if grep -q "zeta-server:e3b0c44298fc" "$tmp/log"; then fail "another server has the same name"; fi

# do.sh stops before it creates or contacts any server.
if ZETA_BIN="$tmp/build" scripts/bench/do.sh session zeta1 >"$tmp/out" 2>&1; then fail "do.sh took ZETA_BIN"; fi
grep -q "ZETA_BIN works only with" "$tmp/out" || fail "do.sh does not refuse ZETA_BIN: $(cat "$tmp/out")"

# do.sh takes every target of run.sh: it gets as far as asking for doctl.
printf '#!/bin/sh\nexit 1\n' >"$tmp/path/doctl"
chmod +x "$tmp/path/doctl"
targets=$(sed -nE 's/^(DEFAULT|ALL)_TARGETS="(\$DEFAULT_TARGETS)?(.*)"$/\3/p' scripts/bench/run.sh)
[ "$(echo $targets | wc -w)" -ge 16 ] || fail "found only these targets in run.sh: $targets"
for t in $targets; do
  if PATH="$tmp/path:$PATH" scripts/bench/do.sh session "$t" >"$tmp/out" 2>&1; then fail "do.sh ran without doctl"; fi
  grep -q "doctl is not authenticated" "$tmp/out" || fail "do.sh does not take $t: $(cat "$tmp/out")"
done

# A remote run, from a copy of the scripts since it writes results. SSH
# records the server and the command and runs the command here, where Docker
# answers what the targets wait for.
mkdir -p "$tmp/remote" "$tmp/servers" "$tmp/repo/scripts" "$tmp/repo/bench-results"
cp -R scripts/bench "$tmp/repo/scripts/"
cat >"$tmp/remote/ssh" <<EOF
#!/usr/bin/env bash
while [[ \$1 != root@* ]]; do shift; done
echo "\${1#root@} \${*:2}" >>"$tmp/log"
# Only Linux, as on the servers, has what measures them.
if [ "\$(uname)" != Linux ]; then
  case \$2 in
    "python3 "*) echo '"fsync_p50_ms":1,"fsync_p99_ms":2,"fsync_max_ms":3'; exit ;;
    "awk "*) echo "1 100"; exit ;;
  esac
fi
exec bash -c "\${*:2}"
EOF
cat >"$tmp/remote/docker" <<EOF
#!/bin/sh
for last; do :; done
case "\$*" in
  # Reads its input to the end, as SSH may.
  "volume create "*) cat >/dev/null ;;
  *wsrep_cluster_size*) printf 'wsrep_cluster_size\t3\n' ;;
  *"--exec status"*) echo "Replication health" ;;
  "exec zeta-fdb cat "*) echo fdb-address ;;
  *"cat >/client/fdb.cluster"*) cat >"$tmp/fdb.cluster" ;;
  *oom_kill*) exit 1 ;;
  # PD has the replicas that its configuration file asks for, and says that
  # as many stores are up.
  "run "*" --name zeta-pd "*) echo "\$*" | sed -n 's/.*max-replicas = \([0-9]*\).*/\1/p' >"$tmp/replicas" ;;
  *" config show replication") echo "  \"max-replicas\": \$(cat "$tmp/replicas")," ;;
  "exec zeta-pd "*" store") for _ in \$(seq "\$(cat "$tmp/replicas")"); do printf '%s\n' '"state_name": "Up"' '"region_count": 5,'; done ;;
  "exec zeta-pd "*" region") echo '{"count":5,"regions":[]}' ;;
  *" region check "*) echo '{"count":0,"regions":[]}' ;;
  inspect*zeta-tb*) echo "10.0.0.\${last##*zeta-tb}" ;;
  *" benchmark "*) printf '%s\n' "transfer batch size = 8189" "load accepted = 1000 tx/s" \
    "batch latency p50 = 1 ms" "batch latency p99 = 2 ms" "batch latency p100 = 3 ms" ;;
esac
EOF
cp "$tmp/path/sleep" "$tmp/remote/sleep"
chmod +x "$tmp/remote/ssh" "$tmp/remote/docker"
printf '%s\n' "client load -" "db1 one -" "db2 two -" "db3 three -" >"$tmp/servers/hosts"
: >"$tmp/log"
env -i PATH="$tmp/remote:$PATH" HOME=/nonexistent BENCH_REMOTE="$tmp/servers" BIN="$tmp/build" BUILD=0 \
  "$tmp/repo/scripts/bench/run.sh" mariadb galera3 sqlite tikv tikv3 fdb tigerbeetle </dev/null >"$tmp/out" 2>&1 ||
  fail "the remote run failed: $(cat "$tmp/out")"

# on SERVER PATTERN: that server, and no other, was sent the command.
on() {
  local got
  got=$(grep -- "$2" "$tmp/log" | cut -d' ' -f1 | sort -u || true)
  [ "$got" = "$1" ] || fail "sent to '$got' instead of $1: $2"
}
for c in maria:one maria2:two maria3:three pd:one tikv:one tikv1:one tikv2:two tikv3:three fdb:one tb1:one tb2:two tb3:three; do
  on "${c#*:}" "docker run -d --name zeta-${c%:*} "
  on "${c#*:}" "docker volume create --label zeta-bench zeta-${c%:*}-data *\$"
done
on load "docker run --rm --name zeta-client "
on load "docker volume create --label zeta-bench zeta-sqlite-data"
on load " benchmark --addresses=10.0.0.1:3000"
# TiKV keeps as many replicas as it has stores.
for n in 1 3; do
  grep -q "^tikv: $n store(s) up, max-replicas $n," "$tmp/out" || fail "TiKV lacks its $n replica(s): $(cat "$tmp/out")"
  on load "--target tikv --label tikv-${n}store .*--url zeta-pd:2379"
done
# A run starts only once every store is up and holds every region.
(
  source scripts/bench/targets/tikv.sh
  tikv_pd_ctl() {
    case "$*" in
      "config show replication") echo "  \"max-replicas\": $replicas," ;;
      store) for r in $held; do printf '%s\n' "\"state_name\": \"$state\"" "\"region_count\": $r,"; done ;;
      region) echo "$region" ;;
      "region check $bad") echo '{"count":1,"regions":[{}]}' ;;
      "region check "*) echo '{"count":0,"regions":[]}' ;;
    esac
  }
  healthy() { replicas=3 held="5 5 5" state=Up region='{"count":5,"regions":[]}' bad=none; }
  healthy
  tikv_ready 3 || fail "a healthy TiKV is not ready"
  for broken in replicas=1 held="5 5" held="5 5 0" state=Down region="Failed to get region" \
    bad=miss-peer bad=extra-peer bad=pending-peer bad=learner-peer; do
    healthy
    printf -v "${broken%%=*}" %s "${broken#*=}"
    if tikv_ready 3; then fail "TiKV counts as ready with $broken"; fi
  done
)
# FoundationDB's address reaches the load generator's volume.
on load "cat.*/client/fdb.cluster"
on load "--target fdb .*--url /client/fdb.cluster"
[ "$(cat "$tmp/fdb.cluster")" = fdb-address ] || fail "the load generator lacks FoundationDB's address"
# TigerBeetle's results join those on the load generator.
on load "cat.*jsonl"
[ "$(cat "$tmp"/repo/bench-results/*[0-9].jsonl | grep -c tb-transfers)" = 2 ] || fail "TigerBeetle's results are missing"
# Each of the seven targets has a row for each of the four servers.
python3 - "$tmp"/repo/bench-results/*.servers.ndjson <<'EOF' || fail "the servers' rows are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
targets = ["mariadb", "galera3", "sqlite", "tikv", "tikv3", "fdb", "tigerbeetle"]
want = [(t, s) for t in targets for s in ("client", "db1", "db2", "db3")]
assert [(r["run_target"], r["server"]) for r in rows] == want, rows
assert all(r["fsync_max_ms"] >= r["fsync_p99_ms"] >= r["fsync_p50_ms"] > 0 for r in rows), rows
assert all(0 <= r["steal_pct"] <= 100 for r in rows), rows
EOF
