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
# $home if set, else one that does not hold $tmp. Perl, as a shell cannot
# undo that it ignores interrupts, if this test runs in the background.
run() {
  (cd "$tmp" && perl -e '$SIG{INT} = "DEFAULT"; exec @ARGV' env -i PATH="$tmp/path:$PATH" HOME="${home:-/nonexistent}" ZETA_BIN=build "$@" \
    "$repo/scripts/bench/run.sh" "${target:-zeta1}") >"$tmp/out" 2>&1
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

# The run says under which conditions it measured.
for want in "build    $tmp/build zeta-server:e3b0c44298fc" "limits   2 CPUs and 2g " \
  "setup    busy: 32 connections, 64 requests in flight on each (2048 at once), values of 1024 bytes, 200000 records" \
  "length   2 rounds of 20 s"; do
  grep -qF -- "$want" "$tmp/out" || fail "does not say \"$want\": $(cat "$tmp/out")"
done

# The results name the directory, without the home directory's path, and
# the server's checksum, here that of an empty file.
grep -q -- "--build $tmp/build zeta-server:e3b0c44298fc " "$tmp/log" || fail "the results do not name the build"
echo other >"$tmp/build/zeta-server"
: >"$tmp/log"
home=$tmp run || fail "failed: $(cat "$tmp/out")"
grep -q -- "--build ~/build zeta-server:[0-9a-f]\{12\} " "$tmp/log" || fail "names the home directory"
if grep -q "zeta-server:e3b0c44298fc" "$tmp/log"; then fail "another server has the same name"; fi

# The load generator is told where the counters of every database container
# are, however Docker names their groups.
cat >"$tmp/path/docker.usage" <<EOF
#!/bin/sh
echo "\$*" >>"$tmp/log"
case "\$*" in
  "info --format {{.CgroupDriver}} {{.CgroupVersion}}") cat "$tmp/cgroup" ;;
  "ps --no-trunc "*) printf '%s\n' "zeta-n2 bbb" "zeta-n1 aaa" ;;
esac
EOF
chmod +x "$tmp/path/docker.usage"
mv "$tmp/path/docker" "$tmp/path/docker.plain"
mv "$tmp/path/docker.usage" "$tmp/path/docker"
for want in "cgroupfs 2|--usage zeta-n1=/cgroup/docker/aaa --usage zeta-n2=/cgroup/docker/bbb --out" \
  "systemd 2|--usage zeta-n1=/cgroup/system.slice/docker-aaa.scope --usage zeta-n2=/cgroup/system.slice/docker-bbb.scope --out"; do
  echo "${want%|*}" >"$tmp/cgroup"
  : >"$tmp/log"
  run || fail "failed: $(cat "$tmp/out")"
  grep -q -- "-v /sys/fs/cgroup:/cgroup:ro .*${want#*|}" "$tmp/log" || fail "does not watch the nodes with ${want%|*}"
done
echo "cgroupfs 1" >"$tmp/cgroup"
: >"$tmp/log"
run || fail "failed: $(cat "$tmp/out")"
if grep -q -- --usage "$tmp/log"; then fail "watches the nodes without cgroup v2"; fi
mv "$tmp/path/docker.plain" "$tmp/path/docker"

# loads: the load generator's runs so far, as SERVER-BUILD SETUP WORKLOADS,
# where the server's build is the directory last given to a node.
loads() {
  sed -nE -e 's|.*--name zeta-n1 .* -v [^ ]*/([^/ ]*):/bin/zeta:ro .*|build \1|p' \
    -e 's/.*--value-size ([0-9]+) .*--connections ([0-9]+) --inflight ([0-9]+) --workload ([^ ]+) .*/\2x\3x\1 \4/p' "$tmp/log" |
    awk '$1 == "build" { b = $2; next } { print b, $0 }'
}
expect() { # what, the expected loads
  [ "$(loads)" = "$2" ] || fail "$1: expected
$2
but ran
$(loads)"
  : >"$tmp/log"
}

# By default the four setups, two rounds of each, W7 and W8 only at 1 KiB.
: >"$tmp/log"
run || fail "failed: $(cat "$tmp/out")"
one="build 32x1x1024 w1,w2,w3,w4,w5,w7,w8,w9
build 32x64x1024 w1,w2,w3,w4,w5,w7,w8,w9
build 32x64x128 w1,w2,w3,w4,w5,w9
build 32x64x16384 w1,w2,w3,w4,w5,w9"
expect "the default run" "$one
$one"

# Two builds take turns, both driven by the second one's zeta-bench. A setup
# that runs none of the workloads is skipped.
cp -R "$tmp/build" "$tmp/newer"
run ZETA_BIN=build,newer ROUNDS=2 SETUPS=8x2x1024,small WORKLOADS=w7 || fail "failed: $(cat "$tmp/out")"
if grep "zeta-bench --target" "$tmp/log" | grep -qv -- "-v $tmp/newer:/bin/zeta:ro"; then fail "two load generators"; fi
expect "two builds" "build 8x2x1024 w7
newer 8x2x1024 w7
build 8x2x1024 w7
newer 8x2x1024 w7"

# Transactions across groups: three groups, and only W7, W7z and W8.
target=zeta3x run ROUNDS=1 SETUPS=typical,small WORKLOADS=w1,w7,w8 || fail "failed: $(cat "$tmp/out")"
[ "$(grep -c -- "--groups 3" "$tmp/log")" = 3 ] || fail "not three nodes with three groups"
expect "across groups" "build 32x1x1024 w7,w8"

# Bash has a variable of its own called GROUPS.
target=zeta1r run ROUNDS=1 SETUPS=typical WORKLOADS=w7 || fail "failed: $(cat "$tmp/out")"
[ "$(grep -o -- "--groups [0-9]*" "$tmp/log" | tr '\n' ' ')" = "--groups 1 --groups 6 " ] || fail "not one group, then six"
expect "over several groups" "build 32x1x1024 w7
build 32x1x1024 w7"

# A fixed rate is one round of `busy`.
run RATE=500 WORKLOADS=w1 || fail "failed: $(cat "$tmp/out")"
grep -q -- "--rate 500 " "$tmp/log" || fail "RATE does not reach the load generator"
expect "a fixed rate" "build 32x64x1024 w1"

# Settings that make no sense are refused before Docker is touched.
refused() { # target, settings...
  if target=$1 run "${@:2}"; then fail "took ${*:2} for $1"; fi
  [ ! -s "$tmp/log" ] || fail "called docker with ${*:2} for $1"
}
refused zeta1 SETUPS=huge
refused zeta1 SETUPS=32x0x1024
refused zeta1 ROUNDS=0
refused zeta1 CONNECTIONS=64
refused zeta1 WORKLOADS=w1,w6
refused postgres RATE=500
refused postgres ZETA_BIN=build,newer

# VARIANTS adds the other ways, on the data already there.
target=postgres run ROUNDS=1 SETUPS=typical WORKLOADS=w1,w8 VARIANTS=1 || fail "failed: $(cat "$tmp/out")"
grep -q -- "--label postgres-1node-advisory .*--workload w8 .*--no-load --order-style advisory " "$tmp/log" ||
  fail "no variants: $(cat "$tmp/log")"
: >"$tmp/log"

# An interrupt ends the run, even if the load generator exits as after a
# failure. The run gets a process group of its own, as from a terminal.
mv "$tmp/path/docker" "$tmp/docker.ok"
cat >"$tmp/path/docker" <<EOF
#!/usr/bin/env bash
"$tmp/docker.ok" "\$@"
[[ "\$*" != *"zeta-bench --target"* ]] || { trap 'exit 255' INT; /bin/sleep 2 & wait; }
EOF
chmod +x "$tmp/path/docker"
set -m
run ROUNDS=1 SETUPS=typical,busy &
pid=$!
set +m
for _ in $(seq 100); do grep -q "zeta-bench --target" "$tmp/log" && break; /bin/sleep 0.1; done
/bin/sleep 0.3
kill -INT -- "-$pid"
rc=0
wait "$pid" || rc=$?
mv "$tmp/docker.ok" "$tmp/path/docker"
[ $rc = 130 ] || fail "an interrupted run ends with $rc: $(cat "$tmp/out")"
[ "$(loads | wc -l)" -eq 1 ] || fail "went on after an interrupt"
: >"$tmp/log"

# A target that fails is reported, and the ones after it still run.
mv "$tmp/path/docker" "$tmp/docker.ok"
cat >"$tmp/path/docker" <<EOF
#!/bin/sh
case "\$*" in *"--value-size 128 "*) exit 1 ;; esac
exec "$tmp/docker.ok" "\$@"
EOF
chmod +x "$tmp/path/docker"
if run ROUNDS=1 SETUPS=small,large WORKLOADS=w1; then fail "a failed target counts as a success"; fi
mv "$tmp/docker.ok" "$tmp/path/docker"
grep -q "FAILED: zeta1 (small, round 1)" "$tmp/out" || fail "does not name the failed target: $(cat "$tmp/out")"
expect "a run with a failure" "build 32x64x16384 w1"

# So is a target if one of its nodes stopped, whatever the load generator says.
mv "$tmp/path/docker" "$tmp/docker.ok"
cat >"$tmp/path/docker" <<EOF
#!/bin/sh
case "\$*" in *status=exited*) echo zeta-n1 ;; "logs --tail"*) echo "No space left on device" ;; esac
exec "$tmp/docker.ok" "\$@"
EOF
chmod +x "$tmp/path/docker"
if run ROUNDS=1 SETUPS=typical WORKLOADS=w1; then fail "a run counts although a node stopped"; fi
mv "$tmp/docker.ok" "$tmp/path/docker"
for want in "NODE STOPPED during zeta-1node: zeta-n1" "No space left on device" "FAILED: zeta1 (typical, round 1)"; do
  grep -qF "$want" "$tmp/out" || fail "does not say \"$want\": $(cat "$tmp/out")"
done
: >"$tmp/log"

# do.sh stops before it creates or contacts any server.
if ZETA_BIN="$tmp/build" scripts/bench/do.sh session zeta1 >"$tmp/out" 2>&1; then fail "do.sh took ZETA_BIN"; fi
grep -q "ZETA_BIN works only with" "$tmp/out" || fail "do.sh does not refuse ZETA_BIN: $(cat "$tmp/out")"

if SETUPS=huge scripts/bench/do.sh session zeta1 >"$tmp/out" 2>&1; then fail "do.sh took SETUPS=huge"; fi
grep -q "SETUPS holds" "$tmp/out" || fail "do.sh does not refuse SETUPS=huge: $(cat "$tmp/out")"

# do.sh takes every target of run.sh: it gets as far as asking for doctl.
printf '#!/bin/sh\nexit 1\n' >"$tmp/path/doctl"
chmod +x "$tmp/path/doctl"
targets=$(sed -nE 's/^(DEFAULT|ALL)_TARGETS="(\$DEFAULT_TARGETS)?(.*)"$/\3/p' scripts/bench/run.sh)
[ "$(echo $targets | wc -w)" -ge 14 ] || fail "found only these targets in run.sh: $targets"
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
  # PD has the replicas that its configuration file asks for, and says that
  # as many stores are up.
  "run "*" --name zeta-pd "*) echo "\$*" | sed -n 's/.*max-replicas = \([0-9]*\).*/\1/p' >"$tmp/replicas" ;;
  *" config show replication") echo "  \"max-replicas\": \$(cat "$tmp/replicas")," ;;
  "exec zeta-pd "*" store") for _ in \$(seq "\$(cat "$tmp/replicas")"); do printf '%s\n' '"state_name": "Up"' '"region_count": 5,'; done ;;
  "exec zeta-pd "*" region") echo '{"count":5,"regions":[]}' ;;
  *" region check "*) echo '{"count":0,"regions":[]}' ;;
esac
EOF
cp "$tmp/path/sleep" "$tmp/remote/sleep"
chmod +x "$tmp/remote/ssh" "$tmp/remote/docker"
printf '%s\n' "client load -" "db1 one -" "db2 two -" "db3 three -" >"$tmp/servers/hosts"
: >"$tmp/log"
env -i PATH="$tmp/remote:$PATH" HOME=/nonexistent BENCH_REMOTE="$tmp/servers" BIN="$tmp/build" BUILD=0 ROUNDS=1 SETUPS=busy \
  "$tmp/repo/scripts/bench/run.sh" mariadb galera3 tikv tikv3 fdb </dev/null >"$tmp/out" 2>&1 ||
  fail "the remote run failed: $(cat "$tmp/out")"

# on SERVER PATTERN: that server, and no other, was sent the command.
on() {
  local got
  got=$(grep -- "$2" "$tmp/log" | cut -d' ' -f1 | sort -u || true)
  [ "$got" = "$1" ] || fail "sent to '$got' instead of $1: $2"
}
for c in maria:one maria2:two maria3:three pd:one tikv:one tikv1:one tikv2:two tikv3:three fdb:one; do
  on "${c#*:}" "docker run -d --name zeta-${c%:*} "
  on "${c#*:}" "docker volume create --label zeta-bench zeta-${c%:*}-data *\$"
done
on load "docker run --rm --init --name zeta-client "
on load "docker volume create --label zeta-bench zeta-client-data"
# The load generator cannot see the counters of other servers.
if grep -q -- --usage "$tmp/log"; then fail "watches nodes on other servers"; fi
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
# It runs one process per core, and its client as many network threads as the
# load generator has cores.
on one "docker run .* --name zeta-fdb .*seq 4500 \$((4500 + 2 - 1))"
on load "CLIENT_THREADS_PER_VERSION=4 .*--target fdb "
# Each of the five targets has a row for each of the four servers.
python3 - "$tmp"/repo/bench-results/*.servers.ndjson <<'EOF' || fail "the servers' rows are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
targets = ["mariadb", "galera3", "tikv", "tikv3", "fdb"]
want = [(t, s) for t in targets for s in ("client", "db1", "db2", "db3")]
assert [(r["run_target"], r["server"]) for r in rows] == want, rows
assert all(r["fsync_max_ms"] >= r["fsync_p99_ms"] >= r["fsync_p50_ms"] > 0 for r in rows), rows
assert all(0 <= r["steal_pct"] <= 100 for r in rows), rows
EOF
