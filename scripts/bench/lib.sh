# Shared by scripts/bench/run.sh and the files in targets/: the settings,
# the containers and the load generator. Each target file defines
# run_<target> functions built from these.

# Settings of earlier versions, refused so that none is silently ignored.
for v in MODE CONNECTIONS INFLIGHT VALUE_SIZE VALUE_SIZES; do
  [ -z "${!v:-}" ] || { echo "$v is no longer a setting: use SETUPS, or RATE for a fixed rate (scripts/bench/run.sh)" >&2; exit 2; }
done
RATE=${RATE:-}
if [ -n "$RATE" ]; then
  SETUPS=${SETUPS:-busy} ROUNDS=${ROUNDS:-1}
else
  SETUPS=${SETUPS:-typical,busy,small,large} ROUNDS=${ROUNDS:-2}
fi
# What the caller set; use_setup derives the rest per setup.
WORKLOADS_GIVEN=${WORKLOADS:-w1,w2,w3,w4,w5,w7,w8,w9}
RECORDS_GIVEN=${RECORDS:-}
DURATION=${DURATION:-20}
WARMUP=${WARMUP:-3}
# Every database node gets the same limits; the load generator gets
# CLIENT_CPUS. Remote runs (scripts/bench/do.sh) size them to the servers.
CPUS=${CPUS:-2}
MEM_GIVEN=${MEM:-}
MEM=${MEM:-2g}
# Zeta's block cache, in MiB.
CACHE_GIVEN=${CACHE_MB:-}
CACHE_MB=${CACHE_MB:-1024}
CLIENT_CPUS=${CLIENT_CPUS:-4}
NET=zeta-bench
IMG=debian:bookworm-slim
BIN=${BIN:-"$PWD/target/linux/release"}
# The builds to measure, and the one whose load generator drives them all.
BUILDS=("$BIN")
CLIENT_BIN=$BIN
OUT="bench-results/$(date +%Y%m%d-%H%M%S).jsonl"
# Everything the benchmark creates carries this Docker label, so cleanup
# finds all of it, including what an interrupted run left behind, and
# nothing else.
TAG=zeta-bench
# Refuses settings that make no sense, before anything starts.
check_settings() { # targets...
  local s t
  [[ $ROUNDS =~ ^[1-9][0-9]*$ ]] || { echo "ROUNDS is a number, not $ROUNDS" >&2; exit 2; }
  for s in ${SETUPS//,/ }; do use_setup "$s"; done
  [[ $WORKLOADS_GIVEN =~ ^w([1-5]|7|7z|8|9)(,w([1-5]|7|7z|8|9))*$ ]] ||
    { echo "WORKLOADS holds w1 to w5, w7, w7z, w8 and w9, not $WORKLOADS_GIVEN" >&2; exit 2; }
  # Between databases a fixed rate says little: one that suits the slowest
  # leaves the others idle (E-0306).
  for t in "$@"; do
    [[ $t == zeta* ]] && continue
    [ -z "$RATE" ] || { echo "RATE is for Zeta alone, not $t" >&2; exit 2; }
    [[ ,$SETUPS, != *,disk,* ]] || { echo "the setup disk is for Zeta alone, not $t" >&2; exit 2; }
    [ ${#BUILDS[@]} = 1 ] || { echo "several builds in ZETA_BIN are for Zeta alone, not $t" >&2; exit 2; }
  done
}

# With ZETA_BIN, run the binaries in those directories and build nothing.
use_prebuilt() {
  [ -n "${ZETA_BIN:-}" ] || return 0
  local d f
  BUILDS=()
  for d in ${ZETA_BIN//,/ }; do
    # Relative to the caller's directory; absolute, since Docker takes a
    # relative path for a volume's name.
    d=$(cd "$CALLER" && cd "$d" && pwd)
    # libfdb_c.so too: zeta-bench links it, so no target runs without it.
    for f in zeta-server zeta-bench libfdb_c.so; do
      [ -f "$d/$f" ] || { echo "ZETA_BIN: there is no $f in $d" >&2; exit 2; }
    done
    CLIENT_BIN=$d
    BUILDS+=("$d")
  done
  BUILD=0
}

# Measure the build in a directory. Sets BUILD_NAME, which every result
# carries: the directory of the binaries
# and the start of zeta-server's SHA-256. The checksum names the file that
# runs, which a commit would not: the checkout may have changed since it
# was built. Results are published, so the directory is shown relative to
# the repository or the home directory.
use_build() { # directory
  BIN=$1
  local dir=$BIN sum
  case $dir in
    "$PWD"/*) dir=${dir#"$PWD"/} ;;
    "$HOME"/*) dir="~/${dir#"$HOME"/}" ;;
  esac
  # macOS may have only shasum.
  if command -v sha256sum >/dev/null; then
    sum=$(sha256sum <"$BIN/zeta-server")
  else
    sum=$(shasum -a 256 <"$BIN/zeta-server")
  fi
  BUILD_NAME="$dir zeta-server:${sum:0:12}"
}

# Measure a setup: one of the four that results are published for (SPEC
# §4.1), or CONNECTIONSxINFLIGHTxBYTES. Sets WORKLOADS to those of the
# caller's that it runs, perhaps none: away from 1 KiB only W1-W5 and W9, the
# workloads whose values have that size (W7 and W8 rows have their own
# shape). Unless set, RECORDS keeps the data near 200 MiB, as 200,000
# records of 1 KiB, so it stays within the cache at every size. W9, the last,
# adds as much again for itself.
use_setup() {
  local s=$1 records=
  MEM=${MEM_GIVEN:-2g} CACHE_MB=${CACHE_GIVEN:-1024}
  case $s in
    # The data takes four times the memory.
    disk) s=32x64x1024 records=4000000 MEM=${MEM_GIVEN:-1g} CACHE_MB=${CACHE_GIVEN:-256} ;;
    typical) s=32x1x1024 ;;
    busy) s=32x64x1024 ;;
    small) s=32x64x128 ;;
    large) s=32x64x16384 ;;
  esac
  [[ $s =~ ^([1-9][0-9]*)x([1-9][0-9]*)x([1-9][0-9]*)$ ]] ||
    { echo "SETUPS holds typical, busy, small, large, disk or CONNECTIONSxINFLIGHTxBYTES, not $1" >&2; exit 2; }
  CONNECTIONS=${BASH_REMATCH[1]} INFLIGHT=${BASH_REMATCH[2]} VALUE_SIZE=${BASH_REMATCH[3]}
  RECORDS=${RECORDS_GIVEN:-${records:-$((200000 * 1024 / VALUE_SIZE))}}
  WORKLOADS=$WORKLOADS_GIVEN
  [ "$VALUE_SIZE" = 1024 ] || WORKLOADS=$(only '^w([1-5]|9)$' "$WORKLOADS")
}

# The workloads of a comma-separated list that match a pattern.
only() { # pattern list
  echo "$2" | tr ',' '\n' | grep -E "$1" | paste -sd, - || true
}

# A CPU limit (2, 1.5) as whole cores, rounded up, for programs that are
# told how many to use.
cores() { # cpus
  awk -v c="$1" 'BEGIN { n = int(c); if (n < c) n++; if (n < 1) n = 1; print n }'
}

# A memory limit (2g, 7168m) in MiB.
mebibytes() { # memory
  case $1 in
    *g | *G) awk -v m="${1%[gG]}" 'BEGIN { printf "%d", m * 1024 }' ;;
    *m | *M) echo "${1%[mM]}" ;;
    *) echo "MEM is in g or m, not $1" >&2; exit 2 ;;
  esac
}

cleanup() {
  local c v
  c=$(docker ps -aq --filter "label=$TAG")
  [ -z "$c" ] || docker rm -f $c >/dev/null
  v=$(docker volume ls -q --filter "label=$TAG")
  [ -z "$v" ] || docker volume rm -f $v >/dev/null
}

start() {
  mkdir -p bench-results
  trap cleanup EXIT
  cleanup
  docker network create $NET >/dev/null 2>&1 || true
}

# A labelled volume for a node's data; prints its name. Without standard
# input, which SSH would otherwise read empty on remote runs, taking what
# the caller was to pass on (client_file).
vol() {
  docker volume create --label "$TAG" "$1" </dev/null >/dev/null
  echo "$1"
}

# Start a database node on the benchmark network with the per-node limits:
# node NAME [docker run options...] IMAGE [args...]
node() {
  local name=$1
  shift
  docker run -d --name "$name" --label "$TAG" --network $NET --cpus $CPUS --memory $MEM "$@" >/dev/null
}

# Remove nodes and their data volumes (NAME-data).
stop() {
  local n
  for n in "$@"; do
    docker rm -f "$n" >/dev/null 2>&1 || true
    docker volume rm -f "$n-data" >/dev/null 2>&1 || true
  done
}

# Retry a command once a second until it succeeds:
# wait_for SECONDS WHAT COMMAND...
wait_for() {
  local secs=$1 what=$2
  shift 2
  for _ in $(seq 1 "$secs"); do
    "$@" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "timed out waiting for $what" >&2
  exit 1
}

# Run the load generator: run_bench TARGET LABEL [zeta-bench options...]
run_bench() {
  local target=$1 label=$2
  shift 2
  client "$target" "$label" "$WORKLOADS" "$@"
}

# With VARIANTS=1, run a database's other way of doing some workloads, on the
# data of the run before: run_variant TARGET LABEL WORKLOADS [zeta-bench options...]
run_variant() {
  local target=$1 label=$2 w
  [ -n "${VARIANTS:-}" ] || return 0
  w=$(only "^(${3//,/|})\$" "$WORKLOADS")
  shift 3
  [ -z "$w" ] || client "$target" "$label" "$w" --no-load "$@"
}

# Sets USAGE to the zeta-bench flags that name every database container and
# where the load generator finds what the kernel counts for it: CPU time,
# memory and disk traffic. Not on remote servers, whose counters the load
# generator cannot see, nor where Docker counts in another way (cgroup v1).
usage_args() {
  local name id dir
  USAGE=()
  [ -z "${BENCH_REMOTE:-}" ] || return 0
  case $(docker info --format '{{.CgroupDriver}} {{.CgroupVersion}}') in
    "cgroupfs 2") dir=/cgroup/docker/ID ;;
    "systemd 2") dir=/cgroup/system.slice/docker-ID.scope ;;
    *) echo "CPU, memory and disk use are not recorded: Docker does not use cgroup v2" >&2; return 0 ;;
  esac
  while read -r name id; do
    [ -z "$id" ] || USAGE+=(--usage "$name=${dir/ID/$id}")
  done < <(docker ps --no-trunc --filter "label=$TAG" --format '{{.Names}} {{.ID}}' | sort)
}

# The load generator: TARGET LABEL WORKLOADS, then zeta-bench flags. A
# target may add `docker run` options for it in CLIENT_ENV.
client() {
  local target=$1 label=$2 w=$3
  local mode=()
  shift 3
  [ -z "$RATE" ] || mode=(--rate "$RATE")
  usage_args
  # Named, so that cleanup also stops a load generator an interrupted run
  # left behind, which would otherwise write into the next run's servers.
  # --init, as zeta-bench would ignore an interrupt as process 1.
  docker run --rm --init --name zeta-client --label "$TAG" --network $NET --cpus "$CLIENT_CPUS" \
    -v "$CLIENT_BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    -v "$(vol zeta-client-data)":/client -v /sys/fs/cgroup:/cgroup:ro -e LD_LIBRARY_PATH=/bin/zeta ${CLIENT_ENV[@]+"${CLIENT_ENV[@]}"} $IMG \
    /bin/zeta/zeta-bench --target "$target" --label "$label" --build "$BUILD_NAME" --records "$RECORDS" --value-size "$VALUE_SIZE" \
    --duration "$DURATION" --warmup "$WARMUP" --connections "$CONNECTIONS" --inflight "$INFLIGHT" \
    --workload "$w" ${mode[@]+"${mode[@]}"} ${USAGE[@]+"${USAGE[@]}"} --out "/out/$(basename "$OUT")" "$@"
  all_up "$label"
}

# Fail, with its last words, if a node stopped during the run: its numbers
# are of a database that was partly down. A full disk does that.
all_up() { # label
  local n down
  down=$(docker ps -a --filter "label=$TAG" --filter status=exited --format '{{.Names}}')
  [ -n "$down" ] || return 0
  for n in $down; do
    echo "NODE STOPPED during $1: $n. Its last lines:" >&2
    docker logs --tail 5 "$n" >&2 || true
  done
  return 1
}

# Put standard input into a file that the load generator sees as
# /client/NAME: client_file NAME
client_file() {
  docker run --rm -i --label "$TAG" -v "$(vol zeta-client-data)":/client $IMG sh -c "cat >/client/$1"
}

# Run one target. Remote runs also record the state of the servers.
run_target() {
  "run_$1"
}

# What this run measured and under which conditions, to go with its numbers
# wherever they are quoted.
conditions() { # targets...
  local b s names="" host="rented servers" commit
  for b in "${BUILDS[@]}"; do
    use_build "$b"
    names+="${names:+, }$BUILD_NAME"
  done
  # Prebuilt binaries may be of any commit; their checksums name them.
  if [ -z "${ZETA_BIN:-}" ] && commit=$(git describe --always --dirty 2>/dev/null); then
    names+=" ($commit)"
  fi
  if [ -z "${BENCH_REMOTE:-}" ]; then
    host="$(docker info --format '{{.OperatingSystem}}' 2>/dev/null || true) on $(uname -sm)"
    [ "$(uname)" != Darwin ] || host+=" ($(sysctl -n machdep.cpu.brand_string 2>/dev/null || true))"
  fi
  echo "conditions:"
  echo "  date     $(date +%Y-%m-%d)"
  echo "  targets  $*"
  echo "  build    $names"
  echo "  machine  Docker, $host; all data in Docker volumes"
  echo "  limits   $CPUS CPUs and ${MEM_GIVEN:-2g} for each database node, $CLIENT_CPUS CPUs for the load generator"
  if [ -n "$RATE" ]; then
    echo "  load     $RATE requests a second"
  else
    echo "  load     closed loop"
  fi
  for s in ${SETUPS//,/ }; do
    use_setup "$s"
    echo "  setup    $s: $CONNECTIONS connections, $INFLIGHT requests in flight on each ($((CONNECTIONS * INFLIGHT)) at once), values of $VALUE_SIZE bytes, $RECORDS records, ${WORKLOADS:-no workload}"
    [ "$s" != disk ] || echo "           with $MEM for each database node, of which $CACHE_MB MiB for its cache"
  done
  echo "  length   $ROUNDS rounds of $DURATION s for each workload, after $WARMUP s of warm-up"
}

# The results of this run as tables.
summary() { # targets...
  conditions "$@" | tee "${OUT%.jsonl}.conditions.txt"
  docker run --rm -v "$CLIENT_BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    -e LD_LIBRARY_PATH=/bin/zeta $IMG /bin/zeta/zeta-bench report "/out/$(basename "$OUT")" ||
    echo "no results"
  echo "results: $OUT"
}

# On remote servers, Docker commands go to the server that holds the
# container they name (scripts/bench/do.sh).
if [ -n "${BENCH_REMOTE:-}" ]; then
  # shellcheck source=remote/docker.sh
  source "$(dirname "${BASH_SOURCE[0]}")/remote/docker.sh"
fi
