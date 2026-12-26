# Shared by scripts/bench/run.sh and the files in targets/: the settings,
# the containers and the load generator. Each target file defines
# run_<target> functions built from these.

MODE=${MODE:-closed}
# What the caller set, before the defaults: use_value_size derives the
# rest per value size.
WORKLOADS_GIVEN=${WORKLOADS-}
RECORDS_GIVEN=${RECORDS-}
WORKLOADS=${WORKLOADS:-w1,w2,w3,w4,w5,w7,w8}
DURATION=${DURATION:-20}
WARMUP=${WARMUP:-5}
RECORDS=${RECORDS:-200000}
CONNECTIONS=${CONNECTIONS:-64}
INFLIGHT=${INFLIGHT:-1}
BATCH_SIZE=${BATCH_SIZE:-100}
# The standard value sizes are 128, 1024 and 16384 bytes (SPEC §4.1).
VALUE_SIZES=${VALUE_SIZES:-${VALUE_SIZE:-1024}}
VALUE_SIZE=1024
# Every database node gets the same limits; the load generator gets
# CLIENT_CPUS. Remote runs (scripts/bench/do.sh) size them to the servers.
CPUS=${CPUS:-2}
MEM=${MEM:-2g}
CLIENT_CPUS=${CLIENT_CPUS:-4}
NET=zeta-bench
IMG=debian:bookworm-slim
BIN=${BIN:-"$PWD/target/linux/release"}
OUT="bench-results/$(date +%Y%m%d-%H%M%S).jsonl"
# Everything the benchmark creates carries this Docker label, so cleanup
# finds all of it, including what an interrupted run left behind, and
# nothing else.
TAG=zeta-bench
# The targets whose transfers are all or nothing, which run W7 and W7z.
LEDGER_TARGETS="zeta postgres mariadb scylla"
# The targets that run W3b and W3s, many writes per request.
BATCH_TARGETS="zeta"
# W8's other ways of placing an order, each run again after the default.
order_styles() {
  case $1 in
    postgres) echo serializable advisory ;;
  esac
}

check_mode() {
  case $MODE in
    closed | rate:* | slo:*) ;;
    *) echo "MODE is closed, rate:N or slo:MS, not $MODE" >&2; exit 2 ;;
  esac
  local s
  for s in ${VALUE_SIZES//,/ }; do
    [[ $s =~ ^[1-9][0-9]*$ ]] || { echo "VALUE_SIZES holds byte counts, not $s" >&2; exit 2; }
  done
}

# With ZETA_BIN, run the binaries in that directory and build nothing.
use_prebuilt() {
  [ -n "${ZETA_BIN:-}" ] || return 0
  local f
  # libfdb_c.so too: zeta-bench links it, so no target runs without it.
  for f in zeta-server zeta-bench libfdb_c.so; do
    [ -f "$ZETA_BIN/$f" ] || { echo "ZETA_BIN: there is no $f in $ZETA_BIN" >&2; exit 2; }
  done
  BIN=$ZETA_BIN
  BUILD=0
}

# Sets BUILD_NAME, which every result carries: the directory of the binaries
# and the start of zeta-server's SHA-256. The checksum names the file that
# runs, which a commit would not: the checkout may have changed since it
# was built. Results are published, so the directory is shown relative to
# the repository or the home directory.
name_build() {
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
  echo "build: $BUILD_NAME"
}

# Run at value size $1 (bytes): unless set, RECORDS keeps the data near
# 200 MiB, as 200,000 records of 1 KiB, so it stays within the cache at
# every size; and away from 1 KiB only W1-W5 run, the workloads whose
# values have that size (W7 and W8 rows have their own shape).
use_value_size() {
  VALUE_SIZE=$1
  RECORDS=${RECORDS_GIVEN:-$(( 200000 * 1024 / VALUE_SIZE ))}
  if [ -z "$WORKLOADS_GIVEN" ]; then
    if [ "$VALUE_SIZE" = 1024 ]; then
      WORKLOADS=w1,w2,w3,w4,w5,w7,w8
    else
      WORKLOADS=w1,w2,w3,w4,w5
    fi
  fi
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

# An address on the benchmark network.
ip_of() {
  docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"
}

# Run the load generator: run_bench TARGET LABEL [zeta-bench options...]
run_bench() {
  local target=$1 label=$2 w=$WORKLOADS
  shift 2
  if [[ " $LEDGER_TARGETS " != *" $target "* ]]; then
    w=$(echo "$w" | tr ',' '\n' | grep -v '^w7z*$' | paste -sd, - || true)
  fi
  if [[ " $BATCH_TARGETS " != *" $target "* ]]; then
    w=$(echo "$w" | tr ',' '\n' | grep -v '^w3[bs]$' | paste -sd, - || true)
  fi
  [ -n "$w" ] || return 0
  client "$target" "$label" "$w" "$@"
  # W8 again, on the shop the first run left, in each other style.
  if [[ ",$w," == *,w8,* ]]; then
    local style
    for style in $(order_styles "$target"); do
      client "$target" "$label-$style" w8 --no-load --order-style "$style" "$@"
    done
  fi
}

# The load generator: TARGET LABEL WORKLOADS, then zeta-bench flags.
client() {
  local target=$1 label=$2 w=$3
  local mode=()
  shift 3
  case $MODE in
    rate:*) mode=(--rate "${MODE#rate:}") ;;
    slo:*) mode=(--slo-p99 "${MODE#slo:}") ;;
  esac
  # Named, so that cleanup also stops a load generator an interrupted run
  # left behind, which would otherwise write into the next run's servers.
  docker run --rm --name zeta-client --label "$TAG" --network $NET --cpus "$CLIENT_CPUS" \
    -v "$BIN":/bin/zeta:ro -v "$PWD/bench-results":/out -v "$(vol zeta-sqlite-data)":/sqlite \
    -v "$(vol zeta-client-data)":/client -e LD_LIBRARY_PATH=/bin/zeta $IMG \
    /bin/zeta/zeta-bench --target "$target" --label "$label" --build "$BUILD_NAME" --records "$RECORDS" --value-size "$VALUE_SIZE" \
    --duration "$DURATION" --warmup "$WARMUP" --connections "$CONNECTIONS" --inflight "$INFLIGHT" --batch-size "$BATCH_SIZE" \
    --workload "$w" ${mode[@]+"${mode[@]}"} --out "/out/$(basename "$OUT")" "$@"
}

# Put standard input into a file that the load generator sees as
# /client/NAME: client_file NAME
client_file() {
  docker run --rm -i --label "$TAG" -v "$(vol zeta-client-data)":/client $IMG sh -c "cat >/client/$1"
}

# Add standard input, JSON lines, to the results: for a target that does
# not run zeta-bench.
record() {
  cat >>"$OUT"
}

# Run one target. Remote runs also record the state of the servers.
run_target() {
  "run_$1"
}

# The results of this run as tables.
summary() {
  [ -s "$OUT" ] || return 0
  docker run --rm -v "$BIN":/bin/zeta:ro -v "$PWD/bench-results":/out \
    -e LD_LIBRARY_PATH=/bin/zeta $IMG /bin/zeta/zeta-bench report "/out/$(basename "$OUT")"
  echo "results: $OUT"
}

# On remote servers, Docker commands go to the server that holds the
# container they name (scripts/bench/do.sh).
if [ -n "${BENCH_REMOTE:-}" ]; then
  # shellcheck source=remote/docker.sh
  source "$(dirname "${BASH_SOURCE[0]}")/remote/docker.sh"
fi
