#!/usr/bin/env bash
# Benchmark Zeta against other databases (SPEC §4.1, R-PERF-1). Every
# database node runs in a Linux container with the same CPU and memory
# limits, and one load generator (zeta-bench) drives them all with the
# same data and workloads. Every system acknowledges a write only once it
# is durable; each file in targets/ says how that one is set up and what
# its acknowledgement promises.
#
# Usage: scripts/bench/run.sh [TARGET...]
#   With no targets, the default set:
#     zeta1 zeta3 postgres pgsync mariadb redis tikv tikv3 fdb scylla1 scylla3
#   On request only: zeta3x zeta1r zeta3r zeta3p zeta3mem galera3. `all` runs every target.
#
# Settings, as environment variables:
#   SETUPS       the load and value size, run one after another, by name
#                (SPEC §4.1) or as CONNECTIONSxINFLIGHTxBYTES. Default all
#                four:
#                  typical  32x1x1024    an application's connection pool
#                  busy     32x64x1024   as much as the database can do
#                  small    32x64x128
#                  large    32x64x16384
#                On request, for Zeta alone:
#                  disk     32x64x1024, 4,000,000 records on nodes of 1 GiB
#                           with a 256 MiB cache: data that does not fit in
#                           memory. Loading it takes most of the run. With
#                           RATE, set WARMUP=30: until then the host may stall.
#                CONNECTIONS is over all the target's nodes; each keeps
#                INFLIGHT requests out (zeta-bench --help says how each
#                target handles more than one).
#   ROUNDS       default 2: every setup and target runs once per round, so
#                that a drift of the machine meets all of them alike. The
#                table shows the median and the range.
#   WORKLOADS    default w1,w2,w3,w4,w5,w7,w8,w9; also w7z. W7, W7z
#                and W8 run only with values of 1 KiB.
#   DURATION     measured seconds per workload and round (default 20: in
#                less, a database may do none of the work it puts off,
#                such as checkpoints and merges, and look better than it is)
#   WARMUP       unmeasured seconds before each (default 3)
#   RECORDS      default 200000 at 1 KiB, and as many as keep the data
#                near 200 MiB at other sizes
#   RATE         Zeta only: send this many requests per second on schedule,
#                whatever the answers, with latency from when each was due:
#                for steadiness, overload (R-LAT-2) and failover. One
#                round of `busy` unless set otherwise; its connections x
#                in flight cap the requests out at once.
#   VARIANTS=1   also run Postgres's other ways of placing an order (W8):
#                with SERIALIZABLE, and with advisory locks
#   BUILD=0      skip building, use target/linux/release as it is
#   ZETA_BIN     run the binaries in this directory instead, and build
#                nothing: zeta-server, zeta-bench and libfdb_c.so, as
#                scripts/build-linux.sh leaves them in target/linux/stripped.
#                Several, separated by commas, are compared: each round runs
#                every one, all driven by the last one's zeta-bench.
#   ZETA_ARGS    extra zeta-server flags, for experiments
#   PG_DEFAULTS=1, GROUP_COUNTS, MARIA_VERSION, FDB_VERSION: see the target files.
#
# Results go to bench-results/<time>.jsonl, and a table of them is
# printed at the end (zeta-bench report FILE does the same for any file).
# The conditions of the run are printed above it, and kept in
# bench-results/<time>.conditions.txt: quote them with the numbers.
# The field `build` of a zeta-bench result holds the directory of the
# binaries and the first 12 digits of zeta-server's SHA-256.
#
# Caveat: all containers share one host disk and the host's CPUs, so the
# replicas' fsyncs contend with each other in a way they would not on
# separate machines, and the network between them has almost no latency.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
CALLER=$PWD
cd "$HERE/../.."
# shellcheck source=lib.sh
source "$HERE/lib.sh"
use_prebuilt
for f in "$HERE"/targets/*.sh; do
  # shellcheck disable=SC1090
  source "$f"
done

DEFAULT_TARGETS="zeta1 zeta3 postgres pgsync mariadb redis tikv tikv3 fdb scylla1 scylla3"
ALL_TARGETS="$DEFAULT_TARGETS zeta3x zeta1r zeta3r zeta3p zeta3mem galera3"
if [ $# -eq 0 ]; then
  read -ra targets <<< "$DEFAULT_TARGETS"
elif [ "$*" = all ]; then
  read -ra targets <<< "$ALL_TARGETS"
else
  targets=("$@")
fi
for t in "${targets[@]}"; do
  declare -F "run_$t" >/dev/null || { echo "unknown target $t; the targets are: $ALL_TARGETS" >&2; exit 2; }
done
check_settings "${targets[@]}"
[ -z "${CHECK_ONLY:-}" ] || exit 0 # do.sh, before it creates servers
# Docker runs an image for whatever platform it was last pulled for, emulated
# and slow if it is not this machine's.
[ -n "${BENCH_REMOTE:-}" ] ||
  export DOCKER_DEFAULT_PLATFORM=linux/$(docker version --format '{{.Server.Arch}}')

[ "${BUILD:-1}" = 0 ] || scripts/build-linux.sh
start
# An interrupt ends the run, whatever the command it hit makes of it.
trap 'exit 130' INT TERM
failed=()
for round in $(seq 1 "$ROUNDS"); do
  for setup in ${SETUPS//,/ }; do
    use_setup "$setup"
    [ -n "$WORKLOADS" ] || continue
    for t in "${targets[@]}"; do
      for b in "${BUILDS[@]}"; do
        use_build "$b"
        echo "== round $round of $ROUNDS, $setup, $t, build $BUILD_NAME"
        # A target that fails must not cost the results of the others. Not
        # `|| rc=$?`, under which a subshell would run on after an error.
        set +e
        (set -e; trap 'exit 130' INT TERM; run_target "$t")
        rc=$?
        set -e
        [ $rc != 130 ] || exit 130 # interrupted
        if [ $rc != 0 ]; then
          failed+=("$t ($setup, round $round)")
          cleanup
        fi
      done
    done
  done
done
summary "${targets[@]}"
if [ ${#failed[@]} -gt 0 ]; then
  printf 'FAILED: %s\n' "${failed[@]}" >&2
  exit 1
fi
