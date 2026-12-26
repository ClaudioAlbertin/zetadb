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
#     zeta1 zeta3 postgres pgsync mariadb redis sqlite tikv fdb scylla1 scylla3
#   On request only: zeta1r zeta3r zeta3mem galera3 tigerbeetle. `all` runs every target.
#
# Settings, as environment variables:
#   MODE         closed (default): peak throughput, clients waiting for
#                  their answers;
#                rate:N: N requests per second on schedule, latency from
#                  when each was due;
#                slo:MS: rated capacity, the highest rate whose p99 is
#                  within MS ms, and the latency at 80% of it (R-LAT-1).
#                  A search takes up to 12 runs per workload, so pick a
#                  few targets and workloads, and a short DURATION.
#                In the rate modes CONNECTIONS x INFLIGHT caps the
#                requests out at once; raise it to push a target past its
#                capacity and see whether it refuses quickly (R-LAT-2).
#   WORKLOADS    default w1,w2,w3,w4,w5,w7,w8; W7 and W7z run only on the
#                targets that can apply a transfer all or nothing. W8
#                runs on Postgres and MariaDB once per way of placing an
#                order (zeta-bench --help, --order-style). On request only,
#                and on Zeta only: w3b, W3's updates in batches, and w3s, the
#                same updates side by side. Compare them from runs in both
#                orders (w3b,w3s and w3s,w3b), since the second one starts
#                with the compaction the first left behind.
#   BATCH_SIZE   writes per request of w3b and w3s (default 100), whose
#                results count requests, not writes. Keep BATCH_SIZE x
#                INFLIGHT within 1024 and a batch within 4 MiB, or the
#                client splits batches and holds writes back; and that x
#                CONNECTIONS within 16384, or the server refuses some
#   DURATION     measured seconds per run or search step (default 20)
#   WARMUP       unmeasured seconds before each (default 5)
#   VALUE_SIZES  value sizes in bytes, run one after another (default 1024;
#                the standard sizes: VALUE_SIZES=128,1024,16384). Away
#                from 1024 only W1-W5 run, unless WORKLOADS says otherwise.
#   RECORDS      default 200000 at 1 KiB, and as many as keep the data
#                near 200 MiB at other sizes
#   CONNECTIONS  connections to the target (default 64)
#   INFLIGHT     requests each connection keeps out at once (default 1, as
#                from an application's pool; zeta-bench --help says how
#                each target handles more)
#   BUILD=0      skip building, use target/linux/release as it is
#   ZETA_BIN     run the binaries in this directory instead, and build
#                nothing: zeta-server, zeta-bench and libfdb_c.so, as
#                scripts/build-linux.sh leaves them in target/linux/stripped.
#                To compare server builds, copy that directory per build and
#                give every copy the same zeta-bench, so that only the server
#                differs. That zeta-bench must know --build.
#   ZETA_ARGS    extra zeta-server flags, for experiments
#   PG_DEFAULTS=1, RANGES, MARIA_VERSION, FDB_VERSION, TB_VERSION,
#   TB_TRANSFERS: see the target files.
#
# Results go to bench-results/<time>.jsonl, and a table of them is
# printed at the end (zeta-bench report FILE does the same for any file).
# The field `build` of a zeta-bench result holds the directory of the
# binaries and the first 12 digits of zeta-server's SHA-256.
#
# Caveat: all containers share one host disk and the host's CPUs, so the
# replicas' fsyncs contend with each other in a way they would not on
# separate machines, and the network between them has almost no latency.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# Absolute, since Docker takes a relative path for a volume's name.
[ -z "${ZETA_BIN:-}" ] || ZETA_BIN=$(cd "$ZETA_BIN" >/dev/null && pwd)
cd "$HERE/../.."
# shellcheck source=lib.sh
source "$HERE/lib.sh"
for f in "$HERE"/targets/*.sh; do
  # shellcheck disable=SC1090
  source "$f"
done

DEFAULT_TARGETS="zeta1 zeta3 postgres pgsync mariadb redis sqlite tikv fdb scylla1 scylla3"
ALL_TARGETS="$DEFAULT_TARGETS zeta1r zeta3r zeta3mem galera3 tigerbeetle"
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
check_mode
use_prebuilt

[ "${BUILD:-1}" = 0 ] || scripts/build-linux.sh
name_build
start
for size in ${VALUE_SIZES//,/ }; do
  use_value_size "$size"
  for t in "${targets[@]}"; do
    run_target "$t"
  done
done
summary
