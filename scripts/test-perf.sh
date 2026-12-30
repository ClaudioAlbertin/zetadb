#!/usr/bin/env bash
# Perf tier (SPEC §10.1): the non-functional checks, run only for a change
# that may affect performance, and never as part of routine testing. Needs
# Docker, and runs on its disk, never on a RAM disk: one may serve to try
# something out while optimizing, but an SSD decides (R-PERF-5).
#
#   scripts/test-perf.sh quick AREA   while iterating: Zeta alone, the few
#                                     workloads a change to AREA affects, a
#                                     few minutes. AREA is one of
#                                       reads         W1, W4, W5
#                                       writes        W2, W3, W5
#                                       transactions  W7, W8, in one group
#                                                     and over six
#                                       network       W1, W2, W7
#                                       replication   W2, W7, three nodes
#   scripts/test-perf.sh full         before merging: Zeta alone, one node
#                                     and three, every setup and workload,
#                                     and transactions across groups;
#                                     about an hour
#   scripts/test-perf.sh comparison [TARGET...]
#                                     on request: Zeta and every database it
#                                     is compared with (R-PERF-1), every
#                                     standard workload in the typical and
#                                     busy setup; about 3 hours. The others do
#                                     not change with Zeta, so afterwards run
#                                     only `comparison zeta1 zeta3` on the
#                                     same machine, about half an hour, and
#                                     `zeta-bench report` on both files.
#
# Every tier measures each workload twice, for 20 s: long enough for writes to
# include merges of the storage engine, which come every 6 to 15 s (E-0332). Two
# rounds show whether they agree, no more: set ROUNDS and DURATION higher where
# they do not, or for a small difference.
#
# With BASE=DIR, `quick` and `full` compare with the binaries of an earlier
# build in DIR, a copy of target/linux/stripped, round by round.
#
# The settings of scripts/bench/run.sh pass through the environment. For
# the storage engine alone there is scripts/bench-engines.sh, and for
# failover and growth under load on Kubernetes scripts/k8s-smoke.sh.
set -euo pipefail
base=${BASE:+$(cd "$BASE" && pwd)}
cd "$(dirname "$0")/.."

usage() {
  awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
  exit 2
}

case "${1:-}" in
  quick)
    case "${2:-}" in
      reads) targets=(zeta1) workloads=w1,w4,w5,w9 ;;
      writes) targets=(zeta1) workloads=w2,w3,w5 ;;
      transactions) targets=(zeta1r) workloads=w7,w8 ;;
      network) targets=(zeta1) workloads=w1,w2,w7 ;;
      replication) targets=(zeta3) workloads=w2,w7 ;;
      *) usage ;;
    esac
    export WORKLOADS=${WORKLOADS:-$workloads} SETUPS=${SETUPS:-typical,busy}
    ;;
  full)
    targets=(zeta1 zeta3 zeta3x)
    export WORKLOADS=${WORKLOADS:-w1,w2,w3,w4,w5,w7,w7z,w8,w9}
    ;;
  comparison)
    targets=("${@:2}")
    export SETUPS=${SETUPS:-typical,busy}
    ;;
  *) usage ;;
esac
if [ -n "$base" ]; then
  [ "$1" != comparison ] || { echo "BASE is for quick and full" >&2; exit 2; }
  [ "${BUILD:-1}" = 0 ] || scripts/build-linux.sh
  export ZETA_BIN=$base,$PWD/target/linux/stripped
fi
scripts/bench/run.sh ${targets[@]+"${targets[@]}"}
