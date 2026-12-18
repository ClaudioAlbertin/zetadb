#!/usr/bin/env bash
# Perf tier (SPEC §10.1): the non-functional checks, run only for a change
# that may affect performance, and never as part of routine testing. Needs
# Docker. Each benchmark is a script of its own, so run just the ones that
# matter for a change:
#   scripts/bench-stage2.sh   W1-W7 on three nodes, against Postgres, Redis,
#                             SQLite and TiKV (R-PERF-1)
#   scripts/bench-engines.sh  the storage engine against RocksDB and others
#   scripts/k8s-smoke.sh      failover and growth under load on Kubernetes
# Every workload always runs. After a change to Zeta only Zeta is
# measured (the other systems did not change); `all` adds them, for a
# full comparison. Arguments go to bench-stage2.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
export WORKLOADS=w1,w2,w3,w4,w5,w7,w7z
case "${1:-}" in
  "") scripts/bench-stage2.sh 20 200000 64 zeta1,zeta3 ;;
  all) scripts/bench-stage2.sh 20 200000 64 ;;
  *) scripts/bench-stage2.sh "$@" ;;
esac
