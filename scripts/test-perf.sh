#!/usr/bin/env bash
# Perf tier (SPEC §10.1): the non-functional checks, run only for a change
# that may affect performance, and never as part of routine testing. Needs
# Docker. Each benchmark is a script of its own, so run just the ones that
# matter for a change:
#   scripts/bench/run.sh      W1-W8 against Postgres, MariaDB, Redis,
#                             SQLite, TiKV, FoundationDB and ScyllaDB
#                             (R-PERF-1)
#   scripts/bench-engines.sh  the storage engine against RocksDB and others
#   scripts/k8s-smoke.sh      failover and growth under load on Kubernetes
# Every workload always runs, but for w3b and w3s, a batch of writes against
# the same writes side by side (WORKLOADS, scripts/bench/run.sh). After a
# change to Zeta only Zeta is measured (the other systems did not change);
# `all` adds the default comparison set. Other arguments are targets for scripts/bench/run.sh,
# and its settings (MODE, DURATION, ...) pass through the environment.
set -euo pipefail
cd "$(dirname "$0")/.."
export WORKLOADS=${WORKLOADS:-w1,w2,w3,w4,w5,w7,w7z,w8}
case "${1:-}" in
  "") scripts/bench/run.sh zeta1 zeta3 ;;
  all) scripts/bench/run.sh ;;
  *) scripts/bench/run.sh "$@" ;;
esac
