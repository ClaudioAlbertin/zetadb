#!/usr/bin/env bash
# Perf tier (SPEC §10.1): the non-functional checks, run only for a change
# that may affect performance, and never as part of routine testing. Needs
# Docker. Each benchmark is a script of its own, so run just the ones that
# matter for a change:
#   scripts/bench-stage2.sh   W1-W7 on three nodes, against Postgres, Redis,
#                             SQLite and TiKV (R-PERF-1)
#   scripts/bench-engines.sh  the storage engine against RocksDB and others
#   scripts/k8s-smoke.sh      failover and growth under load on Kubernetes
# This runs the standard comparison; arguments go to bench-stage2.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
if (($#)); then
  scripts/bench-stage2.sh "$@"
else
  scripts/bench-stage2.sh 20 200000 64
fi
