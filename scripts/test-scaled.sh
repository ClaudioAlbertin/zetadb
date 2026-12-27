#!/usr/bin/env bash
# The randomized, simulation and crash tests with many times the seeds. This is
# the part of the full tier (SPEC §10.1) that needs no Docker; test-full.sh
# runs it after the quick tier, and CI (.github/workflows/checks.yml) on pull
# requests that change the code it tests, and weekly.
#
# With an argument, only that group: storage, transactions or replication.
set -euo pipefail
cd "$(dirname "$0")/.."
group=${1:-all}
case $group in
  all | storage | transactions | replication) ;;
  *) echo "usage: $0 [storage|transactions|replication]" >&2; exit 2 ;;
esac
# Temporary files in memory, sparing the disk (scripts/ramdisk.sh).
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
run() { [[ $group == all || $group == "$1" ]]; }
if run storage; then
  ZETA_TEST_SCALE=20 cargo test --release -p zeta-core --test model_based --test crash --test lsm
fi
if run transactions; then
  ZETA_TEST_SCALE=100 cargo test --release -p zeta-core --test coord --test cross
  # Ordered groups, which are to replace the locks (proposals/ordered-groups.md).
  ZETA_ORDER=2 cargo test --release -p zeta-server --test e2e
fi
if run replication; then
  ZETA_TEST_SCALE=20 cargo test --release -p zeta-replica
fi
