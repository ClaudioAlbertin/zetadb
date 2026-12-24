#!/usr/bin/env bash
# The randomized and crash tests at 20x the seeds. This is the part of the
# full tier (SPEC §10.1) that needs no Docker; test-full.sh runs it after the
# quick tier, and CI runs it weekly and on pull requests
# that change the code it tests.
set -euo pipefail
cd "$(dirname "$0")/.."
# Temporary files in memory, sparing the disk (scripts/ramdisk.sh).
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
ZETA_TEST_SCALE=20 cargo test --release -p zeta-core --test model_based --test crash --test lsm
ZETA_TEST_SCALE=100 cargo test --release -p zeta-core --test coord --test cross
ZETA_TEST_SCALE=20 cargo test --release -p zeta-replica
