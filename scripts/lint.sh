#!/usr/bin/env bash
# Formatting, lints and the checks that need no server: part of the quick tier
# (scripts/test-quick.sh).
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE=${PROFILE:-quick}
# Temporary files in memory, sparing the disk (scripts/ramdisk.sh).
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
cargo fmt --all --check
python3 deploy/observability/dashboard.py --check
scripts/bench/test.sh
cargo clippy --all-targets --profile "$PROFILE" -- -D warnings
