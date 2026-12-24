#!/usr/bin/env bash
# Quick tier (SPEC §10.1): run after every significant change. Budget: 5 min.
set -euo pipefail
cd "$(dirname "$0")/.."
# The build profile: `quick` compiles fast. The full tier sets `release`.
export PROFILE=${PROFILE:-quick}
# Temporary files in memory, sparing the disk (scripts/ramdisk.sh).
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
cargo fmt --all --check
python3 deploy/observability/dashboard.py --check
scripts/bench/test.sh
cargo clippy --all-targets --profile "$PROFILE" -- -D warnings
cargo test --profile "$PROFILE" --workspace
# The Go client, against the server just built.
scripts/test-go.sh
