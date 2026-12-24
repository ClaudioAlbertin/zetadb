#!/usr/bin/env bash
# Quick tier (SPEC §10.1): run after every significant change. Budget: 5 min.
set -euo pipefail
cd "$(dirname "$0")/.."
# Temporary files in memory, sparing the disk (scripts/ramdisk.sh).
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
cargo fmt --all --check
python3 deploy/observability/dashboard.py --check
cargo clippy --all-targets --release -- -D warnings
cargo test --release --workspace
# The Go client, against the server just built.
scripts/test-go.sh
