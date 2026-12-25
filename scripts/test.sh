#!/usr/bin/env bash
# The Rust and Go tests: part of the quick tier (scripts/test-quick.sh).
set -euo pipefail
cd "$(dirname "$0")/.."
export PROFILE=${PROFILE:-quick}
# Temporary files in memory, sparing the disk (scripts/ramdisk.sh).
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
cargo test --profile "$PROFILE" --workspace
# The Go client, against the server just built.
scripts/test-go.sh
