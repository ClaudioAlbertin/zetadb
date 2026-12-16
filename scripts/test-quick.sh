#!/usr/bin/env bash
# Quick tier (SPEC §10.1): run after every significant change. Budget: 5 min.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo fmt --all --check
cargo clippy --all-targets --release -- -D warnings
cargo test --release --workspace
