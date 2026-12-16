#!/usr/bin/env bash
# Full tier (SPEC §10.1): run at the end of a development session.
# Budget: 60 min. Needs Docker for the benchmarks.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/test-quick.sh
scripts/test-scaled.sh
# Benchmarks against Postgres, Redis, SQLite and TiKV.
scripts/bench-stage2.sh 20 200000 64
