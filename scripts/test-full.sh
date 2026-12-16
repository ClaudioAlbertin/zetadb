#!/usr/bin/env bash
# Full tier (SPEC §10.1): run at the end of a development session.
# Budget: 60 min. Needs Docker for the benchmarks.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/test-quick.sh
# Randomized and crash tests at 20x the seeds.
ZETA_TEST_SCALE=20 cargo test --release -p zeta-core --test model_based --test crash --test lsm
ZETA_TEST_SCALE=20 cargo test --release -p zeta-replica
# Benchmarks against Postgres, Redis, SQLite and TiKV.
scripts/bench-stage2.sh 20 200000 64
