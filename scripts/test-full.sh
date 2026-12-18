#!/usr/bin/env bash
# Full tier (SPEC §10.1): functional tests only, at the end of a
# development session. Budget: 60 min. Benchmarks are the perf tier
# (scripts/test-perf.sh), run only for changes that may affect
# performance.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/test-quick.sh
scripts/test-scaled.sh
