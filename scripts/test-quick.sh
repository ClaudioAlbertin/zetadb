#!/usr/bin/env bash
# Quick tier (SPEC §10.1): run after every significant change. Budget: 5 min.
set -euo pipefail
cd "$(dirname "$0")/.."
# The build profile: `quick` compiles fast. The full tier sets `release`.
export PROFILE=${PROFILE:-quick}
scripts/lint.sh
scripts/test.sh
