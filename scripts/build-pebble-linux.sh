#!/usr/bin/env bash
# Build bench/pebble (Pebble on engine-compare's workload) for Linux, in a
# Go container. Output: target/linux-engines/pebble-compare. Run it as an
# engine of scripts/bench-engines.sh with ENGINE_BIN set to it and the
# engine name "pebble".
set -euo pipefail
cd "$(dirname "$0")/.."
GO_IMAGE=${GO_IMAGE:-golang:1-bookworm}
mkdir -p target/linux-engines
docker run --rm -v "$PWD":/src -w /src/bench/pebble \
  -v zeta-go-cache:/go/pkg \
  "$GO_IMAGE" \
  bash -c "[ -f go.mod ] || (go mod init zeta/bench/pebble >/dev/null 2>&1 && go get github.com/cockroachdb/pebble/v2@latest); \
           go mod tidy && go build -o /src/target/linux-engines/pebble-compare ."
