#!/usr/bin/env bash
# The Go client's checks, part of the quick tier (scripts/test-quick.sh):
# generated code in step with the schema, formatting, vet, and its tests,
# with the race detector, against a real server built from this checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE=${PROFILE:-quick}
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
scripts/gen-go-proto.sh --check
# Of the whole workspace, as the tests build it, so that neither rebuilds
# what the other built, but for jemalloc and the server: the tests' jemalloc
# keeps statistics (E-0291).
cargo build --profile "$PROFILE" --workspace --bin zeta-server
ZETA_SERVER="$(cargo metadata --format-version 1 --no-deps |
  sed -E 's/.*"target_directory":"([^"]*)".*/\1/')/$PROFILE/zeta-server"
export ZETA_SERVER
cd clients/go
unformatted=$(gofmt -l .)
[[ -z "$unformatted" ]] || { echo "not gofmt-ed: $unformatted" >&2; exit 1; }
go vet ./...
go test -race -count=1 ./...
