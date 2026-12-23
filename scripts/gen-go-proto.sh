#!/usr/bin/env bash
# Generate the Go client's messages from the published schema. With
# --check, change nothing and fail if they are not what it generates.
set -euo pipefail
cd "$(dirname "$0")/.."
out=clients/go/internal/zetapb/zeta.pb.go
pkg=github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# The generator's version is pinned in clients/go/go.mod.
go build -C clients/go -o "$tmp/protoc-gen-go" google.golang.org/protobuf/cmd/protoc-gen-go
protoc --plugin="$tmp/protoc-gen-go" --go_out="$tmp" --go_opt=paths=source_relative \
  --go_opt="Mzeta/v1/zeta.proto=$pkg;zetapb" \
  -I crates/zeta-proto/proto zeta/v1/zeta.proto
# Drop the versions of the tools: that of protoc differs between machines.
grep -vE '^// (versions:$|	protoc)' "$tmp/zeta/v1/zeta.pb.go" > "$tmp/zeta.pb.go"
if [[ "${1:-}" == --check ]]; then
  if ! cmp -s "$tmp/zeta.pb.go" "$out"; then
    echo "$out does not match zeta.proto: run scripts/gen-go-proto.sh, and bring" >&2
    echo "the Go client in step with the Rust one (CLAUDE.md, \"Client libraries\")" >&2
    exit 1
  fi
else
  cp "$tmp/zeta.pb.go" "$out"
fi
