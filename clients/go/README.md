# Zeta's Go client

```bash
go get github.com/ClaudioAlbertin/zetadb/clients/go
```

```go
import zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
```

The guide is [docs/client-go.md](../../docs/client-go.md), and
[examples/tour](examples/tour/main.go) shows most of the API at work.

It offers what the [Rust client](../rust) does, with the same guarantees
(SPEC R-WIRE-6). A change to one changes the other in the same commit: see
"Client libraries" in [CLAUDE.md](../../CLAUDE.md).

`internal/zetapb` is generated from the protocol's schema by
`scripts/gen-go-proto.sh`. `scripts/test-go.sh` runs all the checks, against
a server built from this checkout; `go test` alone skips those that need
one.
