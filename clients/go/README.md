# Zeta's Go client

[![Go Reference](https://pkg.go.dev/badge/github.com/ClaudioAlbertin/zetadb/clients/go.svg)](https://pkg.go.dev/github.com/ClaudioAlbertin/zetadb/clients/go)

The Go client for [Zeta](../../README.md), a distributed, strongly consistent
key-value database. Zeta is in early development, and its API can still change.

## Install

It needs Go 1.26 or later:

```bash
go get github.com/ClaudioAlbertin/zetadb/clients/go
```

## Use

The package is called `zeta`. With a server on the default port
([how to start one](../../README.md#quick-start)):

```go
import zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
```

```go
db, err := zeta.Connect(ctx, "127.0.0.1:7400")
if err != nil {
	return err
}
defer db.Close()

// A keyspace, with a unique index.
err = db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email"))
if err != nil {
	return err
}

// A record and its index key, written in one atomic step.
_, err = db.Put(ctx, "users", zeta.Key(1), []byte(`{"name":"Ada"}`),
	zeta.IndexKey("email", "ada@example.com"),
)
if err != nil {
	return err
}

// Found by primary key, or by the unique index.
ada, err := db.Get(ctx, "users", zeta.IndexKey("email", "ada@example.com"))
```

Make one `Client` and share it: any number of goroutines can use it at once.

## Documentation

- The [guide](../../docs/client-go.md) explains each part of the API: keys,
  writes, scans, transactions, read modes, change feeds and errors.
- The [API reference](https://pkg.go.dev/github.com/ClaudioAlbertin/zetadb/clients/go)
  describes every type and function, with examples.
- The [tour](examples/tour/main.go) is a program that uses most of the API.

## Development

This client offers what the [Rust client](../rust) does, with the same
guarantees. A change to one changes the other in the same commit: see "Client
libraries" in [CLAUDE.md](../../CLAUDE.md).

Run all the checks, against a server built from this checkout, from the root of
the repository:

```bash
scripts/test-go.sh
```

`go test ./...` alone skips the tests and examples that need a server.

`internal/zetapb` is generated from the protocol's schema. After a change to the
schema, run `scripts/gen-go-proto.sh`.

To read the reference as your checkout has it, from the root of the repository:

```bash
go doc -C clients/go -http
```
