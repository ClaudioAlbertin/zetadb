# Zeta's Rust client

The Rust client for [Zeta](../../README.md), a distributed, strongly consistent
key-value database. Zeta is in early development, and its API can still change.

## Install

The client is async and runs on Tokio. It is not on crates.io yet, so take it
from this repository. Building it needs Rust 1.100 or later, and `protoc`.

```bash
cargo add zeta-client --git https://github.com/ClaudioAlbertin/zetadb
```

```bash
cargo add tokio --features rt-multi-thread,macros
```

## Use

With a server on the default port
([how to start one](../../README.md#quick-start)):

```rust
use zeta_client::{Client, index_key, key};

let db = Client::connect(["127.0.0.1:7400"]).await?;

// A keyspace, with a unique index.
db.create_keyspace("users").unique_index("email").await?;

// A record and its index key, written in one atomic step.
db.put("users", key![1], r#"{"name":"Ada"}"#)
    .index_key("email", key!["ada@example.com"])
    .await?;

// Found by primary key, or by the unique index.
let ada = db.get("users", index_key("email", key!["ada@example.com"])).await?;
```

A `Client` is cheap to clone, and any number of tasks can use it at once.

## Documentation

- The [guide](../../docs/client-rust.md) explains each part of the API: keys,
  writes, scans, transactions, read modes, change feeds and errors.
- The API reference describes every type and method. Cargo builds it from the
  source:

  ```bash
  cargo doc -p zeta-client --no-deps --open
  ```

- The [tour](examples/tour.rs) is a program that uses most of the API.

## Development

This client offers what the [Go client](../go) does, with the same guarantees. A
change to one changes the other in the same commit: see "Client libraries" in
[CLAUDE.md](../../CLAUDE.md).
