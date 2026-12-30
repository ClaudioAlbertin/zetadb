<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo/zetadb-mark-dark.svg">
  <img src="assets/logo/zetadb-mark-light.svg" alt="" height="96">
</picture>

# Zeta

[![Checks](https://github.com/ClaudioAlbertin/zetadb/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/ClaudioAlbertin/zetadb/actions/workflows/checks.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/ClaudioAlbertin/zetadb/clients/go.svg)](https://pkg.go.dev/github.com/ClaudioAlbertin/zetadb/clients/go)
[![Docker image](https://img.shields.io/badge/docker-ghcr.io-2496ED?logo=docker&logoColor=white)](https://github.com/ClaudioAlbertin/zetadb/pkgs/container/zetadb)
[![Helm chart](https://img.shields.io/badge/helm-ghcr.io-0F1689?logo=helm&logoColor=white)](https://github.com/ClaudioAlbertin/zetadb/pkgs/container/charts%2Fzeta)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Zeta is a distributed, strongly consistent key-value database, built to be the
primary system of record for modern applications. It is designed for high
throughput and low, steady latency. By default, it confirms a write only once a
majority of its copies have it on disk.

[Website](https://zetadb.io) ·
[Quick start](#quick-start) ·
[Go guide](docs/client-go.md) ·
[Rust guide](docs/client-rust.md) ·
[Running a cluster](docs/cluster.md) ·
[Benchmarks](BENCHMARKS.md) ·
[Roadmap](ROADMAP.md)

> [!WARNING]
> **Zeta is in early development and not ready for production.** There are no
> backups, authentication or TLS yet, and formats and APIs still change
> without notice. See [Status](#status).

## Why Zeta

Most applications store records, find them by key or index, and change several
of them in one transaction. Zeta does exactly that, across many machines, and
leaves out what makes databases unpredictable: query planners, locks held by
clients, and work without limits.

- **Strong consistency.** By default a read sees every write confirmed before
  it. Where slightly older data will do, a read can ask for less and be served
  by any copy that is fresh enough.
- **Transactions across any keys.** A transaction arrives whole, with its
  conditions, and applies completely or not at all. No client ever holds a
  lock.
- **Secondary indexes that are never behind.** A record and its index keys
  change in one atomic write. Unique indexes are enforced.
- **Explicit access paths.** Every read is by key, by index or over a range of
  either, so its cost is known in advance.
- **Change feeds.** Follow every change to a keyspace, with watermarks at which
  your copy matches the database exactly.
- **Survives failures.** With a node in each of three zones and the default
  settings, losing a zone loses no confirmed write, and the others take over by
  themselves.
- **Easy to run.** One binary, close to zero configuration, and a Helm chart
  for Kubernetes.

There is no SQL, and values are opaque bytes: your code owns the schema.

## Quick start

Start a single node, with nothing to build:

```bash
docker run -d --name zeta -p 127.0.0.1:7400:7400 -v zeta:/data ghcr.io/claudioalbertin/zetadb:main
```

Then connect with one of the clients. Both offer the same operations, with the
same guarantees. These examples store a user, and find it by email through a
unique index.

### Go

```bash
go get github.com/ClaudioAlbertin/zetadb/clients/go
```

```go
package main

import (
	"context"
	"fmt"
	"log"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
)

func main() {
	ctx := context.Background()
	db, err := zeta.Connect(ctx, "127.0.0.1:7400")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	err = db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email"))
	if err != nil {
		log.Fatal(err)
	}
	_, err = db.Put(ctx, "users", zeta.Key(1), []byte(`{"name":"Ada"}`),
		zeta.IndexKey("email", "ada@example.com"),
	)
	if err != nil {
		log.Fatal(err)
	}
	ada, err := db.Get(ctx, "users", zeta.IndexKey("email", "ada@example.com"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(ada.Value))
}
```

Read on in the [guide](docs/client-go.md) or the
[API reference](https://pkg.go.dev/github.com/ClaudioAlbertin/zetadb/clients/go).

### Rust

The crate is not on crates.io yet, so take it from this repository. Building it
needs Rust 1.100 or later, and `protoc`.

```bash
cargo add zeta-client --git https://github.com/ClaudioAlbertin/zetadb
```

```bash
cargo add tokio --features rt-multi-thread,macros
```

```rust
use zeta_client::{Client, Error, index_key, key};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let db = Client::connect(["127.0.0.1:7400"]).await?;

    db.create_keyspace("users").unique_index("email").await?;
    db.put("users", key![1], r#"{"name":"Ada"}"#)
        .index_key("email", key!["ada@example.com"])
        .await?;

    let ada = db.get("users", index_key("email", key!["ada@example.com"])).await?;
    if let Some(ada) = ada {
        println!("{}", String::from_utf8_lossy(&ada.value));
    }
    Ok(())
}
```

Read on in the [guide](docs/client-rust.md).

### A cluster

On Kubernetes, the Helm chart starts three nodes, each in its own zone:

```bash
helm install zeta oci://ghcr.io/claudioalbertin/charts/zeta --version 0.0.0-main
```

[Running a Zeta cluster](docs/cluster.md) covers this, local test clusters,
machines you manage yourself, monitoring and day-to-day operation.

## Performance

One Zeta node against one Postgres 17, each in a container with 2 CPUs and
2 GiB, both confirming a write only once it is on disk. Operations per second,
with p99 latency in brackets:

| | Zeta, 32 at once | Postgres, 32 at once | Zeta, 2,048 at once | Postgres, 2,048 at once |
|---|---|---|---|---|
| Place an order (a transaction on contended records) | 16.1 k (4.9 ms) | 2.5 k (148 ms) | 33.2 k (104 ms) | 2.5 k (1,516 ms) |
| Transfer between accounts | 23.6 k (2.8 ms) | 16.5 k (4.1 ms) | 79.2 k (73 ms) | 16.3 k (172 ms) |
| Point read | 143.0 k (0.6 ms) | 94.6 k (0.9 ms) | 296.3 k (35 ms) | 182.6 k (75 ms) |
| Insert with 2 indexes | 27.3 k (2.6 ms) | 16.7 k (4.4 ms) | 110.9 k (53 ms) | 11.8 k (422 ms) |
| Update | 27.1 k (3.0 ms) | 8.0 k (11 ms) | 113.2 k (51 ms) | 9.4 k (272 ms) |
| Mixed, 70% reads | 41.0 k (3.4 ms) | 33.7 k (6.5 ms) | 82.0 k (69 ms) | 37.3 k (95 ms) |
| Scan of 100 records via an index | 10.5 k (5.7 ms) | 10.6 k (68 ms) | 11.5 k (222 ms) | 11.0 k (392 ms) |
| The same with a filter that keeps 10 | 27.2 k (2.3 ms) | 25.4 k (68 ms) | 29.8 k (145 ms) | 28.8 k (206 ms) |

Runs of 20 s on 2026-12-29 and 2026-12-30, with 200,000 records of 1 KiB, over 32
connections with 1 or 64 requests in flight on each. Transactions are
written the way each database's applications usually write them. Write results
vary between runs with the disk's sync latency. [BENCHMARKS.md](BENCHMARKS.md) has the method, the results
on three nodes, and MariaDB, Redis, TiKV, FoundationDB and ScyllaDB.

## How it works

- **Replication.** Data is divided among groups, each a Raft group
  with its own leader. The Raft log is also the write-ahead log, so a
  write is logged once, and many writes share each sync.
- **Reads.** A leader answers strong reads from a lease, without a network round
  trip. Strong scans run on every node that holds the data.
- **Transactions.** Commit timestamps come from hybrid logical clocks, so
  transactions across groups need neither special clocks nor a timestamp
  service.
- **Storage.** Zeta has its own LSM engine. It keeps multiple versions of a
  record for consistent snapshots, and large values in separate blob files, so
  that compaction seldom rewrites them.
- **Limits.** Queues are bounded and requests have deadlines. A node over
  capacity refuses work at once instead of slowing down for everyone.
- **Testing.** The replication, transaction and storage code runs under
  deterministic simulation: whole clusters in one process, with crashes, torn
  writes, network partitions and drifting clocks, all replayable from a seed.

[ARCHITECTURE.md](ARCHITECTURE.md) has the details.

## Status

| Works today | Not there yet |
|---|---|
| Replication and automatic failover | Splitting one keyspace over several groups |
| More nodes than copies: data spreads again as nodes come and go | Backups and point-in-time recovery |
| Transactions across any keys | Authentication and TLS: use a private network only |
| Secondary indexes, records that expire | Clients outside the cluster's Kubernetes namespace |
| Four read modes, three of them served by any fresh replica | |
| Change feeds | |
| Go and Rust clients | |
| Helm chart, metrics, logs and traces | |

Data is divided among groups, each kept on three nodes unless you choose another
number. There is one group for each node at first, and you can change how many while the cluster runs. [ROADMAP.md](ROADMAP.md) has the stages and where each one stands.

## Development

Zeta's code is written **entirely by AI agents**. Humans own the intent, which
is the specification, and approve a short list of high-stakes changes.

| Document | What it is |
|---|---|
| [SPEC.md](SPEC.md) | What Zeta is. It wins over the code and the tests. |
| [ARCHITECTURE.md](ARCHITECTURE.md) | How the code is built today. |
| [EVOLUTION.md](EVOLUTION.md) | Why things are as they are: decisions, discoveries and dead ends. |
| [ROADMAP.md](ROADMAP.md) | The stages and their status. |
| [Issues](https://github.com/ClaudioAlbertin/zetadb/issues) | The concrete next steps, deferred work and known problems. |
| [CLAUDE.md](CLAUDE.md) | The rules agents follow, including how to test and commit. |

Building needs `protoc` and Rust, whose version is pinned in
`rust-toolchain.toml`. The tests also need Go and Python 3. This runs the
formatting checks, the lints and all quick tests, in a few minutes:

```bash
scripts/test-quick.sh
```

To run a server from source:

```bash
cargo run --release -p zeta-server -- --listen 127.0.0.1:7400 --data /tmp/zeta
```

## License

[MIT](LICENSE)
