//! The Rust client for Zeta, a distributed key-value database.
//!
//! ```no_run
//! # async fn f() -> Result<(), zeta_client::Error> {
//! use zeta_client::{Client, index_key, key};
//!
//! let db = Client::connect(["zeta-0:7000", "zeta-1:7000"]).await?;
//! db.create_keyspace("users").unique_index("email").await?;
//! db.insert("users", key![1], "Ada").index_key("email", key!["ada@example.com"]).await?;
//! let ada = db.get("users", index_key("email", key!["ada@example.com"])).await?;
//! # Ok(()) }
//! ```
//!
//! A [`Client`] holds one multiplexed connection to each node it talks to.
//! It finds the node that leads the range holding each keyspace, follows the
//! cluster through failovers, and retries what is safe to retry: a write is
//! numbered in a session, so that a retry after a lost answer is never
//! applied twice (except for a transaction across ranges).
//!
//! Calls with options are builders: awaiting one runs it, and nothing happens
//! before. Dropping a future stops waiting for its call, but does not undo a
//! write that was sent.
//!
//! `docs/client-rust.md` in Zeta's repository is the guide.

mod admin;
mod batch;
mod error;
#[doc(hidden)]
pub mod raw;
mod reads;
mod schema;
mod subscribe;
mod types;
mod writes;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

pub use admin::{Admin, Node};
pub use batch::{Batch, BatchOp, BatchOutcome};
pub use error::{DeleteError, Error, TxnFailure, TxnPart};
pub use reads::{Scan, ScanCursor, ScanItem, ScanPage};
pub use schema::{CreateIndex, CreateKeyspace};
pub use subscribe::{Change, Cursor, Event, Subscribe, SubscribeFrom, Subscription, Watermark};
pub use types::{ReadMode, Record, RecordKey, Timestamp, TraceContext, index_key};
pub use writes::{DeleteRange, Op, Txn, Write, WriteOutcome, kind};
#[doc(hidden)]
pub use zeta_core::tuple;
pub use zeta_core::{Component, Condition, IndexKey, Tuple, decode_number, encode_number};

/// A key of these components: `key![42, "invoice"]`. The type of each is part
/// of the key: `key![1u64]` and `key![1]`, a signed integer, are different.
#[macro_export]
macro_rules! key {
    ($($x:expr),* $(,)?) => { $crate::tuple![$($x),*] };
}

/// What awaiting a builder runs.
pub type Call<T, E = Error> = Pin<Box<dyn Future<Output = Result<T, E>> + Send>>;

/// A handle to a Zeta cluster. It is cheap to clone, and any number of tasks
/// can use it at once: clones, and handles made with [`Client::with_timeout`],
/// [`Client::with_read_mode`], [`Client::with_zone`] and
/// [`Client::with_trace`], share its connections and session. The
/// connections close with the last of them.
///
/// Every call ends after the client's timeout, 5 seconds unless
/// [`Client::with_timeout`] sets another, retries included.
#[derive(Clone)]
pub struct Client {
    raw: raw::Client,
}

impl Client {
    /// Connect to a cluster. `seeds` are the client addresses (`host:port`)
    /// of any of its nodes; the client finds the others by itself. Fails if
    /// none can be reached.
    pub async fn connect(seeds: impl IntoIterator<Item = impl ToString>) -> Result<Client, Error> {
        let seeds: Vec<String> = seeds.into_iter().map(|s| s.to_string()).collect();
        let raw = raw::Client::connect_cluster(&seeds).await?;
        Ok(Client { raw })
    }

    /// A handle whose calls take at most `timeout`, retries included.
    pub fn with_timeout(&self, timeout: Duration) -> Client {
        Client {
            raw: self.raw.with_timeout(timeout),
        }
    }

    /// A handle whose reads use `mode`. It shares this one's session: what
    /// either writes or reads, the other's `Session` reads see.
    pub fn with_read_mode(&self, mode: ReadMode) -> Client {
        Client {
            raw: self.raw.with_read_mode(mode.into()),
        }
    }

    /// The latest timestamp any request of this client was served at: a
    /// write's commit, or a read's snapshot. It can go into
    /// [`ReadMode::AsOf`].
    pub fn session_ts(&self) -> Timestamp {
        self.raw.session_ts().into()
    }

    /// A handle whose reads in every mode but `Strong` go to the live nodes
    /// in `zone`, the zone this client runs in, which are nearest. While none
    /// there holds the data, or if the zone is empty, they go to any live
    /// node that does.
    pub fn with_zone(&self, zone: &str) -> Client {
        Client {
            raw: self.raw.with_zone(zone),
        }
    }

    /// A handle whose requests are part of `trace`. If it is sampled and the
    /// cluster has a trace collector, what each request spent its time on is
    /// added to it. A node that logs one of them as slow names the trace, so
    /// that the line can be found from the trace, and the trace from the
    /// line.
    pub fn with_trace(&self, trace: TraceContext) -> Client {
        Client {
            raw: self.raw.with_trace(trace),
        }
    }

    /// The calls that manage the cluster rather than its data.
    pub fn admin(&self) -> Admin {
        Admin {
            raw: self.raw.clone(),
        }
    }
}
