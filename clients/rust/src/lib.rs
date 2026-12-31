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
//! It finds the node that leads the group holding each keyspace, follows the
//! cluster through failovers, and retries what is safe to retry: a write is
//! numbered in a session, so that a retry after a lost answer is never
//! applied twice.
//!
//! Reads and writes are builders, to which options are added: awaiting one runs
//! it, and nothing happens before. Dropping a future stops waiting for its call, but does not undo a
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

pub use admin::{
    Admin, GroupUse, Homes, KeyspaceUse, Node, RegionRisk, Shard, ShardAdvice, ShardReport,
    Together,
};
pub use batch::{Batch, BatchOp, BatchOutcome};
pub use error::{DeleteError, Error, TxnFailure, TxnPart};
pub use reads::{Get, GetMany, Scan, ScanCursor, ScanItem, ScanPage, Span, WithTs};
pub use reads::{index_prefix, index_range, key_prefix, key_range};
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

/// The `timeout` of a call that is built, given where its client is.
macro_rules! timeout {
    ($($client:ident).+) => {
        /// The call takes at most `timeout`, retries included, whether that is
        /// shorter or longer than the client's timeout. It limits the call as a
        /// whole, also one of many requests, which under the client's timeout
        /// can take longer.
        pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
            self.$($client).+.time_call(timeout);
            self
        }
    };
}
pub(crate) use timeout;

/// A handle to a Zeta cluster. It is cheap to clone, and any number of tasks
/// can use it at once: clones, and handles made with [`Client::with_timeout`],
/// [`Client::with_read_mode`], [`Client::with_zone`],
/// [`Client::with_region`] and [`Client::with_trace`], share its connections and session. The
/// connections close with the last of them.
///
/// Every call ends after the client's timeout, 5 seconds unless
/// [`Client::with_timeout`] sets another, retries included. A single call takes
/// its own with `timeout`, as in `db.get(..).timeout(..)`; not so scans,
/// subscriptions and the calls of [`Client::admin`].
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

    /// A handle whose calls take at most `timeout`, retries included, or each of
    /// their requests for [`Client::get_many`], [`Client::delete_range`] and the
    /// reads of a [`Client::batch`]. For one
    /// call only, add `timeout` to the call instead, such as
    /// [`Get::timeout`]. A scan, a subscription and the calls of
    /// [`Client::admin`] take the timeout of the handle that they are made from.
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

    /// A handle whose scans, and reads in every mode but `Strong`, go to the
    /// live nodes in `zone`, the zone this client runs in, which are nearest. While none
    /// there holds the data, they go to those in its region
    /// ([`Client::with_region`]), and otherwise to those in the region of the leader. In a
    /// cluster within one region those are all that hold it. A client that is told no
    /// zone takes it from the environment variable `ZETA_ZONE`, if set. An
    /// empty zone is none.
    pub fn with_zone(&self, zone: &str) -> Client {
        Client {
            raw: self.raw.with_zone(zone),
        }
    }

    /// A handle that knows its region, so that its scans, and reads in every mode
    /// but `Strong`, stay there while a live node in it holds the data
    /// ([`Client::with_zone`]). A client that is told no region takes it from the
    /// environment variable `ZETA_REGION`, if set. An empty region is none. A transaction
    /// across groups that are led in several regions goes to a leader in this one. The nodes
    /// also report from which regions a keyspace is used
    /// ([`Admin::shard_report`](crate::admin::Admin::shard_report)).
    pub fn with_region(&self, region: &str) -> Client {
        Client {
            raw: self.raw.with_region(region),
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

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    /// Every call that is built takes a timeout of its own, which replaces the
    /// client's whether that is longer or shorter, and leaves the client's as
    /// it was.
    // spec: R-API-3
    #[tokio::test]
    async fn a_call_takes_its_own_timeout() {
        let addr = raw::tests::fake_node(|_| None, |_| true).await;
        let db = Client::connect([addr]).await.unwrap();
        let patient = db.with_timeout(Duration::from_secs(60));
        let short = Duration::from_millis(50);
        let begun = Instant::now();
        let late = Err(Error::DeadlineExceeded);
        assert_eq!(
            patient.get("k", key![1]).timeout(short).await,
            late.clone().map(|()| None)
        );
        let many = [key![1], key![2]];
        let got = patient.get_many("k", &many).timeout(short).await;
        assert_eq!(got, late.clone().map(|()| Vec::new()));
        let got = patient.get("k", key![1]).with_ts().timeout(short).await;
        assert_eq!(got.map(drop), late.clone());
        let got = patient.get_many("k", &many).with_ts().timeout(short).await;
        assert_eq!(got.map(drop), late.clone());
        let w = patient.insert("k", key![1], "v").timeout(short).await;
        assert!(matches!(w, Err(Error::UnknownOutcome(_))), "{w:?}");
        let t = patient.txn().op(Op::delete("k", key![1])).timeout(short);
        assert!(matches!(t.await, Err(Error::UnknownOutcome(_))));
        let b = patient.batch().op(Op::get("k", key![1])).timeout(short);
        assert!(matches!(b.await[..], [Err(Error::DeadlineExceeded)]));
        let d = patient.delete_range("k").key_prefix(key![1]).timeout(short);
        assert!(d.await.is_err());
        assert!(patient.create_keyspace("k").timeout(short).await.is_err());
        assert!(patient.create_index("k", "i").timeout(short).await.is_err());
        let took = begun.elapsed();
        assert!(took < Duration::from_secs(30), "took {took:?}");

        // A longer one than the client's, whose own stays.
        let hasty = db.with_timeout(short);
        let long = Duration::from_millis(400);
        let begun = Instant::now();
        let r = hasty.get("k", key![1]).timeout(long).await;
        assert_eq!(r, late.clone().map(|()| None));
        assert!(begun.elapsed() >= long);
        let begun = Instant::now();
        assert_eq!(hasty.get("k", key![1]).await, late.map(|()| None));
        assert!(begun.elapsed() < long);
    }

    /// It limits a call of many requests as a whole.
    // spec: R-API-3
    #[tokio::test]
    async fn its_own_timeout_covers_all_requests_of_a_call() {
        use zeta_proto::pb::{self, request::Op as Asked, response::Result as Answer};
        // Slow to answer, but always in time for one request. The delete has
        // always more to do.
        let addr = raw::tests::fake_server(|op| {
            if matches!(op, Asked::GetMany(_) | Asked::DeleteRange(_)) {
                std::thread::sleep(Duration::from_millis(50));
            }
            if matches!(op, Asked::GetBy(_)) {
                std::thread::sleep(Duration::from_millis(5));
            }
            match op {
                Asked::GetMany(g) => Answer::GetMany(pb::GetManyResponse {
                    records: vec![pb::GetResponse::default(); g.pks.len()],
                }),
                Asked::DeleteRange(d) => Answer::DeleteRange(pb::DeleteRangeResponse {
                    deleted: 1,
                    next: d.start,
                }),
                Asked::GetBy(_) => Answer::Get(pb::GetResponse::default()),
                Asked::Nodes(_) => Answer::Nodes(pb::NodesResponse::default()),
                op => panic!("not asked for: {op:?}"),
            }
        })
        .await;
        let db = Client::connect([addr]).await.unwrap();
        let time = Duration::from_millis(500);
        let limit = Duration::from_secs(20);
        let d = db.delete_range("k").key_prefix(key![1]).timeout(time);
        let d = tokio::time::timeout(limit, d.into_future()).await;
        assert!(d.expect("it ends").is_err());
        // Twenty requests, a second at least.
        let pks = vec![key![1]; 20_000];
        let got = db.get_many("k", &pks).timeout(time).await;
        assert_eq!(got, Err(Error::DeadlineExceeded));
        // 400 requests, two seconds at least, of which 64 are sent at once.
        let gets = (0..400).map(|i| Op::get("k", index_key("i", key![i])));
        let got = db.batch().ops(gets).timeout(time).await;
        assert!(got.contains(&Err(Error::DeadlineExceeded)));
        // Given to a handle, each request has it.
        let db = db.with_timeout(time);
        assert_eq!(db.get_many("k", &pks).await.unwrap().len(), pks.len());
    }
}
