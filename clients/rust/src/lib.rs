//! Rust client for Zeta's native protocol (SPEC R-WIRE-1).
//!
//! A [`Client`] holds one multiplexed TCP connection to each node it talks
//! to. The cluster is split into ranges, each led by some node; the client
//! learns how many on connecting, and sends each request to the leader of
//! the range holding its keyspace (`zeta_proto::request_range`). It is
//! cheap to clone, and any number of tasks can issue requests concurrently;
//! responses are matched to requests by id and may complete out of order.

mod conn;
mod route;
mod session;
mod subscribe;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::ops::Bound;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use zeta_core::{
    ChangesPage, ChangesRequest, Error, IndexDef, Record, ScanPage, ScanRequest, Tuple, Txn,
    TxnOutcome, WriteOp, WriteOutcome,
};
use zeta_proto::{self as wire, pb};

use conn::Conn;
use route::{unavailable, unexpected};
use session::Session;
pub use subscribe::{Event, SubscribeFrom, Subscription};
pub use zeta_core::{
    Component, Condition, IndexKey, ScanItem, decode_number, encode_number, tuple,
};

/// One node of the cluster, as the meta range's leader knows it
/// (R-REPL-4b).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// Its place among its peers.
    pub slot: u64,
    /// Where peers reach it; empty if unknown.
    pub addr: String,
    /// The zone it reported; empty if none.
    pub zone: String,
    /// Removed from the cluster.
    pub removed: bool,
    /// A voter of the meta range.
    pub member: bool,
    /// The meta range's leader heard from it recently.
    pub live: bool,
}

/// A handle to a Zeta cluster. Cheap to clone; any number of tasks can issue
/// requests concurrently over one multiplexed connection per node.
///
/// Requests follow `NotLeader` redirects and survive failover within their
/// deadline (R-HA-3). Reads are retried freely. Writes and transactions are
/// sent in a client session (R-API-6), one per range, registered on the
/// range's first write, so a
/// write whose outcome is unknown is retried too, and takes effect exactly
/// once. Only if no answer comes before the deadline, or the session
/// expires after a send, does a write fail with `UnknownOutcome`: it may or
/// may not have been applied. After any other error it was not, except in
/// part by [`Client::load`] and [`Client::delete_range`].
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
    timeout: Duration,
    read_mode: ReadMode,
}

/// How fresh a read must be (R-CONS-3). Every mode but `Strong` may be
/// served by any replica fresh enough for it, and otherwise by the leader:
/// a read never fails for freshness (R-CONS-5).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum ReadMode {
    /// Serializable, and sees every write acknowledged before it began.
    #[default]
    Strong,
    /// Sees this client's own writes and never goes back in time from
    /// what it has read: at or after [`Client::session_ts`] (R-CONS-6).
    Session,
    /// A consistent snapshot no older than this.
    Bounded(Duration),
    /// A consistent snapshot at exactly this timestamp.
    AsOf(u64),
}

struct Shared {
    seeds: Vec<String>,
    /// The latest timestamp any request of this client was served at
    /// (R-CONS-6).
    session_ts: AtomicU64,
    next_seed: AtomicUsize,
    /// Live nodes in the client's zone, to which reads in every mode but
    /// `Strong` go ([`Client::prefer_zone`]); empty for any node.
    near: Mutex<Vec<String>>,
    /// The cluster's ranges, learned on connecting.
    ranges: AtomicU32,
    /// Open connections, by node address.
    conns: Mutex<HashMap<String, Conn>>,
    /// Each range's leader, as last heard.
    leaders: Mutex<Vec<Option<String>>>,
    /// Each keyspace's range, as a node reported it. A keyspace never
    /// moves until ranges split, so an entry never goes stale. At most
    /// [`MAX_PLACEMENTS`] entries.
    placements: Mutex<HashMap<String, u32>>,
    /// The client session in each range, once registered.
    sessions: Mutex<HashMap<u32, Session>>,
    /// One registration at a time.
    registering: Mutex<HashMap<u32, Arc<tokio::sync::Mutex<()>>>>,
    /// A sequence number was released.
    seq_freed: Notify,
}

/// About how much of a bulk write goes in one request: well below what a
/// server accepts, and no more than one log entry takes.
const BATCH_BYTES: usize = 4 << 20;
/// Batches of a [`Client::load`] in flight at once.
const LOAD_IN_FLIGHT: usize = 4;

impl Client {
    /// Connect to a single server (or a cluster through one seed address).
    pub async fn connect(addr: SocketAddr) -> Result<Client, Error> {
        Self::connect_cluster(&[addr.to_string()]).await
    }

    /// Connect to a cluster. `seeds` are any of its nodes' client
    /// addresses; the client finds the leader by itself.
    pub async fn connect_cluster(seeds: &[String]) -> Result<Client, Error> {
        if seeds.is_empty() {
            return Err(Error::InvalidArgument("no seed addresses".into()));
        }
        let client = Client {
            shared: Arc::new(Shared {
                seeds: seeds.to_vec(),
                next_seed: AtomicUsize::new(0),
                near: Mutex::new(Vec::new()),
                session_ts: AtomicU64::new(0),
                ranges: AtomicU32::new(1),
                conns: Mutex::new(HashMap::new()),
                leaders: Mutex::new(vec![None]),
                placements: Mutex::new(HashMap::new()),
                sessions: Mutex::new(HashMap::new()),
                registering: Mutex::new(HashMap::new()),
                seq_freed: Notify::new(),
            }),
            timeout: Duration::from_secs(5),
            read_mode: ReadMode::Strong,
        };
        // Learn the ranges, and fail fast if no seed is reachable at all.
        let mut last = None;
        for _ in 0..seeds.len() {
            match client.topology().await {
                Ok(()) => return Ok(client),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one seed was tried"))
    }

    /// A handle with a different request deadline (R-API-3).
    pub fn with_timeout(&self, timeout: Duration) -> Client {
        Client {
            timeout,
            ..self.clone()
        }
    }

    /// A handle whose reads use `mode` (R-CONS-3). It shares this one's
    /// session: what either writes or reads, the other's `Session` reads
    /// see.
    pub fn with_read_mode(&self, mode: ReadMode) -> Client {
        Client {
            read_mode: mode,
            ..self.clone()
        }
    }

    /// The latest timestamp any request of this client, or of a handle
    /// cloned from it, was served at: a write's commit, or a read's
    /// snapshot (R-CONS-4, R-CONS-6). It spans every range, so a range
    /// idle for a while may need to catch up before it can serve a read
    /// at it.
    pub fn session_ts(&self) -> u64 {
        self.shared.session_ts.load(Ordering::Acquire)
    }

    /// Create a keyspace; whether it keeps a change feed is the cluster's
    /// default (R-CDC-5).
    pub async fn create_keyspace(&self, name: &str, indexes: &[IndexDef]) -> Result<(), Error> {
        self.create_keyspace_with(name, indexes, None).await
    }

    /// Create a keyspace that keeps a change feed or not, as `changes` says,
    /// or as the cluster's default if `None` (R-CDC-5).
    pub async fn create_keyspace_with(
        &self,
        name: &str,
        indexes: &[IndexDef],
        changes: Option<bool>,
    ) -> Result<(), Error> {
        self.call(pb::request::Op::CreateKeyspace(pb::CreateKeyspaceRequest {
            name: name.into(),
            indexes: wire::index_defs_to_pb(indexes),
            changes,
        }))
        .await
        .map(|_| ())
    }

    pub async fn create_index(&self, keyspace: &str, index: &IndexDef) -> Result<(), Error> {
        self.call(pb::request::Op::CreateIndex(pb::CreateIndexRequest {
            keyspace: keyspace.into(),
            index: Some(pb::IndexDef {
                name: index.name.clone(),
                unique: index.unique,
            }),
        }))
        .await
        .map(|_| ())
    }

    /// Send reads in every mode but `Strong` to the live nodes in `zone`,
    /// the zone this client runs in, rather than to any node: they are
    /// nearest (R-CONS-3). A replica there that is not fresh enough still
    /// sends the read on to the leader. The nodes are listed once, now:
    /// call again to see nodes that joined or left since. With no live
    /// node in `zone`, or an empty one, reads go to any node. Returns how
    /// many nodes are near. It applies to every clone of this client.
    pub async fn prefer_zone(&self, zone: &str) -> Result<usize, Error> {
        let near: Vec<String> = if zone.is_empty() {
            Vec::new()
        } else {
            self.nodes()
                .await?
                .into_iter()
                .filter(|n| n.zone == zone && n.live && !n.removed && !n.addr.is_empty())
                .map(|n| n.addr)
                .collect()
        };
        let n = near.len();
        *self.shared.near.lock().expect("client lock") = near;
        Ok(n)
    }

    /// The cluster's nodes, as the meta range's leader knows them
    /// (R-REPL-4b).
    pub async fn nodes(&self) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::List, vec![], "")
            .await
    }

    /// Remove nodes from the cluster for good: every range takes their
    /// replicas out and never adds them back, until they are admitted
    /// again (R-REPL-4b). Refused if the nodes left would not hold a live
    /// majority. Returns the nodes after the change; their replicas leave
    /// soon after, one change at a time.
    pub async fn remove_nodes(&self, slots: &[u64]) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::Remove, slots.to_vec(), "")
            .await
    }

    /// Admit removed nodes again. A node comes back with empty data, as a
    /// new replica (R-REPL-4b).
    pub async fn admit_nodes(&self, slots: &[u64]) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::Admit, slots.to_vec(), "")
            .await
    }

    /// Remove every node that reported zone `zone` (R-HA-5), as
    /// [`Client::remove_nodes`] does.
    pub async fn evacuate_zone(&self, zone: &str) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::Evacuate, vec![], zone)
            .await
    }

    async fn nodes_call(
        &self,
        action: pb::nodes_request::Action,
        slots: Vec<u64>,
        zone: &str,
    ) -> Result<Vec<Node>, Error> {
        let op = pb::request::Op::Nodes(pb::NodesRequest {
            action: action as i32,
            slots,
            zone: zone.into(),
        });
        match self.call(op).await? {
            pb::response::Result::Nodes(n) => Ok(n
                .nodes
                .into_iter()
                .map(|n| Node {
                    slot: n.slot,
                    addr: n.addr,
                    zone: n.zone,
                    removed: n.removed,
                    member: n.member,
                    live: n.live,
                })
                .collect()),
            _ => Err(unexpected()),
        }
    }

    /// Any single write operation.
    pub async fn write(&self, op: &WriteOp) -> Result<WriteOutcome, Error> {
        match self.call(wire::write_op_to_pb(op)).await? {
            pb::response::Result::Write(w) => {
                wire::write_outcome_from_pb(w).map_err(|_| unexpected())
            }
            _ => Err(unexpected()),
        }
    }

    /// Many records of one keyspace in this handle's read mode, all at one
    /// snapshot, in the order of `pks`: each the record or `None`
    /// (R-API-8). At most [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS).
    pub async fn get_many(
        &self,
        keyspace: &str,
        pks: &[Tuple],
    ) -> Result<Vec<Option<Record>>, Error> {
        if pks.len() > zeta_core::limits::MAX_BATCH_OPS {
            return Err(Error::LimitExceeded("batch size"));
        }
        let mut out = Vec::with_capacity(pks.len());
        let mut at = self.clone();
        while out.len() < pks.len() {
            let op = pb::request::Op::GetMany(pb::GetManyRequest {
                keyspace: keyspace.into(),
                pks: pks[out.len()..].iter().map(wire::tuple_to_pb).collect(),
            });
            let (r, ts) = at.call_ts(op).await?;
            let pb::response::Result::GetMany(g) = r else {
                return Err(unavailable("unexpected response type"));
            };
            if g.records.is_empty() {
                return Err(unavailable("a batched read answered nothing"));
            }
            for r in g.records {
                out.push(r.record.map(wire::record_from_pb).transpose()?);
            }
            // The rest, once values filled a response, at the same snapshot.
            at = self.with_read_mode(ReadMode::AsOf(ts));
        }
        Ok(out)
    }

    /// Many single writes, in any keyspaces, each with its own result in
    /// the order of `ops` (R-API-8). Not atomic as a group: use
    /// [`Client::txn`] for that. Each is executed at most once (R-API-6).
    /// The writes of each range go in one request, or in several of about
    /// 4 MiB. At most [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS).
    ///
    /// An error in place of the list means that none of them was sent.
    pub async fn write_many(
        &self,
        ops: &[WriteOp],
    ) -> Result<Vec<Result<WriteOutcome, Error>>, Error> {
        if ops.len() > zeta_core::limits::MAX_BATCH_OPS {
            return Err(Error::LimitExceeded("batch size"));
        }
        let deadline = Instant::now() + self.timeout;
        let mut by_range: std::collections::BTreeMap<u32, Vec<(usize, pb::request::Op)>> =
            std::collections::BTreeMap::new();
        for (i, op) in ops.iter().enumerate() {
            let op = wire::write_op_to_pb(op);
            let range = self.range(&op, deadline).await?;
            by_range.entry(range).or_default().push((i, op));
        }
        let mut out: Vec<Option<Result<WriteOutcome, Error>>> = Vec::new();
        out.resize_with(ops.len(), || None);
        for (range, ops) in by_range {
            if let Err(e) = self.write_many_in(range, &ops, &mut out, deadline).await {
                // The writes answered before it keep their answers.
                for (i, _) in &ops {
                    out[*i].get_or_insert_with(|| Err(e.clone()));
                }
            }
        }
        // Invariant: `write_many_in` answers every operation it was given,
        // or fails.
        Ok(out
            .into_iter()
            .map(|r| r.expect("every write answered"))
            .collect())
    }

    /// Load many writes: batches of up to
    /// [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS) and a few
    /// megabytes, some in flight at once, through the log like any write (R-API-8). Stops at the
    /// first write that fails, and returns its error; the writes before
    /// it, and some after, may have been applied. Returns how many were
    /// written.
    pub async fn load(&self, ops: impl IntoIterator<Item = WriteOp>) -> Result<u64, Error> {
        // Without the keys, as `write_many` splits what is too large.
        let size = |op: &WriteOp| op.longest_value() + 128;
        let mut ops = ops.into_iter().peekable();
        let mut flight = tokio::task::JoinSet::new();
        let mut written = 0u64;
        loop {
            while flight.len() < LOAD_IN_FLIGHT {
                let mut batch: Vec<WriteOp> = Vec::new();
                let mut bytes = 0;
                while batch.len() < zeta_core::limits::MAX_BATCH_OPS
                    && let Some(op) =
                        ops.next_if(|op| batch.is_empty() || bytes + size(op) <= BATCH_BYTES)
                {
                    bytes += size(&op);
                    batch.push(op);
                }
                if batch.is_empty() {
                    break;
                }
                let c = self.clone();
                flight.spawn(async move { c.write_many(&batch).await });
            }
            let Some(done) = flight.join_next().await else {
                return Ok(written);
            };
            let results =
                done.map_err(|e| Error::UnknownOutcome(format!("a load batch failed: {e}")))??;
            for r in results {
                r?;
                written += 1;
            }
        }
    }

    /// Delete every record of `keyspace` whose primary key falls within
    /// `start` and `end`, with the prefix semantics of a scan, in steps of
    /// at most [`MAX_BATCH_OPS`](zeta_core::limits::MAX_BATCH_OPS) records
    /// (R-API-8). Not atomic: a record written into the range behind the
    /// steps survives. Returns how many it deleted. After any error, some
    /// may have been deleted; it is safe to call again.
    pub async fn delete_range(
        &self,
        keyspace: &str,
        start: Bound<Tuple>,
        end: Bound<Tuple>,
    ) -> Result<u64, Error> {
        let end = wire::bound_to_pb(&end);
        let mut start = start;
        let mut deleted = 0u64;
        loop {
            let op = pb::request::Op::DeleteRange(pb::DeleteRangeRequest {
                keyspace: keyspace.into(),
                start: Some(wire::bound_to_pb(&start)),
                end: Some(end.clone()),
            });
            let pb::response::Result::DeleteRange(d) = self.call(op).await? else {
                return Err(unexpected());
            };
            deleted += u64::from(d.deleted);
            match d.next {
                Some(next) => start = wire::bound_from_pb(Some(next))?,
                None => return Ok(deleted),
            }
        }
    }

    /// Delete every record of `keyspace` whose primary key starts with
    /// `prefix` ([`Client::delete_range`]).
    pub async fn delete_prefix(&self, keyspace: &str, prefix: &Tuple) -> Result<u64, Error> {
        self.delete_range(
            keyspace,
            Bound::Included(prefix.clone()),
            Bound::Included(prefix.clone()),
        )
        .await
    }

    /// A transaction (R-TXN-1): if every condition holds, its operations
    /// are applied in order, all or nothing. An aborted transaction is an
    /// `Ok` outcome that says which parts failed (R-TXN-4).
    ///
    /// One whose keyspaces lie in several ranges is not sent again once it
    /// may have run, as it could then be applied twice: if its answer is
    /// lost, it fails with `UnknownOutcome` at once.
    pub async fn txn(&self, txn: &Txn) -> Result<TxnOutcome, Error> {
        match self
            .call(pb::request::Op::Txn(wire::txn_to_pb(txn)))
            .await?
        {
            pb::response::Result::Txn(t) => wire::txn_outcome_from_pb(t).map_err(|_| unexpected()),
            _ => Err(unexpected()),
        }
    }

    /// Write a record as given, whether it exists or not: this value, no
    /// index keys and no expiry, whatever it had before (R-API-11).
    /// Returns the new version. [`Client::update`] keeps the index keys.
    pub async fn put(
        &self,
        keyspace: &str,
        pk: Tuple,
        value: impl Into<Vec<u8>>,
    ) -> Result<u64, Error> {
        let op = put_op(keyspace, pk, value, Some(vec![]), None, None);
        self.written(&op).await
    }

    /// [`Client::put`] of a record that is gone once `ttl` has passed, to
    /// the millisecond (R-API-9). A later `put` without a time to live
    /// makes it permanent. [`Client::set_ttl`] changes only the time to live.
    pub async fn put_with_ttl(
        &self,
        keyspace: &str,
        pk: Tuple,
        value: impl Into<Vec<u8>>,
        ttl: Duration,
    ) -> Result<u64, Error> {
        let op = put_op(keyspace, pk, value, Some(vec![]), None, Some(ttl_ms(ttl)));
        self.written(&op).await
    }

    /// Create a record (R-API-11). Returns its version; fails with
    /// `AlreadyExists` if there is one with this key.
    pub async fn insert(
        &self,
        keyspace: &str,
        pk: Tuple,
        value: impl Into<Vec<u8>>,
    ) -> Result<u64, Error> {
        let cond = Some(Condition::NotExists);
        let op = put_op(keyspace, pk, value, Some(vec![]), cond, None);
        self.written(&op).await.map_err(|e| match e {
            Error::ConditionFailed { .. } => Error::AlreadyExists("record".into()),
            e => e,
        })
    }

    /// Replace an existing record's value and keep its index keys
    /// (R-API-11). It then never expires. Returns the new version; fails
    /// with `NotFound` if there is no such record.
    pub async fn update(
        &self,
        keyspace: &str,
        pk: Tuple,
        value: impl Into<Vec<u8>>,
    ) -> Result<u64, Error> {
        let op = put_op(keyspace, pk, value, None, Some(Condition::Exists), None);
        self.written(&op).await.map_err(|e| match e {
            Error::ConditionFailed { .. } => Error::NotFound,
            e => e,
        })
    }

    /// Let an existing record expire once `ttl` has passed from now, whenever
    /// it was to expire before, or never if `None` (R-API-10). Its value,
    /// keys and version stay. Returns the version; fails with `NotFound` if
    /// the record is missing or has expired.
    pub async fn set_ttl(
        &self,
        keyspace: &str,
        pk: Tuple,
        ttl: Option<Duration>,
    ) -> Result<u64, Error> {
        let op = WriteOp::SetTtl {
            keyspace: keyspace.into(),
            pk,
            ttl_ms: ttl.map(ttl_ms),
            cond: None,
        };
        self.written(&op).await
    }

    /// The version the record has after `op`.
    async fn written(&self, op: &WriteOp) -> Result<u64, Error> {
        match self.write(op).await? {
            WriteOutcome::Written { version } => Ok(version),
            _ => Err(unexpected()),
        }
    }

    /// Add `delta` to a record whose value is a 64-bit integer (see
    /// [`encode_number`]), keeping the sum within `[min, max]`; a missing
    /// record counts as zero (R-API-7). Returns the record's new version and
    /// value.
    pub async fn add(
        &self,
        keyspace: &str,
        pk: Tuple,
        delta: i64,
        min: Option<i64>,
        max: Option<i64>,
    ) -> Result<(u64, i64), Error> {
        let op = WriteOp::Add {
            keyspace: keyspace.into(),
            pk,
            delta,
            min,
            max,
            cond: None,
            ttl_ms: None,
        };
        match self.write(&op).await? {
            WriteOutcome::Added { version, value } => Ok((version, value)),
            _ => Err(unexpected()),
        }
    }

    pub async fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>, Error> {
        let op = pb::request::Op::Get(pb::GetRequest {
            keyspace: keyspace.into(),
            pk: Some(wire::tuple_to_pb(pk)),
        });
        self.record(op).await
    }

    pub async fn get_by(
        &self,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<Option<Record>, Error> {
        let op = pb::request::Op::GetBy(pb::GetByRequest {
            keyspace: keyspace.into(),
            index: index.into(),
            key: Some(wire::tuple_to_pb(key)),
        });
        self.record(op).await
    }

    async fn record(&self, op: pb::request::Op) -> Result<Option<Record>, Error> {
        match self.call(op).await? {
            pb::response::Result::Get(g) => g.record.map(wire::record_from_pb).transpose(),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// A page of a scan. It can hold fewer records than `req.limit`, or
    /// even none (R-API-9): only one without a cursor is the last.
    pub async fn scan(&self, req: &ScanRequest) -> Result<ScanPage, Error> {
        let op = pb::request::Op::Scan(pb::ScanRequest {
            keyspace: req.keyspace.clone(),
            index: req.index.clone().unwrap_or_default(),
            start: Some(wire::bound_to_pb(&req.start)),
            end: Some(wire::bound_to_pb(&req.end)),
            reverse: req.reverse,
            limit: req.limit,
            cursor: req
                .cursor
                .clone()
                .map(bytes::Bytes::from)
                .unwrap_or_default(),
        });
        match self.call_ts(op).await? {
            (pb::response::Result::Scan(s), ts) => Ok(ScanPage {
                ts,
                items: s
                    .items
                    .into_iter()
                    .map(wire::scan_item_from_pb)
                    .collect::<Result<_, _>>()?,
                cursor: if s.cursor.is_empty() {
                    None
                } else {
                    Some(s.cursor.to_vec())
                },
            }),
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// One page of a keyspace's change feed (R-CDC-1), from any replica.
    pub async fn changes(&self, req: &ChangesRequest) -> Result<ChangesPage, Error> {
        let op = pb::request::Op::Changes(wire::changes_request_to_pb(req));
        match self.call(op).await? {
            pb::response::Result::Changes(p) => wire::changes_page_from_pb(p),
            _ => Err(unavailable("unexpected response type")),
        }
    }
}

/// A put of `value`; `keys` as in [`WriteOp::Put`].
fn put_op(
    keyspace: &str,
    pk: Tuple,
    value: impl Into<Vec<u8>>,
    keys: Option<Vec<IndexKey>>,
    cond: Option<Condition>,
    ttl_ms: Option<u64>,
) -> WriteOp {
    WriteOp::Put {
        keyspace: keyspace.into(),
        pk,
        value: value.into(),
        keys,
        cond,
        ttl_ms,
    }
}

/// A time to live as sent; one too long for the field is over the limit.
fn ttl_ms(ttl: Duration) -> u64 {
    ttl.as_millis().try_into().unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;
    use prost::Message;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A server that answers every other request with what `answer`
    /// returns. Of its two ranges, 1 holds the keyspace "far", and 0 the
    /// others. It is busy the first three times it is asked for "late".
    async fn fake_server(
        answer: impl FnMut(pb::request::Op) -> pb::response::Result + Send + 'static,
    ) -> std::net::SocketAddr {
        fake_node(answer, |_| true).await
    }

    /// A fake server whose topology `edit` changes, or returns false for no
    /// answer at all.
    async fn fake_node(
        mut answer: impl FnMut(pb::request::Op) -> pb::response::Result + Send + 'static,
        mut edit: impl FnMut(&mut pb::TopologyResponse) -> bool + Send + 'static,
    ) -> std::net::SocketAddr {
        use pb::request::Op;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut late = 0;
        tokio::spawn(async move {
            // One connection at a time: the client keeps one per node.
            while let Ok((mut s, _)) = listener.accept().await {
                loop {
                    let mut prefix = wire::FramePrefix::default();
                    let len = loop {
                        let Ok(b) = s.read_u8().await else { break 0 };
                        if let Some(n) = prefix.push(b).unwrap() {
                            break n;
                        }
                    };
                    if len == 0 {
                        break;
                    }
                    let mut body = vec![0u8; len as usize];
                    s.read_exact(&mut body).await.unwrap();
                    let frame = pb::Frame::decode(&body[..]).unwrap();
                    let Some(pb::frame::Body::Request(req)) = frame.body else {
                        panic!("not a request: {frame:?}");
                    };
                    let result = match req.op.unwrap() {
                        Op::Topology(t) if t.keyspaces == ["late"] && late < 3 => {
                            late += 1;
                            let busy = Error::Unavailable("starting".into());
                            pb::response::Result::Error(wire::error_to_pb(&busy))
                        }
                        Op::Topology(t) => {
                            let mut t = pb::TopologyResponse {
                                ranges: 2,
                                leaders: vec![addr.to_string(); 2],
                                leads: vec![true; 2],
                                max_request_bytes: 0,
                                placements: t
                                    .keyspaces
                                    .into_iter()
                                    .map(|keyspace| pb::Placement {
                                        range: Some(u32::from(keyspace == "far")),
                                        keyspace,
                                    })
                                    .collect(),
                            };
                            if !edit(&mut t) {
                                continue;
                            }
                            pb::response::Result::Topology(t)
                        }
                        Op::RegisterSession(_) => pb::response::Result::Ok(pb::Empty {}),
                        op => answer(op),
                    };
                    let mut buf = BytesMut::new();
                    let resp = pb::Response {
                        result: Some(result),
                        ..Default::default()
                    };
                    wire::response_frame(&mut buf, req.id, resp);
                    s.write_all(&buf).await.unwrap();
                }
            }
        });
        addr
    }

    /// A node checks limits before it looks for a remembered reply, and may
    /// have a lower one than the node that ran an earlier attempt: such a
    /// write has an unknown outcome. One refused at first has not run.
    // spec: R-API-5, R-API-6, R-DATA-8
    #[tokio::test]
    async fn a_retry_over_a_limit_may_have_been_applied() {
        let error = |e: Error| pb::response::Result::Error(wire::error_to_pb(&e));
        let mut calls = 0;
        let addr = fake_server(move |op| {
            calls += 1;
            let r = match calls {
                1 | 5 => error(Error::Unavailable("stopping".into())),
                _ => error(Error::LimitExceeded("value size")),
            };
            match op {
                pb::request::Op::WriteMany(w) => {
                    assert_eq!(w.ops.len(), 1);
                    pb::response::Result::WriteMany(pb::WriteManyResponse {
                        results: vec![pb::Response {
                            result: Some(r),
                            ..Default::default()
                        }],
                    })
                }
                _ => r,
            }
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let op = WriteOp::Delete {
            keyspace: "k".into(),
            pk: Tuple(vec![]),
            cond: None,
        };
        let refused = Err(Error::LimitExceeded("value size"));
        let r = c.write(&op).await;
        assert!(matches!(r, Err(Error::UnknownOutcome(_))), "{r:?}");
        assert_eq!(c.write(&op).await, refused);
        let op = [op];
        let r = c.write_many(&op).await.unwrap();
        assert_eq!(r[0], refused);
        let r = c.write_many(&op).await.unwrap();
        assert!(matches!(r[0], Err(Error::UnknownOutcome(_))), "{r:?}");
    }

    fn put(len: usize) -> WriteOp {
        WriteOp::Put {
            keyspace: "k".into(),
            pk: Tuple(vec![]),
            value: vec![1; len],
            keys: None,
            cond: None,
            ttl_ms: None,
        }
    }

    fn written() -> pb::response::Result {
        let o = WriteOutcome::Written { version: 1 };
        pb::response::Result::Write(wire::write_outcome_to_pb(o))
    }

    /// A node that does not lead the range may take less than its leader:
    /// a large request goes on to the leader, once there is one, and only
    /// the leader refuses it.
    // spec: R-DATA-8, R-WIRE-1
    #[tokio::test]
    async fn only_the_leader_refuses_a_large_request() {
        const LARGE: usize = 11 << 20;
        let leader = fake_node(
            |_| written(),
            |t| {
                t.max_request_bytes = 12 << 20;
                true
            },
        )
        .await;
        let mut asked = 0;
        let follower = fake_node(
            |op| panic!("sent to the follower: {op:?}"),
            move |t| {
                // Known only after an election.
                asked += 1;
                let known = if asked > 3 {
                    leader.to_string()
                } else {
                    String::new()
                };
                t.leaders = vec![known; 2];
                t.leads = vec![false; 2];
                true
            },
        )
        .await;
        let c = Client::connect(follower).await.unwrap();
        c.write(&put(LARGE)).await.unwrap();
        let refused = c.write(&put(13 << 20)).await;
        assert_eq!(refused, Err(Error::LimitExceeded("request size")));
    }

    /// A node that does not say what it takes holds a large request up for
    /// its own deadline, not for that of another one that asked before.
    // spec: R-API-3, R-API-5
    #[tokio::test]
    async fn asking_for_the_request_limit_keeps_the_deadline() {
        let silent = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s = silent.clone();
        let addr = fake_node(|_| written(), move |_| !s.load(Ordering::Relaxed)).await;
        let c = Client::connect(addr).await.unwrap();
        c.write(&put(1)).await.unwrap();
        silent.store(true, Ordering::Relaxed);
        let patient = c.clone().with_timeout(Duration::from_secs(60));
        let patient = tokio::spawn(async move { patient.write(&put(11 << 20)).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let start = Instant::now();
        let c = c.with_timeout(Duration::from_millis(300));
        let r = c.write(&put(11 << 20)).await;
        // Either says that it did not run.
        assert!(
            matches!(r, Err(Error::DeadlineExceeded | Error::Unavailable(_))),
            "{r:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(5));
        patient.abort();
    }

    /// Each write of a batch ends as one sent alone would: one refused
    /// before it ran goes again, in a new session once the old one has
    /// expired; one that may have run when the session expired has an
    /// unknown outcome, and is never reported as if it had not run.
    // spec: R-API-5, R-API-6, R-API-8
    #[tokio::test]
    async fn a_batched_write_ends_as_a_single_one_would() {
        let refused = |e: Error| pb::response::Result::Error(wire::error_to_pb(&e));
        let written = |version| {
            pb::response::Result::Write(wire::write_outcome_to_pb(WriteOutcome::Written {
                version,
            }))
        };
        let mut calls = 0;
        let addr = fake_server(move |op| {
            let pb::request::Op::WriteMany(w) = op else {
                panic!("unexpected {op:?}");
            };
            calls += 1;
            let results = match (calls, w.ops.len()) {
                (1, 4) => vec![
                    written(1),
                    refused(Error::Unavailable("no answer".into())),
                    refused(Error::NotLeader { leader: None }),
                    refused(Error::SessionExpired),
                ],
                (2, 2) => vec![
                    refused(Error::SessionExpired),
                    refused(Error::SessionExpired),
                ],
                (3, 2) => vec![written(2), written(3)],
                other => panic!("unexpected batch {other:?}"),
            };
            pb::response::Result::WriteMany(pb::WriteManyResponse {
                results: results
                    .into_iter()
                    .map(|r| pb::Response {
                        result: Some(r),
                        ..Default::default()
                    })
                    .collect(),
            })
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let ops: Vec<WriteOp> = (0..4u64)
            .map(|i| WriteOp::Delete {
                keyspace: "k".into(),
                pk: tuple![i],
                cond: None,
            })
            .collect();
        let out = c.write_many(&ops).await.unwrap();
        assert!(out[0].is_ok(), "{out:?}");
        assert!(matches!(out[1], Err(Error::UnknownOutcome(_))), "{out:?}");
        assert!(out[2].is_ok(), "{out:?}");
        assert!(out[3].is_ok(), "{out:?}");
    }

    fn lost() -> pb::response::Result {
        pb::response::Result::Error(wire::error_to_pb(&Error::Unavailable("no answer".into())))
    }

    /// A schema change is sent again after a lost answer, and the first use
    /// of a keyspace waits for a node that can say where it is.
    // spec: R-API-4, R-API-5
    #[tokio::test]
    async fn schema_changes_and_lookups_are_retried() {
        let mut calls = 0;
        let addr = fake_server(move |_| {
            calls += 1;
            match calls % 2 {
                1 => lost(),
                _ => pb::response::Result::Ok(pb::Empty {}),
            }
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        c.create_keyspace("k", &[]).await.unwrap();
        c.create_index("k", &IndexDef::new("i", false))
            .await
            .unwrap();
        let addr = fake_server(|_| {
            pb::response::Result::Write(wire::write_outcome_to_pb(WriteOutcome::Written {
                version: 1,
            }))
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        c.put("late", tuple![1], "").await.unwrap();
    }

    /// A transaction across ranges is sent once: after a lost answer its
    /// outcome is unknown, as sent again it could be applied twice. One
    /// within a range is sent again in its session.
    // spec: R-API-5, R-API-6, R-PART-5
    #[tokio::test]
    async fn a_transaction_across_ranges_is_not_sent_again() {
        let calls = Arc::new(AtomicU32::new(0));
        let seen = calls.clone();
        let addr = fake_server(move |_| match seen.fetch_add(1, Ordering::Relaxed) {
            0 | 1 => lost(),
            _ => pb::response::Result::Txn(wire::txn_outcome_to_pb(TxnOutcome::Committed(vec![]))),
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let txn = |other: &str| Txn {
            conditions: vec![],
            ops: ["k", other]
                .map(|k| WriteOp::Delete {
                    keyspace: k.into(),
                    pk: tuple![1],
                    cond: None,
                })
                .into(),
        };
        let r = c.txn(&txn("far")).await;
        assert!(matches!(r, Err(Error::UnknownOutcome(_))), "{r:?}");
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        c.txn(&txn("near")).await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    /// A change to the nodes is not sent again after a lost answer; listing
    /// them is.
    // spec: R-API-5
    #[tokio::test]
    async fn node_changes_are_not_sent_again() {
        let calls = Arc::new(AtomicU32::new(0));
        let seen = calls.clone();
        let addr = fake_server(move |_| match seen.fetch_add(1, Ordering::Relaxed) {
            0 | 1 => lost(),
            _ => pb::response::Result::Nodes(pb::NodesResponse::default()),
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let r = c.remove_nodes(&[1]).await;
        assert!(matches!(r, Err(Error::UnknownOutcome(_))), "{r:?}");
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        c.nodes().await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    /// Of a batch that takes two requests, only the writes of the one that
    /// was sent have an unknown outcome.
    // spec: R-API-5, R-API-8
    #[tokio::test]
    async fn unsent_writes_of_a_batch_are_known_not_to_have_run() {
        let addr = fake_server(|_| lost()).await;
        let c = Client::connect(addr).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(500));
        let ops = [1u64, 2].map(|i| WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![i],
            value: vec![0; 3 << 20],
            keys: None,
            cond: None,
            ttl_ms: None,
        });
        let out = c.write_many(&ops).await.unwrap();
        assert!(matches!(out[0], Err(Error::UnknownOutcome(_))), "{out:?}");
        assert_eq!(out[1], Err(Error::DeadlineExceeded));
    }

    /// A server's hint to wait does not keep a call past its deadline.
    // spec: R-API-3
    #[tokio::test]
    async fn a_retry_hint_does_not_outlast_the_deadline() {
        let mut calls = 0;
        let addr = fake_server(move |_| {
            calls += 1;
            match calls {
                1 => lost(),
                _ => pb::response::Result::Error(wire::error_to_pb(&Error::Overloaded {
                    retry_after_ms: Some(60_000),
                })),
            }
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(200));
        let start = Instant::now();
        let r = c.put("k", tuple![1], "").await;
        assert!(matches!(r, Err(Error::UnknownOutcome(_))), "{r:?}");
        assert!(start.elapsed() < Duration::from_millis(900));
    }

    /// A write that may have run and one that was never sent fail with
    /// different errors.
    // spec: R-API-5
    #[tokio::test]
    async fn an_unsent_write_is_known_not_to_have_run() {
        // It stops, listener and all, at the first write.
        let addr = fake_server(|_| panic!("the node dies (expected)")).await;
        let c = Client::connect(addr).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(200));
        let r = c.put("k", tuple![1], "").await;
        assert!(matches!(r, Err(Error::UnknownOutcome(_))), "{r:?}");
        let r = c.put("k", tuple![1], "").await;
        assert!(
            matches!(r, Err(Error::Unavailable(_) | Error::DeadlineExceeded)),
            "{r:?}"
        );
    }

    /// A batch that is refused as a whole when part of it is sent again
    /// keeps the answers it already has.
    // spec: R-API-6, R-API-8
    #[tokio::test]
    async fn a_batch_keeps_the_answers_it_has() {
        let busy = || {
            pb::response::Result::Error(wire::error_to_pb(&Error::Overloaded {
                retry_after_ms: None,
            }))
        };
        let mut first = true;
        let addr = fake_server(move |_| {
            if !std::mem::take(&mut first) {
                return busy();
            }
            let written =
                pb::response::Result::Write(wire::write_outcome_to_pb(WriteOutcome::Written {
                    version: 1,
                }));
            pb::response::Result::WriteMany(pb::WriteManyResponse {
                results: [written, busy(), lost()]
                    .map(|r| pb::Response {
                        result: Some(r),
                        ..Default::default()
                    })
                    .into(),
            })
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let ops: Vec<WriteOp> = (0..3u64)
            .map(|i| WriteOp::Delete {
                keyspace: "k".into(),
                pk: tuple![i],
                cond: None,
            })
            .collect();
        let out = c.write_many(&ops).await.unwrap();
        assert!(out[0].is_ok(), "{out:?}");
        // Refused both times: it did not run.
        assert!(matches!(out[1], Err(Error::Overloaded { .. })), "{out:?}");
        // It may have run the first time.
        assert!(matches!(out[2], Err(Error::UnknownOutcome(_))), "{out:?}");
    }

    /// A subscription whose servers stay busy says so once the client's
    /// timeout is past, rather than waiting on them for ever.
    // spec: R-LAT-2, R-CDC-1
    #[tokio::test]
    async fn a_subscription_gives_up_on_busy_servers() {
        let addr = fake_server(|_| {
            pb::response::Result::Error(wire::error_to_pb(&Error::Overloaded {
                retry_after_ms: None,
            }))
        })
        .await;
        let c = Client::connect(addr).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(200));
        let all = (Bound::Unbounded, Bound::Unbounded);
        let mut sub = c
            .subscribe(&["k"], all.0, all.1, SubscribeFrom::Beginning)
            .await
            .unwrap();
        let r = tokio::time::timeout(Duration::from_secs(10), sub.next()).await;
        assert!(matches!(r, Ok(Err(Error::Overloaded { .. }))), "{r:?}");
    }
}
