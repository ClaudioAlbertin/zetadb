//! The client in the protocol's own terms, with the types of `zeta-core`:
//! connections, routing, retries and sessions. The public API is a layer on
//! top. This one is for that layer and for the server's tests, which check
//! what the protocol means; it is not part of the API, and may change at any
//! time.

mod conn;
mod route;
mod session;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::ops::Bound;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use prost::Message;
use tokio::sync::Notify;
use zeta_core::limits::MAX_BATCH_OPS;
use zeta_core::{
    ChangesPage, ChangesRequest, Error, IndexDef, Record, ScanPage, ScanRequest, Tuple, Txn,
    TxnOutcome, WriteOp, WriteOutcome,
};
use zeta_proto::{self as wire, pb};

use conn::Conn;
use route::unavailable;
pub(crate) use route::{MAX_RETRY_WAIT, RETRY_PAUSE, unexpected};
use session::Session;

use crate::TraceContext;

/// One node of the cluster, as the meta group's leader knows it
/// (R-REPL-4b).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// Its place among its peers.
    pub slot: u64,
    /// Where peers reach it; empty if unknown.
    pub addr: String,
    /// The zone it reported; empty if none.
    pub zone: String,
    /// The region it reported; empty if none.
    pub region: String,
    /// Removed from the cluster: it is leaving while it has `replicas` or is
    /// a `member`, and out after.
    pub removed: bool,
    /// It has a replica of the meta group, as every node of the cluster does
    /// once it has joined.
    pub member: bool,
    /// The meta group's leader heard from it recently.
    pub live: bool,
    /// How many replicas of the other groups it has, those on their way in
    /// or out included.
    pub replicas: u32,
}

/// A handle to a Zeta cluster. Cheap to clone; any number of tasks can issue
/// requests concurrently over one multiplexed connection per node.
///
/// Requests follow `NotLeader` redirects and survive failover within their
/// deadline (R-HA-3). Reads are retried freely. Writes and transactions are
/// sent in a client session (R-API-6), one per keyspace, registered on the
/// first write to it, so a write whose outcome is unknown is retried too, and takes effect exactly
/// once. Only if no answer comes before the deadline, or the session
/// expires after a send, does a write fail with `UnknownOutcome`: it may or
/// may not have been applied. After any other error it was not, except in
/// part by [`Client::delete_range`].
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
    pub(crate) timeout: Duration,
    /// Whether that is one call's own, which limits all its requests together.
    /// Otherwise each has it anew.
    one_call: bool,
    /// When that one call ends, once it has begun.
    ends: Option<Instant>,
    read_mode: ReadMode,
    /// Where the client runs, if the environment variable `ZETA_ZONE` or the
    /// application said ([`Client::with_zone`]).
    zone: Option<Arc<str>>,
    /// Its region, from `ZETA_REGION` or [`Client::with_region`].
    region: Option<Arc<str>>,
    /// What its requests are part of ([`Client::with_trace`]).
    trace: Bytes,
}

/// What the environment variable `name` says, if anything.
fn said(name: &str) -> Option<Arc<str>> {
    let said = std::env::var(name).ok().filter(|v| !v.is_empty());
    said.map(Into::into)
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

/// The regions that groups are led in, the best first: the first with a node
/// that is up and has what the others have.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Homes {
    /// Of every group that has none of its own. Empty if it does not matter
    /// where they are led: then leaders are spread over all nodes.
    pub cluster: Vec<String>,
    /// Of the groups that have one of their own.
    pub groups: BTreeMap<u32, Vec<String>>,
}

/// A region whose loss would stop groups ([`Client::region_risks`]).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RegionRisk {
    pub region: String,
    /// Group 0 is the one without which nothing can be created or repaired.
    pub groups: Vec<u32>,
}

/// A keyspace's shard: all that is in it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Shard {
    pub keyspace: String,
    /// The group that has it, or had it last if it is just changing hands.
    pub group: u32,
    /// Where it is to go, while it is on its way.
    pub moving_to: Option<u32>,
}

/// What the shards are used for ([`Client::shard_report`]). All rates are per
/// second, estimated from a sample of the requests.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ShardReport {
    /// How far back it goes: ten to twenty minutes, or since the nodes started.
    pub over: Duration,
    /// The keyspaces that transactions use together, most used first, 100 at
    /// most.
    pub together: Vec<Together>,
    pub groups: Vec<GroupUse>,
    /// Moves of one shard that would save work, or take it off the group that
    /// has the most: ten at most, the best first. Each supposes that
    /// nothing else moves.
    pub moves: Vec<ShardAdvice>,
    /// Requests on too many keyspaces, or combinations of them, to tell apart:
    /// they are in none of the other figures.
    pub other: f64,
    /// The nodes that did not say what they counted, by slot.
    pub silent: Vec<u64>,
    /// Where requests come from that only a group's leader can answer, of clients that
    /// know their region ([`Client::with_region`]): the keyspaces used most first,
    /// 100 at most.
    pub from: Vec<KeyspaceUse>,
}

/// Where a keyspace is used, and where it is led.
#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct KeyspaceUse {
    pub keyspace: String,
    pub group: u32,
    /// The region of the node that leads the group; empty if unknown.
    pub led_in: String,
    /// Requests per second from each region, the most first.
    pub regions: Vec<(String, f64)>,
    /// If more come from another region than from the one it is led in: a group
    /// whose home begins with that region. That is its own one if only that is led
    /// elsewhere for now.
    pub nearer: Option<u32>,
    /// It is on its way to another group: `nearer` says nothing.
    pub moving: bool,
}

/// Keyspaces that transactions use together.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Together {
    pub keyspaces: Vec<String>,
    pub transactions: f64,
    /// The groups that have them. The transactions cross if there are several.
    pub groups: Vec<u32>,
}

/// What a group has to do.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct GroupUse {
    pub group: u32,
    pub reads: f64,
    /// Writes and transactions.
    pub writes: f64,
    /// Those of them that cross to other groups.
    pub crossing: f64,
    /// Its part of the work that writes make for all groups, 0 to 1. One that
    /// crosses counts twice in each of its groups.
    pub work: f64,
}

/// A move of a shard that would help, and what it changes.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ShardAdvice {
    pub keyspace: String,
    pub from: u32,
    pub to: u32,
    /// Transactions that cross groups in the whole cluster, now and after it.
    pub crossing: f64,
    pub crossing_after: f64,
    /// The work that writes make for all groups after it, where 1 is what it is
    /// now.
    pub work_after: f64,
    /// How much of that the group with the most has, now and after it.
    pub busiest: f64,
    pub busiest_after: f64,
}

struct Shared {
    seeds: Vec<String>,
    /// The latest timestamp any request of this client was served at
    /// (R-CONS-6).
    session_ts: AtomicU64,
    next_seed: AtomicUsize,
    /// The live nodes and what they hold, for reads that any replica serves.
    nodes: Mutex<LiveNodes>,
    /// The cluster's groups, learned on connecting.
    groups: AtomicU32,
    /// Open connections, by node address.
    conns: Mutex<HashMap<String, Conn>>,
    /// Each group's leader, as last heard.
    leaders: Mutex<Vec<Option<String>>>,
    /// Each keyspace's group, as a node reported it. One that moved since is
    /// noted once a node says so. At most [`MAX_PLACEMENTS`] entries.
    placements: Mutex<HashMap<String, u32>>,
    /// The client session for each keyspace it wrote to, once registered.
    sessions: Mutex<HashMap<Arc<str>, Session>>,
    /// One registration at a time for each.
    registering: Mutex<HashMap<Arc<str>, Arc<tokio::sync::Mutex<()>>>>,
    /// A sequence number was released.
    seq_freed: Notify,
}

/// The cluster's live nodes, as last listed; none until they have been.
struct LiveNodes {
    list: Vec<Node>,
    /// The address of the node that leads each group, for its region; empty where
    /// nobody could tell.
    leaders: Vec<String>,
    /// The slots of the nodes holding each group; empty if unknown.
    holders: Vec<pb::Holders>,
    /// The group of each keyspace that a transaction across several named; none until
    /// the nodes are listed the next time.
    groups: HashMap<String, Option<u32>>,
    /// When to list them again.
    due: Instant,
}

/// About how much of a bulk write goes in one request: well below what a
/// server accepts, and no more than one log entry takes.
const BATCH_BYTES: usize = 4 << 20;
/// The longest a request may take, about 49 days: what the protocol can say.
const MAX_TIMEOUT: Duration = Duration::from_millis(u32::MAX as u64);

impl Client {
    /// The public API over this client's connections and session.
    pub fn api(&self) -> crate::Client {
        crate::Client { raw: self.clone() }
    }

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
                nodes: Mutex::new(LiveNodes {
                    leaders: Vec::new(),
                    list: Vec::new(),
                    holders: Vec::new(),
                    groups: HashMap::new(),
                    due: Instant::now(),
                }),
                session_ts: AtomicU64::new(0),
                groups: AtomicU32::new(1),
                conns: Mutex::new(HashMap::new()),
                leaders: Mutex::new(vec![None]),
                placements: Mutex::new(HashMap::new()),
                sessions: Mutex::new(HashMap::new()),
                registering: Mutex::new(HashMap::new()),
                seq_freed: Notify::new(),
            }),
            timeout: Duration::from_secs(5),
            one_call: false,
            ends: None,
            read_mode: ReadMode::Strong,
            zone: said("ZETA_ZONE"),
            region: said("ZETA_REGION"),
            trace: Bytes::new(),
        };
        // Learn the groups, and fail fast if no seed is reachable at all.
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
            timeout: timeout.min(MAX_TIMEOUT),
            one_call: false,
            ends: None,
            ..self.clone()
        }
    }

    /// Have the call this handle was made for take at most `timeout`, from
    /// its [`Client::begin`] on.
    pub(crate) fn time_call(&mut self, timeout: Duration) {
        self.timeout = timeout.min(MAX_TIMEOUT);
        self.one_call = true;
    }

    /// The call this handle was made for begins.
    pub(crate) fn begin(&mut self) {
        self.ends = self.one_call.then(|| Instant::now() + self.timeout);
    }

    /// When a request made now ends.
    pub(crate) fn deadline(&self) -> Instant {
        self.ends.unwrap_or_else(|| Instant::now() + self.timeout)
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

    /// A handle whose requests are part of this trace (R-OBS-5, R-OBS-6).
    pub fn with_trace(&self, trace: TraceContext) -> Client {
        let mut field = [0; 25];
        field[..16].copy_from_slice(&trace.trace_id);
        field[16..24].copy_from_slice(&trace.span_id);
        field[24] = trace.sampled.into();
        Client {
            trace: Bytes::copy_from_slice(&field),
            ..self.clone()
        }
    }

    /// The latest timestamp any request of this client, or of a handle
    /// cloned from it, was served at: a write's commit, or a read's
    /// snapshot (R-CONS-4, R-CONS-6). It spans every group, so a group
    /// idle for a while may need to catch up before it can serve a read
    /// at it.
    pub fn session_ts(&self) -> u64 {
        self.shared.session_ts.load(Ordering::Acquire)
    }

    /// Create a keyspace; whether it keeps a change feed is the cluster's
    /// default (R-CDC-5).
    pub async fn create_keyspace(&self, name: &str, indexes: &[IndexDef]) -> Result<(), Error> {
        self.create_keyspace_with(name, indexes, None, "").await
    }

    /// Create a keyspace that keeps a change feed or not, as `changes` says,
    /// or as the cluster's default if `None` (R-CDC-5). It goes to a group whose
    /// home begins with region `home`, or if that is empty, to one with the
    /// cluster's home (R-PART-9).
    pub async fn create_keyspace_with(
        &self,
        name: &str,
        indexes: &[IndexDef],
        changes: Option<bool>,
        home: &str,
    ) -> Result<(), Error> {
        self.call(pb::request::Op::CreateKeyspace(pb::CreateKeyspaceRequest {
            name: name.into(),
            indexes: wire::index_defs_to_pb(indexes),
            changes,
            home: home.into(),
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

    /// A handle whose scans, and reads in every mode but `Strong`, go to the
    /// live nodes in `zone` that hold the data, while there are any (R-CONS-3).
    /// Without it, `ZETA_ZONE` names one. An empty zone is none.
    pub fn with_zone(&self, zone: &str) -> Client {
        Client {
            zone: (!zone.is_empty()).then(|| zone.into()),
            ..self.clone()
        }
    }

    /// The same for the region, for when there are none in the zone. If there are
    /// none in the region either, they go to those in the leader's. A transaction
    /// across groups goes to a leader in the region, if there is one.
    pub fn with_region(&self, region: &str) -> Client {
        Client {
            region: (!region.is_empty()).then(|| region.into()),
            ..self.clone()
        }
    }

    /// The cluster's nodes, as the meta group's leader knows them
    /// (R-REPL-4b).
    pub async fn nodes(&self) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::List, vec![], "")
            .await
    }

    /// Remove nodes from the cluster for good (R-REPL-4b). Returns the nodes
    /// after the change, while their replicas still go to other nodes, one
    /// after the other: a node is out, and may be stopped, once it is no
    /// `member` any more. Until then [`Client::admit_nodes`] takes the removal
    /// back. Refused if the nodes left would not hold a live majority of the
    /// cluster, or of the nodes that vote in the meta group.
    pub async fn remove_nodes(&self, slots: &[u64]) -> Result<Vec<Node>, Error> {
        self.nodes_call(pb::nodes_request::Action::Remove, slots.to_vec(), "")
            .await
    }

    /// Admit removed nodes again. A node that was out comes back with empty
    /// data, as a new replica (R-REPL-4b).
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

    /// On how many nodes each group is to be, or on all of them if there are
    /// fewer (R-HA-1).
    pub async fn replication_factor(&self) -> Result<u32, Error> {
        let list = self.nodes_request(pb::NodesRequest::default()).await?;
        match list.replication_factor {
            0 => Err(unavailable("the cluster is still forming")),
            n => Ok(n),
        }
    }

    /// Change the replication factor (R-HA-1). Returns once it is decided;
    /// the groups then get replicas, or give them up, one after the other.
    pub async fn set_replication_factor(&self, replicas: u32) -> Result<(), Error> {
        let req = pb::NodesRequest {
            action: pb::nodes_request::Action::Replicate as i32,
            replication_factor: replicas,
            ..Default::default()
        };
        self.nodes_request(req).await.map(drop)
    }

    /// In how many groups the keyspaces are, or are to be (R-PART-5).
    pub async fn groups(&self) -> Result<u32, Error> {
        let list = self.nodes_request(pb::NodesRequest::default()).await?;
        match list.groups {
            0 => Err(unavailable("the cluster is still forming")),
            n => Ok(n),
        }
    }

    /// Change how many groups the keyspaces are in (R-PART-5). Returns once it
    /// is decided; missing groups then begin, and the keyspaces in any after
    /// these go to them.
    pub async fn set_groups(&self, groups: u32) -> Result<(), Error> {
        let req = pb::NodesRequest {
            action: pb::nodes_request::Action::Groups as i32,
            groups,
            ..Default::default()
        };
        self.nodes_request(req).await.map(drop)
    }

    /// Remove every node that reported region `region`, as
    /// [`Client::remove_nodes`] does.
    pub async fn evacuate_region(&self, region: &str) -> Result<Vec<Node>, Error> {
        let req = pb::NodesRequest {
            action: pb::nodes_request::Action::Evacuate as i32,
            region: region.into(),
            ..Default::default()
        };
        self.changed_nodes(req).await
    }

    /// The regions whose loss would stop groups, by where their replicas are and
    /// which are up. None if the nodes are not in several regions.
    pub async fn region_risks(&self) -> Result<Vec<RegionRisk>, Error> {
        let list = self.nodes_request(pb::NodesRequest::default()).await?;
        let risk = |r: pb::RegionRisk| RegionRisk {
            region: r.region,
            groups: r.groups,
        };
        Ok(list.risks.into_iter().map(risk).collect())
    }

    /// In which regions groups are led (R-PART-9).
    pub async fn homes(&self) -> Result<Homes, Error> {
        let list = self.nodes_request(pb::NodesRequest::default()).await?;
        let all = list.homes.into_iter().map(|h| (h.group, h.regions));
        let mut groups: BTreeMap<u32, Vec<String>> = all.collect();
        Ok(Homes {
            cluster: groups.remove(&0).unwrap_or_default(),
            groups,
        })
    }

    /// Change in which regions groups are led, the best first, or with `None`
    /// for `group` all that have no home of their own (R-PART-9). No region
    /// takes the home away. Returns once it is decided; leaders then go there.
    pub async fn set_home(&self, group: Option<u32>, regions: &[&str]) -> Result<(), Error> {
        if group == Some(0) {
            let what = "group 0 is the meta group, which has the cluster's home";
            return Err(Error::InvalidArgument(what.into()));
        }
        let req = pb::NodesRequest {
            action: pb::nodes_request::Action::Home as i32,
            home: regions.iter().map(|r| r.to_string()).collect(),
            group: group.unwrap_or(0),
            ..Default::default()
        };
        self.nodes_request(req).await.map(drop)
    }

    /// Every keyspace's shard, by name, and which group has it (R-PART-8).
    pub async fn shards(&self) -> Result<Vec<Shard>, Error> {
        let mut out: Vec<Shard> = Vec::new();
        loop {
            let after = out.last().map(|s| s.keyspace.clone()).unwrap_or_default();
            let req = pb::ShardsRequest {
                after,
                ..Default::default()
            };
            let page = match self.call(pb::request::Op::Shards(req)).await? {
                pb::response::Result::Shards(s) => s,
                _ => return Err(unavailable("unexpected response type")),
            };
            let more = page.more && !page.shards.is_empty();
            out.extend(page.shards.into_iter().map(|s| Shard {
                keyspace: s.keyspace,
                group: s.group,
                moving_to: s.moving_to,
            }));
            if !more {
                return Ok(out);
            }
        }
    }

    /// What the shards are used for, and which moves would help (R-OBS-7).
    pub async fn shard_report(&self) -> Result<ShardReport, Error> {
        let req = pb::ShardsRequest {
            r#use: pb::ShardUse::Cluster as i32,
            ..Default::default()
        };
        let r = match self.call(pb::request::Op::Shards(req)).await? {
            pb::response::Result::Shards(s) => s.report,
            _ => None,
        };
        let r = r.ok_or_else(|| unavailable("unexpected response type"))?;
        Ok(ShardReport {
            over: Duration::from_millis(r.over_ms),
            together: r
                .together
                .into_iter()
                .map(|t| Together {
                    keyspaces: t.keyspaces,
                    transactions: t.writes,
                    groups: t.groups,
                })
                .collect(),
            groups: r
                .groups
                .into_iter()
                .map(|g| GroupUse {
                    group: g.group,
                    reads: g.reads,
                    writes: g.writes,
                    crossing: g.crossing,
                    work: g.work,
                })
                .collect(),
            moves: r
                .moves
                .into_iter()
                .map(|m| ShardAdvice {
                    keyspace: m.keyspace,
                    from: m.from,
                    to: m.to,
                    crossing: m.crossing,
                    crossing_after: m.crossing_after,
                    work_after: m.work_after,
                    busiest: m.busiest,
                    busiest_after: m.busiest_after,
                })
                .collect(),
            other: r.other,
            silent: r.silent,
            from: r
                .from
                .into_iter()
                .map(|u| KeyspaceUse {
                    keyspace: u.keyspace,
                    group: u.group,
                    led_in: u.led_in,
                    regions: u
                        .regions
                        .into_iter()
                        .map(|r| (r.region, r.requests))
                        .collect(),
                    nearer: u.nearer,
                    moving: u.moving,
                })
                .collect(),
        })
    }

    /// Move the shard of `keyspace` to `group` (R-PART-8). Returns once it is
    /// there; if it is not by the timeout, it goes on. It is safe to call again.
    pub async fn move_shard(&self, keyspace: &str, group: u32) -> Result<(), Error> {
        let req = pb::ShardsRequest {
            r#move: Some(pb::MoveShard {
                keyspace: keyspace.into(),
                group,
            }),
            ..Default::default()
        };
        match self.call(pb::request::Op::Shards(req)).await? {
            pb::response::Result::Shards(_) => Ok(()),
            _ => Err(unexpected()),
        }
    }

    async fn nodes_call(
        &self,
        action: pb::nodes_request::Action,
        slots: Vec<u64>,
        zone: &str,
    ) -> Result<Vec<Node>, Error> {
        let req = pb::NodesRequest {
            action: action as i32,
            slots,
            zone: zone.into(),
            ..Default::default()
        };
        self.changed_nodes(req).await
    }

    async fn changed_nodes(&self, req: pb::NodesRequest) -> Result<Vec<Node>, Error> {
        let list = self.nodes_request(req).await?;
        Ok(list
            .nodes
            .into_iter()
            .map(|n| Node {
                slot: n.slot,
                addr: n.addr,
                zone: n.zone,
                region: n.region,
                removed: n.removed,
                member: n.member,
                live: n.live,
                replicas: n.replicas,
            })
            .collect())
    }

    async fn nodes_request(&self, req: pb::NodesRequest) -> Result<pb::NodesResponse, Error> {
        let action = req.action();
        match self.call(pb::request::Op::Nodes(req)).await? {
            pb::response::Result::Nodes(n) => Ok(n),
            _ if action == pb::nodes_request::Action::List => {
                Err(unavailable("unexpected response type"))
            }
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
    /// (R-API-8). Any number: they are asked for in several requests, each
    /// with this handle's timeout.
    pub async fn get_many(
        &self,
        keyspace: &str,
        pks: &[Tuple],
    ) -> Result<Vec<Option<Record>>, Error> {
        Ok(self.get_many_ts(keyspace, pks).await?.0)
    }

    /// [`Client::get_many`], with the timestamp of the snapshot read
    /// (R-CONS-4); of no keys, the session's.
    pub async fn get_many_ts(
        &self,
        keyspace: &str,
        pks: &[Tuple],
    ) -> Result<(Vec<Option<Record>>, u64), Error> {
        let mut out = Vec::with_capacity(pks.len());
        let mut at = self.clone();
        let mut snapshot = self.session_ts();
        while out.len() < pks.len() {
            let mut batch = Vec::new();
            let mut bytes = 0;
            for pk in pks[out.len()..].iter().take(MAX_BATCH_OPS) {
                let pk = wire::tuple_to_pb(pk);
                bytes += pk.encoded_len() + 16;
                if bytes > BATCH_BYTES && !batch.is_empty() {
                    break;
                }
                batch.push(pk);
            }
            let asked = batch.len();
            let op = pb::request::Op::GetMany(pb::GetManyRequest {
                keyspace: keyspace.into(),
                pks: batch,
            });
            let (r, ts) = at.call_ts(op).await?;
            let pb::response::Result::GetMany(g) = r else {
                return Err(unavailable("unexpected response type"));
            };
            if g.records.is_empty() || g.records.len() > asked {
                return Err(unavailable("a batched read answered with the wrong count"));
            }
            for r in g.records {
                out.push(r.record.map(wire::record_from_pb).transpose()?);
            }
            // The rest at the same snapshot.
            at = self.with_read_mode(ReadMode::AsOf(ts));
            snapshot = ts;
        }
        Ok((out, snapshot))
    }

    /// Many single writes, in any keyspaces, each with its own result in
    /// the order of `ops` (R-API-8). Not atomic as a group: use
    /// [`Client::txn`] for that. Each is executed at most once (R-API-6).
    /// Any number, but all share this handle's timeout: the writes of each
    /// group go in requests of about 4 MiB, one after another, and those of
    /// all groups at once, so that none waits for another's leader. The
    /// writes of a keyspace this client has not met go on their own, once it
    /// is looked up.
    pub async fn batch(&self, ops: &[WriteOp]) -> Vec<Result<WriteOutcome, Error>> {
        let deadline = self.deadline();
        // By group, or by keyspace if its group is not known yet.
        let mut groups: std::collections::BTreeMap<_, Vec<(usize, pb::request::Op)>> =
            std::collections::BTreeMap::new();
        for (i, op) in ops.iter().enumerate() {
            let op = wire::write_op_to_pb(op);
            let ks = wire::request_keyspace(&op).unwrap_or_default();
            let group = self.placement(ks);
            let unknown = group.is_none().then(|| ks.to_string());
            groups.entry((group, unknown)).or_default().push((i, op));
        }
        let mut flight = tokio::task::JoinSet::new();
        for ops in groups.into_values() {
            let c = self.clone();
            flight.spawn(async move { c.write_group(ops, deadline).await });
        }
        let mut out: Vec<Option<Result<WriteOutcome, Error>>> = Vec::new();
        out.resize_with(ops.len(), || None);
        while let Some(done) = flight.join_next().await {
            for (i, r) in joined(done) {
                out[i] = Some(r);
            }
        }
        // None: its task was canceled with the runtime.
        let lost = || Err(Error::UnknownOutcome("a batched write was lost".into()));
        out.into_iter().map(|r| r.unwrap_or_else(lost)).collect()
    }

    /// Writes that all go to the first one's group, each with its place and
    /// its result.
    async fn write_group(
        &self,
        ops: Vec<(usize, pb::request::Op)>,
        deadline: Instant,
    ) -> Vec<(usize, Result<WriteOutcome, Error>)> {
        let (places, ops): (Vec<_>, Vec<_>) = ops.into_iter().unzip();
        let ops: Vec<_> = ops.into_iter().enumerate().collect();
        let mut out = vec![None; ops.len()];
        let r = match self.group(&ops[0].1, deadline).await {
            Ok(group) => self.batch_in(group, &ops, &mut out, deadline).await,
            Err(e) => Err(e),
        };
        // Invariant: `batch_in` answers every operation it was given,
        // or fails. The writes answered before that keep their answers.
        let missing = || Err(r.clone().expect_err("every write answered"));
        let results = out.into_iter().map(|r| r.unwrap_or_else(missing));
        places.into_iter().zip(results).collect()
    }

    /// Delete every record of `keyspace` whose primary key falls within
    /// `start` and `end`, with the prefix semantics of a scan, in steps of
    /// at most 1000 records
    /// (R-API-8). Not atomic: a record written into the range behind the
    /// steps survives. Returns how many it deleted, and so does an error; it
    /// is safe to call again.
    pub async fn delete_range(
        &self,
        keyspace: &str,
        start: Bound<Tuple>,
        end: Bound<Tuple>,
    ) -> Result<u64, (u64, Error)> {
        let end = wire::bound_to_pb(&end);
        let mut start = start;
        let mut deleted = 0u64;
        loop {
            let op = pb::request::Op::DeleteRange(pb::DeleteRangeRequest {
                keyspace: keyspace.into(),
                start: Some(wire::bound_to_pb(&start)),
                end: Some(end.clone()),
            });
            let d = match self.call(op).await {
                Ok(pb::response::Result::DeleteRange(d)) => d,
                Ok(_) => return Err((deleted, unexpected())),
                Err(e) => return Err((deleted, e)),
            };
            deleted += u64::from(d.deleted);
            match d.next {
                Some(next) => {
                    start = wire::bound_from_pb(Some(next)).map_err(|_| (deleted, unexpected()))?
                }
                None => return Ok(deleted),
            }
        }
    }

    /// A transaction (R-TXN-1): if every condition holds, its operations
    /// are applied in order, all or nothing. An aborted transaction is an
    /// `Ok` outcome that says which parts failed (R-TXN-4). It is sent in a
    /// session of the first keyspace it names, and executed at most once
    /// (R-API-6).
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
    /// Returns the new version.
    pub async fn put(
        &self,
        keyspace: &str,
        pk: Tuple,
        value: impl Into<Vec<u8>>,
    ) -> Result<u64, Error> {
        let op = put_op(keyspace, pk, value, None);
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
        let op = put_op(keyspace, pk, value, Some(ttl_ms(ttl)));
        self.written(&op).await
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
    pub async fn increment(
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
        Ok(self.get_ts(keyspace, pk).await?.0)
    }

    /// [`Client::get`], with the timestamp of the snapshot read (R-CONS-4).
    pub async fn get_ts(&self, keyspace: &str, pk: &Tuple) -> Result<(Option<Record>, u64), Error> {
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
        Ok(self.get_by_ts(keyspace, index, key).await?.0)
    }

    /// [`Client::get_by`], with the timestamp of the snapshot read
    /// (R-CONS-4).
    pub async fn get_by_ts(
        &self,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<(Option<Record>, u64), Error> {
        let op = pb::request::Op::GetBy(pb::GetByRequest {
            keyspace: keyspace.into(),
            index: index.into(),
            key: Some(wire::tuple_to_pb(key)),
        });
        self.record(op).await
    }

    async fn record(&self, op: pb::request::Op) -> Result<(Option<Record>, u64), Error> {
        match self.call_ts(op).await? {
            (pb::response::Result::Get(g), ts) => {
                Ok((g.record.map(wire::record_from_pb).transpose()?, ts))
            }
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// A page of a scan. It can hold fewer records than `req.limit`, or
    /// even none (R-API-9): only one without a cursor is the last.
    pub async fn scan(&self, req: &ScanRequest) -> Result<ScanPage, Error> {
        let scan = pb::ScanRequest {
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
            filters: wire::filters_to_pb(&req.filters),
        };
        let (s, ts) = self.send_scan(scan).await?;
        let items = s.items.into_iter().map(wire::scan_item_from_pb);
        Ok(ScanPage {
            ts,
            items: items.collect::<Result<_, _>>()?,
            cursor: (!s.cursor.is_empty()).then(|| s.cursor.to_vec()),
        })
    }

    /// One page of a keyspace's change feed (R-CDC-1), from any replica. If
    /// there is no change yet, the node waits up to `wait` for one, but for
    /// no more than half the time the call has.
    pub async fn changes(
        &self,
        req: &ChangesRequest,
        wait: Duration,
    ) -> Result<ChangesPage, Error> {
        let mut req = wire::changes_request_to_pb(req);
        let wait = wait.min(self.timeout / 2);
        req.wait_ms = u32::try_from(wait.as_millis()).unwrap_or(u32::MAX);
        let op = pb::request::Op::Changes(req);
        match self.call(op).await? {
            pb::response::Result::Changes(p) => wire::changes_page_from_pb(p),
            _ => Err(unavailable("unexpected response type")),
        }
    }
}

/// A put of `value` and no index keys.
fn put_op(keyspace: &str, pk: Tuple, value: impl Into<Vec<u8>>, ttl_ms: Option<u64>) -> WriteOp {
    WriteOp::Put {
        keyspace: keyspace.into(),
        pk,
        value: value.into(),
        keys: Some(vec![]),
        cond: None,
        ttl_ms,
    }
}

/// A time to live as sent; one too long for the field ends never, too.
fn ttl_ms(ttl: Duration) -> u64 {
    ttl.as_millis().try_into().unwrap_or(u64::MAX)
}

/// What a task returned: nothing if it was canceled with the runtime. Its
/// panic goes on here.
pub(crate) fn joined<T: Default>(done: Result<T, tokio::task::JoinError>) -> T {
    match done {
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        done => done.unwrap_or_default(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use zeta_core::tuple;

    use super::*;
    use bytes::BytesMut;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A server that answers every other request with what `answer`
    /// returns. Of its two groups, 1 holds the keyspace "far", and 0 the
    /// others. It is busy the first three times it is asked for "late".
    pub(crate) async fn fake_server(
        answer: impl FnMut(pb::request::Op) -> pb::response::Result + Send + 'static,
    ) -> std::net::SocketAddr {
        let mut answer = answer;
        fake_node(move |op| Some(answer(op)), |_| true).await
    }

    /// A fake server that may give no answer, and whose topology `edit`
    /// changes, or returns false for no answer at all.
    pub(crate) async fn fake_node(
        mut answer: impl FnMut(pb::request::Op) -> Option<pb::response::Result> + Send + 'static,
        edit: impl FnMut(&mut pb::TopologyResponse) -> bool + Send + 'static,
    ) -> std::net::SocketAddr {
        let answer = move |req: pb::Request| match req.op.unwrap() {
            pb::request::Op::RegisterSession(_) => Some(registered()),
            op => answer(op),
        };
        fake_node_seeing(answer, edit).await
    }

    /// The answer to a session's registration.
    pub(crate) fn registered() -> pb::response::Result {
        pb::response::Result::Ok(pb::Empty {})
    }

    /// As `fake_node`, but `answer` is given whole requests, and those that
    /// register a session too.
    pub(crate) async fn fake_node_seeing(
        mut answer: impl FnMut(pb::Request) -> Option<pb::response::Result> + Send + 'static,
        mut edit: impl FnMut(&mut pb::TopologyResponse) -> bool + Send + 'static,
    ) -> std::net::SocketAddr {
        use pb::request::Op;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut late = 0;
        tokio::spawn(async move {
            // One connection at a time: the client keeps one per node.
            while let Ok((mut s, _)) = listener.accept().await {
                // As the real server; without it, Linux holds answers back for
                // some 40 ms.
                s.set_nodelay(true).unwrap();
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
                    let id = req.id;
                    let result = match req.op.as_ref().unwrap() {
                        Op::Topology(t) if t.keyspaces == ["late"] && late < 3 => {
                            late += 1;
                            let busy = Error::Unavailable("starting".into());
                            pb::response::Result::Error(wire::error_to_pb(&busy))
                        }
                        Op::Topology(t) => {
                            let mut t = pb::TopologyResponse {
                                groups: 2,
                                leaders: vec![addr.to_string(); 2],
                                leads: vec![true; 2],
                                max_request_bytes: 0,
                                holders: vec![],
                                placements: t
                                    .keyspaces
                                    .iter()
                                    .cloned()
                                    .map(|keyspace| pb::Placement {
                                        group: Some(u32::from(keyspace == "far")),
                                        keyspace,
                                    })
                                    .collect(),
                            };
                            if !edit(&mut t) {
                                continue;
                            }
                            pb::response::Result::Topology(t)
                        }
                        _ => match answer(req) {
                            Some(r) => r,
                            None => continue,
                        },
                    };
                    let mut buf = BytesMut::new();
                    let resp = pb::Response {
                        result: Some(result),
                        ..Default::default()
                    };
                    wire::response_frame(&mut buf, id, resp);
                    s.write_all(&buf).await.unwrap();
                }
            }
        });
        addr
    }

    /// Every request of a handle says what it is part of, and the original
    /// handle's carry none.
    // spec: R-OBS-5
    #[tokio::test]
    async fn a_trace_is_sent() {
        let got = Arc::new(Mutex::new(Vec::new()));
        let seen = got.clone();
        let answer = move |req: pb::Request| {
            let op = req.op.unwrap();
            if matches!(op, pb::request::Op::RegisterSession(_)) {
                return Some(registered());
            }
            seen.lock().unwrap().push(req.trace);
            Some(match op {
                pb::request::Op::Get(_) => {
                    pb::response::Result::Get(pb::GetResponse { record: None })
                }
                _ => pb::response::Result::Write(pb::WriteResult::default()),
            })
        };
        let addr = fake_node_seeing(answer, |_| true).await;
        let c = Client::connect(addr).await.unwrap();
        let traced = c
            .with_trace(TraceContext {
                trace_id: [7; 16],
                span_id: [8; 8],
                sampled: true,
            })
            .with_timeout(Duration::from_secs(1));
        let op = WriteOp::Delete {
            keyspace: "k".into(),
            pk: tuple![1u64],
            cond: None,
        };
        traced.write(&op).await.unwrap();
        assert_eq!(traced.get("k", &tuple![1u64]).await, Ok(None));
        c.write(&op).await.unwrap();
        let got = got.lock().unwrap();
        let want = Bytes::from([vec![7; 16], vec![8; 8], vec![1]].concat());
        assert_eq!(got[..], [want.clone(), want, Bytes::new()]);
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
                pb::request::Op::Batch(w) => {
                    assert_eq!(w.ops.len(), 1);
                    pb::response::Result::Batch(pb::BatchResponse {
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
        let r = c.batch(&op).await;
        assert_eq!(r[0], refused);
        let r = c.batch(&op).await;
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

    pub(crate) fn written() -> pb::response::Result {
        let o = WriteOutcome::Written { version: 1 };
        pb::response::Result::Write(wire::write_outcome_to_pb(o))
    }

    /// A node that does not lead the group may take less than its leader:
    /// a large request goes on to the leader, once there is one, and only
    /// the leader refuses it.
    // spec: R-DATA-8, R-WIRE-1
    #[tokio::test]
    async fn only_the_leader_refuses_a_large_request() {
        const LARGE: usize = 11 << 20;
        let leader = fake_node(
            |_| Some(written()),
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
        let addr = fake_node(|_| Some(written()), move |_| !s.load(Ordering::Relaxed)).await;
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
            let pb::request::Op::Batch(w) = op else {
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
            pb::response::Result::Batch(pb::BatchResponse {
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
        let out = c.batch(&ops).await;
        assert!(out[0].is_ok(), "{out:?}");
        assert!(matches!(out[1], Err(Error::UnknownOutcome(_))), "{out:?}");
        assert!(out[2].is_ok(), "{out:?}");
        assert!(out[3].is_ok(), "{out:?}");
    }

    /// A keyspace no node knew yet is looked up again once a session is
    /// refused: its writes went to the meta group, which holds the session,
    /// and ran where the keyspace is, which does not.
    // spec: R-API-6, R-API-8, R-PART-6
    #[tokio::test]
    async fn a_refused_session_looks_the_group_up_again() {
        for batched in [false, true] {
            let lookups = Arc::new(AtomicU64::new(0));
            let (asked, known) = (lookups.clone(), lookups.clone());
            let writes = Arc::new(AtomicU64::new(0));
            let sent = writes.clone();
            let answer = move |op| {
                sent.fetch_add(1, Ordering::Relaxed);
                let result = if known.load(Ordering::Relaxed) < 2 {
                    pb::response::Result::Error(wire::error_to_pb(&Error::SessionExpired))
                } else {
                    written()
                };
                Some(match op {
                    pb::request::Op::Batch(b) => {
                        let one = pb::Response {
                            result: Some(result),
                            ..Default::default()
                        };
                        let results = vec![one; b.ops.len()];
                        pb::response::Result::Batch(pb::BatchResponse { results })
                    }
                    _ => result,
                })
            };
            // Only the second lookup finds the keyspace.
            let edit = move |t: &mut pb::TopologyResponse| {
                for p in &mut t.placements {
                    if asked.fetch_add(1, Ordering::Relaxed) == 0 {
                        p.group = None;
                    }
                }
                true
            };
            let addr = fake_node(answer, edit).await;
            let c = Client::connect(addr).await.unwrap();
            let ops = [1u64, 2].map(|i| WriteOp::Delete {
                keyspace: "far".into(),
                pk: tuple![i],
                cond: None,
            });
            if batched {
                let out = c.batch(&ops).await;
                assert!(out.iter().all(Result::is_ok), "{out:?}");
            } else {
                c.write(&ops[0]).await.unwrap();
            }
            assert_eq!(lookups.load(Ordering::Relaxed), 2);
            assert_eq!(writes.load(Ordering::Relaxed), 2);
            // The refused session is forgotten.
            let sessions = c.shared.sessions.lock().unwrap();
            let all: Vec<&str> = sessions.keys().map(|k| &**k).collect();
            assert_eq!(all, ["far"]);
        }
    }

    /// While no lookup finds the keyspace, refused writes go again after a
    /// growing pause, and at the deadline are known not to have run.
    // spec: R-API-5, R-API-6, R-API-8
    #[tokio::test]
    async fn refused_sessions_are_not_replaced_in_a_hurry() {
        for batched in [false, true] {
            let writes = Arc::new(AtomicU64::new(0));
            let sent = writes.clone();
            let answer = move |op| {
                sent.fetch_add(1, Ordering::Relaxed);
                let expired =
                    pb::response::Result::Error(wire::error_to_pb(&Error::SessionExpired));
                Some(match op {
                    pb::request::Op::Batch(_) => pb::response::Result::Batch(pb::BatchResponse {
                        results: vec![pb::Response {
                            result: Some(expired),
                            ..Default::default()
                        }],
                    }),
                    _ => expired,
                })
            };
            let unknown = |t: &mut pb::TopologyResponse| {
                t.placements.iter_mut().for_each(|p| p.group = None);
                true
            };
            let addr = fake_node(answer, unknown).await;
            let c = Client::connect(addr).await.unwrap();
            let c = c.with_timeout(Duration::from_millis(300));
            let op = WriteOp::Delete {
                keyspace: "far".into(),
                pk: tuple![1u64],
                cond: None,
            };
            let r = if batched {
                c.batch(&[op]).await.remove(0)
            } else {
                c.write(&op).await
            };
            assert_eq!(r, Err(Error::DeadlineExceeded), "batched {batched}");
            // After 0, 5, 15, 35, 75, 155 ms, and perhaps at the deadline.
            let n = writes.load(Ordering::Relaxed);
            assert!((2..=7).contains(&n), "batched {batched}: {n} writes");
        }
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

    /// A transaction that may have run is sent again with the same number of its
    /// first keyspace's session, also one across groups.
    // spec: R-API-5, R-API-6, R-PART-5
    #[tokio::test]
    async fn a_transaction_across_groups_is_sent_again_in_its_session() {
        let seen = Arc::new(Mutex::new((Vec::new(), Vec::new())));
        let calls = seen.clone();
        let answer = move |req: pb::Request| {
            let mut seen = calls.lock().unwrap();
            if let Some(pb::request::Op::RegisterSession(r)) = req.op {
                seen.0.push(r.keyspace);
                return Some(registered());
            }
            seen.1.push(req.origin.expect("a transaction in a session"));
            Some(match seen.1.len() {
                1 | 2 => lost(),
                _ => {
                    let done = TxnOutcome::Committed(vec![]);
                    pb::response::Result::Txn(wire::txn_outcome_to_pb(done))
                }
            })
        };
        let addr = fake_node_seeing(answer, |_| true).await;
        let c = Client::connect(addr).await.unwrap();
        let ops = ["far", "k"].map(|k| WriteOp::Delete {
            keyspace: k.into(),
            pk: tuple![1],
            cond: None,
        });
        let txn = Txn {
            conditions: vec![],
            ops: ops.into(),
        };
        c.txn(&txn).await.unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.0, ["far"]);
        assert_eq!(seen.1.len(), 3);
        assert!(seen.1.iter().all(|o| *o == seen.1[0]), "{:?}", seen.1);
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
        let out = c.batch(&ops).await;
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
            pb::response::Result::Batch(pb::BatchResponse {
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
        let out = c.batch(&ops).await;
        assert!(out[0].is_ok(), "{out:?}");
        // Refused both times: it did not run.
        assert!(matches!(out[1], Err(Error::Overloaded { .. })), "{out:?}");
        // It may have run the first time.
        assert!(matches!(out[2], Err(Error::UnknownOutcome(_))), "{out:?}");
    }

    /// A client that is told no zone or region takes those in its environment. A
    /// process has one environment for all its tests, so this one runs itself again.
    // spec: R-CONS-3
    #[tokio::test]
    async fn the_zone_comes_from_the_environment() {
        const NAME: &str = "raw::tests::the_zone_comes_from_the_environment";
        if std::env::var("ZETA_ZONE").as_deref() != Ok("test-zone") {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", NAME])
                .env("ZETA_ZONE", "test-zone")
                .env("ZETA_REGION", "test-region")
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(out.status.success() && said.contains("1 passed"), "{said}");
            return;
        }
        let addr = fake_node(|_| None, |_| true).await;
        let c = Client::connect(addr).await.unwrap();
        assert_eq!(c.zone.as_deref(), Some("test-zone"));
        assert_eq!(c.with_zone("b").zone.as_deref(), Some("b"));
        assert_eq!(c.with_zone("").zone, None);
        assert_eq!(c.region.as_deref(), Some("test-region"));
        assert_eq!(c.with_region("r").region.as_deref(), Some("r"));
        assert_eq!(c.with_region("").region, None);
    }

    /// Reads that need not be strong go to every live node, not only to the
    /// seeds, and with a zone to those in it; but to one holding the group
    /// before any other. All follow the cluster.
    // spec: R-CONS-3, R-WIRE-2
    #[tokio::test]
    async fn relaxed_reads_follow_the_live_nodes() {
        let list = Arc::new(Mutex::new(Vec::<pb::Node>::new()));
        let holders = Arc::new(Mutex::new([Vec::<u64>::new(), Vec::new()]));
        let leader = Arc::new(Mutex::new(None::<String>));
        let gets: [Arc<AtomicU32>; 3] = Default::default();
        let mut addrs = Vec::new();
        for (i, zone) in ["a", "b", "b"].into_iter().enumerate() {
            let led = leader.clone();
            let (nodes, count, holders) = (list.clone(), gets[i].clone(), holders.clone());
            let addr = fake_node(
                move |op| {
                    Some(match op {
                        pb::request::Op::Nodes(_) => {
                            pb::response::Result::Nodes(pb::NodesResponse {
                                nodes: nodes.lock().unwrap().clone(),
                                replication_factor: 3,
                                groups: 1,
                                ..Default::default()
                            })
                        }
                        _ => {
                            count.fetch_add(1, Ordering::Relaxed);
                            pb::response::Result::Get(pb::GetResponse { record: None })
                        }
                    })
                },
                move |t| {
                    let now = holders.lock().unwrap().clone();
                    t.holders = now.map(|slots| pb::Holders { slots }).into();
                    if let Some(l) = &*led.lock().unwrap() {
                        t.leaders = vec![l.clone(); 2];
                    }
                    true
                },
            )
            .await;
            addrs.push(addr);
            list.lock().unwrap().push(pb::Node {
                slot: i as u64 + 1,
                addr: addr.to_string(),
                zone: zone.into(),
                live: true,
                ..Default::default()
            });
        }
        let c = Client::connect(addrs[0]).await.unwrap();
        let c = c.with_read_mode(ReadMode::Session).with_zone("");
        let c = c.with_region("");
        // The nodes that 30 reads of a keyspace reach, once the list has come.
        let reached_for = async |c: &Client, ks: &str| {
            c.shared.nodes.lock().unwrap().due = Instant::now();
            c.get(ks, &tuple![1]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            gets.iter().for_each(|n| n.store(0, Ordering::Relaxed));
            for _ in 0..30 {
                c.get(ks, &tuple![1]).await.unwrap();
            }
            [0, 1, 2].map(|i| gets[i].load(Ordering::Relaxed))
        };
        let reached = async |c: &Client| reached_for(c, "k").await;
        assert_eq!(reached(&c).await, [10, 10, 10]);
        let near = c.with_zone("b");
        assert_eq!(reached(&near).await, [0, 15, 15]);
        assert_eq!(reached(&c).await, [10, 10, 10], "a zone is the handle's");
        list.lock().unwrap()[1].live = false;
        assert_eq!(reached(&near).await, [0, 0, 30]);
        list.lock().unwrap()[2].removed = true;
        assert_eq!(reached(&near).await, [30, 0, 0], "none near: any live one");
        list.lock().unwrap()[1].live = true;
        assert_eq!(reached(&near).await, [0, 30, 0]);
        list.lock().unwrap()[2].removed = false;
        *holders.lock().unwrap() = [vec![1, 3], vec![2]];
        assert_eq!(reached(&c).await, [15, 0, 15]);
        assert_eq!(reached(&near).await, [0, 0, 30]);
        assert_eq!(reached_for(&c, "far").await, [0, 30, 0], "another group");
        // Scans and change feeds too. What they answer does not matter.
        let scan = ScanRequest::prefix("far", None, tuple![], 10);
        let feed = ChangesRequest {
            keyspace: "far".into(),
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            from: zeta_core::ChangesFrom::Beginning,
            limit: 10,
            upto: None,
        };
        for _ in 0..5 {
            let _ = c.scan(&scan).await;
            let _ = c.changes(&feed, Duration::ZERO).await;
        }
        let all = [0, 1, 2].map(|i| gets[i].load(Ordering::Relaxed));
        assert_eq!(all, [0, 40, 0], "scans and feeds");
        *holders.lock().unwrap() = Default::default();
        assert_eq!(reached(&c).await, [15, 0, 15], "a node that cannot tell");
        *holders.lock().unwrap() = [vec![1], vec![2]];
        assert_eq!(reached(&near).await, [30, 0, 0], "holding it before near");
        list.lock().unwrap()[0].live = false;
        assert_eq!(reached(&near).await, [0, 15, 15], "no holder: any near one");

        // Zone a of region x, zone b there, and zone b of region y.
        for (n, region) in list.lock().unwrap().iter_mut().zip(["x", "x", "y"]) {
            (n.live, n.region) = (true, region.into());
        }
        *holders.lock().unwrap() = [vec![1, 2, 3], vec![]];
        let led_by = |slot: usize| {
            *leader.lock().unwrap() = Some(addrs[slot - 1].to_string());
        };
        led_by(1);
        let (x, y) = (c.with_region("x"), c.with_region("y"));
        assert_eq!(reached(&x.with_zone("b")).await, [0, 30, 0], "in the zone");
        assert_eq!(reached(&x.with_zone("c")).await, [15, 15, 0], "the region");
        assert_eq!(reached(&y).await, [0, 0, 30]);
        assert_eq!(reached(&y.with_zone("a")).await, [0, 0, 30], "another a");
        // In none of them: where the leader is.
        let z = c.with_region("z").with_zone("c");
        assert_eq!(reached(&z).await, [15, 15, 0]);
        assert_eq!(reached(&c).await, [15, 15, 0], "it did not say where it is");
        led_by(3);
        assert_eq!(reached(&z).await, [0, 0, 30], "it follows the leader");
        assert_eq!(reached(&x).await, [15, 15, 0]);
        *holders.lock().unwrap() = [vec![3], vec![]];
        assert_eq!(reached(&x).await, [0, 0, 30], "none in the region");
    }

    /// Strong scans go to every node in turn, all pages of one to the same, and
    /// none to a node that cannot be reached.
    // spec: R-HA-7, R-CONS-2, R-WIRE-2
    #[tokio::test]
    async fn scans_go_to_every_node() {
        let list = Arc::new(Mutex::new(Vec::<pb::Node>::new()));
        // Which node got a page after which cursor.
        let pages = Arc::new(Mutex::new(Vec::<(usize, Vec<u8>)>::new()));
        let mut addrs = Vec::new();
        for i in 0..3 {
            let (nodes, seen) = (list.clone(), pages.clone());
            let addr = fake_node(
                move |op| {
                    Some(match op {
                        pb::request::Op::Nodes(_) => {
                            pb::response::Result::Nodes(pb::NodesResponse {
                                nodes: nodes.lock().unwrap().clone(),
                                replication_factor: 3,
                                groups: 1,
                                ..Default::default()
                            })
                        }
                        pb::request::Op::Scan(s) => {
                            seen.lock().unwrap().push((i, s.cursor.to_vec()));
                            let next = s.cursor.first().map_or(1, |n| n + 1);
                            let cursor = if next < 4 { vec![next] } else { vec![] };
                            pb::response::Result::Scan(pb::ScanResponse {
                                items: vec![],
                                cursor: cursor.into(),
                            })
                        }
                        op => panic!("{op:?}"),
                    })
                },
                |_| true,
            )
            .await;
            addrs.push(addr);
            list.lock().unwrap().push(pb::Node {
                slot: i as u64 + 1,
                addr: addr.to_string(),
                live: true,
                ..Default::default()
            });
        }
        let c = Client::connect(addrs[0]).await.unwrap();
        let all = ScanRequest::prefix("k", None, tuple![], 10);
        c.scan(&all).await.unwrap();
        while c.shared.nodes.lock().unwrap().list.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The first page of one goes elsewhere if its node cannot be reached.
        let scan = async |lost: usize| {
            pages.lock().unwrap().clear();
            let mut req = all.clone();
            loop {
                req.cursor = c.scan(&req).await.unwrap().cursor;
                if req.cursor.is_none() {
                    break;
                }
            }
            let pages = std::mem::take(&mut *pages.lock().unwrap());
            let cursors: Vec<_> = pages.iter().map(|(_, c)| c.clone()).collect();
            assert_eq!(cursors, [vec![], vec![1], vec![2], vec![3]]);
            let node = pages[lost].0;
            assert!(pages[lost..].iter().all(|(n, _)| *n == node), "{pages:?}");
            node
        };
        let mut got = [0; 3];
        for _ in 0..12 {
            got[scan(0).await] += 1;
        }
        assert_eq!(got, [4, 4, 4]);
        // One that is gone gets no more than one of them, which goes on elsewhere.
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = gone.local_addr().unwrap().to_string();
        drop(gone);
        c.shared.nodes.lock().unwrap().list[2].addr = at;
        let mut got = [0; 3];
        for _ in 0..12 {
            got[scan(1).await] += 1;
        }
        assert!(got[2] == 0 && got[0] >= 5 && got[1] >= 5, "{got:?}");
        assert_eq!(c.shared.nodes.lock().unwrap().list.len(), 2);
        let mut bad = all.clone();
        bad.cursor = Some(vec![1]);
        let refused = c.scan(&bad).await.unwrap_err();
        assert!(matches!(refused, Error::InvalidArgument(_)), "{refused}");
    }

    /// A connection that brings nothing is given up on, though every call
    /// on it ends before its own deadline because its caller drops it.
    #[tokio::test]
    async fn silent_connection_is_replaced() {
        let mut asked = 0;
        let connects_only = move |_: &mut pb::TopologyResponse| {
            asked += 1;
            asked == 1
        };
        let addr = fake_node(|_| None, connects_only).await;
        let c = Client::connect(addr).await.unwrap();
        let open = |c: &Client| c.shared.conns.lock().unwrap().values().next().cloned();
        let first = open(&c).expect("connected");
        let c = c.api();
        for _ in 0..8 {
            let get = c.get("k", crate::key![1]).into_future();
            let r = tokio::time::timeout(Duration::from_millis(200), get).await;
            assert!(r.is_err(), "{r:?}");
        }
        let last = open(&c.raw);
        assert!(!last.is_some_and(|l| l.is_same(&first)), "still on it");
    }

    /// A node that takes long to answer is waited for, as it still says that it is
    /// there. Once it falls silent, as if its machine were gone, a call goes to
    /// another node soon after a second, long before its deadline.
    // spec: R-HA-3, R-API-5
    #[tokio::test]
    async fn a_node_that_falls_silent_is_left_at_once() {
        let silent = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s = silent.clone();
        let slow = fake_node(|_| None, move |_| !s.load(Ordering::Relaxed)).await;
        let found = || pb::response::Result::Get(pb::GetResponse { record: None });
        let other = fake_server(move |_| found()).await;
        let seeds = [slow.to_string(), other.to_string()];
        let c = Client::connect_cluster(&seeds).await.unwrap();
        // The first seed says that it leads.
        let get = async |timeout| {
            let start = Instant::now();
            let r = c.with_timeout(timeout).get("k", &tuple![1]).await;
            (r, start.elapsed())
        };
        let (r, took) = get(Duration::from_secs(3)).await;
        assert!(r.is_err(), "{r:?}");
        assert!(took >= Duration::from_secs(3), "given up after {took:?}");

        c.set_leader(0, Some(slow.to_string()));
        let (r, took) = tokio::join!(get(Duration::from_secs(20)), async {
            tokio::time::sleep(Duration::from_millis(700)).await;
            silent.store(true, Ordering::Relaxed);
        })
        .0;
        assert_eq!(r, Ok(None));
        // It may be asked once more, over a new connection.
        let some = Duration::from_secs(1)..Duration::from_secs(5);
        assert!(some.contains(&took), "{took:?}");
    }

    /// Scans go on past pages that are short or empty, to their limit.
    // spec: R-API-8
    #[tokio::test]
    async fn scans_cross_short_pages() {
        // Of ten records, one answer holds none, and the others at most two.
        let addr = fake_server(|op| {
            let scan = match op {
                pb::request::Op::Scan(scan) => scan,
                pb::request::Op::Nodes(_) => {
                    return pb::response::Result::Nodes(pb::NodesResponse::default());
                }
                op => panic!("not a scan: {op:?}"),
            };
            let mut at = scan.cursor.first().copied().unwrap_or(0);
            let mut items = Vec::new();
            let mut cursor = vec![at, 1];
            if scan.cursor.len() != 1 {
                // Every other one is empty.
                for _ in 0..scan.limit.min(2) {
                    let pk = Some(wire::tuple_to_pb(&crate::key![i64::from(at)]));
                    let item = pb::ScanItem {
                        key: pk.clone(),
                        record: Some(pb::Record {
                            pk,
                            ..Default::default()
                        }),
                    };
                    items.push(prost::Message::encode_to_vec(&item).into());
                    at += 1;
                }
                cursor = if at == 10 { vec![] } else { vec![at] };
            }
            pb::response::Result::Scan(pb::ScanResponse {
                items,
                cursor: cursor.into(),
            })
        })
        .await;
        let c = crate::Client::connect([addr]).await.unwrap();
        for (limit, want) in [(1, 1), (4, 4), (5, 5), (10, 10), (99, 10)] {
            let mut scan = c.scan("k").limit(limit);
            let mut n = 0;
            while let Some(item) = scan.next().await.unwrap() {
                assert_eq!(item.key, crate::key![n]);
                n += 1;
            }
            assert_eq!(n, want, "limit {limit}");
        }
    }

    /// A time to live under a millisecond in a transaction is a mistake, and
    /// not an answer of the database: nothing is sent.
    #[tokio::test]
    async fn transactions_refuse_instant_expiry() {
        let addr = fake_server(|_| panic!("sent")).await;
        let c = crate::Client::connect([addr]).await.unwrap();
        let put = crate::Op::put("k", crate::key![1], "").ttl(Duration::from_micros(9));
        let r = c.txn().op(put).await;
        assert!(matches!(r, Err(crate::Error::InvalidArgument(_))), "{r:?}");
    }

    /// Reads and writes in one batch each have the result they would have
    /// alone, in its place.
    // spec: R-API-8
    #[tokio::test]
    async fn batch_of_reads_and_writes() {
        use crate::{BatchOutcome as Did, Op, index_key, key};
        use pb::request::Op as Asked;
        use pb::response::Result as Answer;
        let found = |pk: Option<pb::Tuple>| pb::GetResponse {
            record: (pk != Some(wire::tuple_to_pb(&key![404]))).then(|| pb::Record {
                pk,
                ..Default::default()
            }),
        };
        let long = wire::tuple_to_pb(&key!["long"]);
        let refused = || Answer::Error(wire::error_to_pb(&Error::LimitExceeded("key size")));
        let addr = fake_server(move |op| match op {
            Asked::GetMany(g) if g.pks.contains(&long) => refused(),
            Asked::GetMany(g) => Answer::GetMany(pb::GetManyResponse {
                records: g.pks.into_iter().map(|k| found(Some(k))).collect(),
            }),
            Asked::Get(g) if g.pk.as_ref() == Some(&long) => refused(),
            Asked::Get(g) => Answer::Get(found(g.pk)),
            Asked::GetBy(_) => Answer::Get(found(Some(wire::tuple_to_pb(&key!["indexed"])))),
            Asked::Batch(_) => Answer::Batch(pb::BatchResponse {
                results: vec![pb::Response {
                    result: Some(written()),
                    ..Default::default()
                }],
            }),
            op => panic!("{op:?}"),
        })
        .await;
        let c = crate::Client::connect([addr]).await.unwrap();
        let bad = Err(crate::Error::LimitExceeded("key size"));
        for (third, want) in [(key![1], Ok(Some(key![1]))), (key!["long"], bad)] {
            let out = c
                .batch()
                .op(Op::get("k", key![2]))
                .op(Op::put("k", key![2], ""))
                .op(Op::get("k", third))
                .op(Op::get("k", key![404]))
                .op(Op::get("k", index_key("i", key![1])))
                .op(Op::get("far", key![3]))
                .await;
            assert!(matches!(out[1], Ok(Did::Write(_))), "{out:?}");
            let pk = |i: usize| match out[i].clone() {
                Ok(Did::Read(r)) => Ok(r.map(|r| r.pk)),
                Ok(w) => panic!("{w:?}"),
                Err(e) => Err(e),
            };
            assert_eq!(pk(0), Ok(Some(key![2])));
            assert_eq!(pk(2), want);
            assert_eq!(pk(3), Ok(None));
            assert_eq!(pk(4), Ok(Some(key!["indexed"])));
            assert_eq!(pk(5), Ok(Some(key![3])));
        }
        assert_eq!(c.batch().await, []);
    }

    /// A group that does not answer holds up only its own operations.
    // spec: R-API-8
    #[tokio::test]
    async fn batch_goes_to_all_groups_at_once() {
        use crate::{Op, key};
        let addr = fake_node(
            |op| {
                let pb::request::Op::Batch(w) = op else {
                    panic!("{op:?}")
                };
                let Some(pb::request::Op::Delete(d)) = &w.ops[0].op else {
                    panic!("{w:?}")
                };
                (d.keyspace != "k").then(|| {
                    pb::response::Result::Batch(pb::BatchResponse {
                        results: vec![pb::Response {
                            result: Some(written()),
                            ..Default::default()
                        }],
                    })
                })
            },
            |_| true,
        )
        .await;
        let c = crate::Client::connect([addr]).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(300));
        let ops = ["k", "far"].map(|k| Op::delete(k, key![1]));
        let out = c.batch().ops(ops).await;
        let lost = matches!(out[0], Err(crate::Error::UnknownOutcome(_)));
        assert!(lost && out[1].is_ok(), "{out:?}");
    }

    /// Keyspaces that cannot be located hold up only their own writes.
    // spec: R-API-8
    #[tokio::test]
    async fn batch_does_not_wait_for_a_lookup() {
        use crate::{Op, key};
        let addr = fake_node(
            |_| {
                Some(pb::response::Result::Batch(pb::BatchResponse {
                    results: vec![pb::Response {
                        result: Some(written()),
                        ..Default::default()
                    }],
                }))
            },
            |t| !t.placements.iter().any(|p| p.keyspace.starts_with("lost")),
        )
        .await;
        let c = crate::Client::connect([addr]).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(300));
        let lost = (0..20).map(|i| Op::delete(format!("lost{i}"), key![1]));
        let out = c.batch().ops(lost).op(Op::delete("k", key![1])).await;
        assert!(out[..20].iter().all(Result::is_err), "{out:?}");
        assert!(out[20].is_ok(), "{out:?}");
    }
}
