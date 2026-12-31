//! Client requests, from a decoded frame to its response.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{
    AtomicUsize,
    Ordering::{self, Relaxed},
};
use std::time::{Duration, Instant};

use bytes::Bytes;
use prost::Message as _;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;
use zeta_core::{
    At, ChangesFrom, Db, Error, Origin, Record, ScanRequest, Tuple, TxnOutcome, coord, layout,
};
use zeta_proto::ipb::node_frame::Body;
use zeta_proto::{self as wire, pb};
use zeta_replica::membership::slot_of;
use zeta_replica::sites::Sites;

use crate::ctx::Ctx;
use crate::metrics::Refused;
use crate::net::{decode_node_frame, error_response};
use crate::order::{self, Records};
use crate::queue::{Input, ReplyTx, WRITE_COST, ask, submit};
use crate::read::{FeedPermit, Fresh, Mode, follow, fresh, read_mode, read_permit, redirect};
use crate::trace::{self, Stage};
use crate::{metrics, now_ms, unavailable, vfs};

/// Execute one request, which came at `began`.
///
/// `raw` is the frame `req` came in: a request run again is decoded from
/// it once more, rather than cloned up front for a retry that is rare.
pub(crate) async fn execute(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    raw: Bytes,
    began: Instant,
) -> Result<pb::Response, Error> {
    let no_forward = req.no_forward;
    let decode = move || match decode_node_frame(raw.clone()) {
        Some(Body::Request(r)) => Ok(r),
        _ => Err(Error::InvalidArgument("undecodable request".into())),
    };
    if req.timeout_ms == 0 {
        return Err(Error::InvalidArgument("a request needs a timeout".into()));
    }
    let deadline = deadline(began, &req);
    run_waiting(ctx, req, no_forward, deadline, decode).await
}

/// When a request that came at `began` is to be over.
pub(crate) fn deadline(began: Instant, req: &pb::Request) -> Instant {
    began + Duration::from_millis(req.timeout_ms as u64)
}

/// The session that a write was sent in. The first keyspace it names keeps it.
pub(crate) fn origin_of(
    ctx: &Ctx,
    op: &pb::request::Op,
    origin: Option<pb::Origin>,
) -> Result<Option<Origin>, Error> {
    let shard = || wire::request_keyspace(op).and_then(|k| ctx.shard(k));
    let origin = origin.and_then(|o| Some((o, shard()?)));
    let origin = origin.map(|(o, shard)| wire::sent_from_pb(&o, shard));
    origin.transpose()
}

/// A write or a transaction as its groups get it.
pub(crate) struct Prepared {
    pub(crate) parts: Vec<coord::Part>,
    /// The only one of them, encoded.
    pub(crate) encoded: Option<Bytes>,
    /// What it takes of the budget.
    pub(crate) bytes: usize,
    /// Whether it came as a transaction.
    pub(crate) txn: bool,
    pub(crate) longest_key: usize,
    pub(crate) longest_value: usize,
}

/// Prepare one whose first keyspace is in `group`.
pub(crate) fn prepare(ctx: &Ctx, group: u32, op: pb::request::Op) -> Result<Prepared, Error> {
    let is_txn = matches!(op, pb::request::Op::Txn(_));
    let t = wire::into_txn(op)?;
    // What names a keyspace that is nowhere goes with the first part, whose
    // group does not have it either: it says so in its turn.
    let group_of = |k: &str| ctx.locate(k).unwrap_or(group);
    let mut all = wire::txn_keyspaces(&t).map(group_of);
    // What the log and other nodes get of it is what came.
    let encoded: Option<Bytes> = match all.all(|g| g == group) {
        true => Some(t.encode_to_vec().into()),
        false => None,
    };
    drop(all);
    let bytes = encoded.as_ref().map_or_else(|| t.encoded_len(), Bytes::len) + WRITE_COST;
    let txn = wire::txn_from_pb(t)?;
    if is_txn {
        zeta_core::model::check_txn(&txn)?;
    }
    let compared = txn.conditions.iter().map(|c| c.cond.value_len());
    let written = txn.ops.iter().map(|op| op.longest_value());
    Ok(Prepared {
        bytes,
        txn: is_txn,
        longest_value: compared.chain(written).max().unwrap_or(0),
        longest_key: txn.ops.iter().map(|op| op.longest_key()).max().unwrap_or(0),
        parts: match encoded {
            Some(_) => vec![coord::Part::whole(group, txn)],
            None => coord::split(txn, group_of),
        },
        encoded,
    })
}

impl Prepared {
    /// Whether `group` has every keyspace it names.
    pub(crate) fn is_all_in(&self, group: u32) -> bool {
        matches!(&self.parts[..], [only] if only.group == group)
    }

    /// What of it is over the operator's limits on keys to store and on values
    /// (R-DATA-8). Checked here rather than as the log is applied: nodes may
    /// differ in them while they are being changed. So only the node that runs
    /// the request refuses it; another one names the leader, whose limit may be
    /// higher.
    pub(crate) fn too_large(&self, ctx: &Ctx) -> Option<&'static str> {
        if self.longest_key > ctx.cfg.max_key_bytes {
            Some("key size")
        } else if self.longest_value > ctx.cfg.max_value_bytes {
            Some("value size")
        } else {
            None
        }
    }
}

/// The answer to a write, or to a transaction.
pub(crate) fn respond(outcome: TxnOutcome, ts: u64, txn: bool) -> Result<pb::Response, Error> {
    use pb::response::Result as R;
    if txn {
        return Ok(response(ts, R::Txn(wire::txn_outcome_to_pb(outcome))));
    }
    match outcome {
        TxnOutcome::Committed(o) => match <[_; 1]>::try_from(o) {
            Ok([o]) => Ok(response(ts, R::Write(wire::write_outcome_to_pb(o)))),
            // A remembered reply, to a transaction.
            Err(_) => Err(Error::InvalidArgument(
                "sequence number already used by another kind of request".into(),
            )),
        },
        TxnOutcome::Aborted(failed) => {
            // Invariant: one that aborts says why.
            Err(failed.into_iter().next().expect("a reason").1)
        }
    }
}

/// The error of one that did not find a keyspace which there is: created, but
/// its group had not installed it, or it was nowhere when the parts were made.
/// It is to run again (R-PART-6).
pub(crate) fn moved(ctx: &Ctx, outcome: &TxnOutcome) -> Option<Error> {
    let TxnOutcome::Aborted(failed) = outcome else {
        return None;
    };
    let mut errors = failed.iter().map(|(_, e)| e);
    let there = |e: &&Error| matches!(e, Error::KeyspaceNotFound(k) if ctx.locate(k).is_some());
    errors.find(there).cloned()
}

/// A response that refuses a request, about `keyspace` if any. One to be sent
/// elsewhere says to which group, as its shard may have moved.
fn refusal(ctx: &Ctx, keyspace: Option<&str>, e: &Error) -> pb::Response {
    let mut r = error_response(e);
    if let Some(pb::response::Result::Error(p)) = &mut r.result
        && matches!(e, Error::NotLeader { .. })
    {
        p.group = keyspace.and_then(|k| ctx.locate(k));
    }
    r
}

/// Run a request; one that its group cannot serve yet did nothing: run it
/// again, from `again`, once it can. That is a read at a timestamp not
/// resolved yet (R-CONS-5), and a request for a keyspace that the group has not
/// installed yet, or gave another group (R-PART-8).
async fn run_waiting(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    no_forward: bool,
    deadline: Instant,
    again: impl Fn() -> Result<pb::Request, Error>,
) -> Result<pb::Response, Error> {
    let group_of = |req: &pb::Request| {
        let op = req.op.as_ref();
        op.map_or(0, |op| {
            wire::request_group(op, ctx.dbs.count(), |k| ctx.locate(k))
        })
    };
    // About a keyspace this node does not know: to where it is (R-WIRE-2).
    if let Some(k) = req.op.as_ref().and_then(wire::request_keyspace)
        && ctx.locate(k).is_none()
    {
        match Box::pin(find(ctx, k, deadline)).await? {
            Place::Nowhere => return Err(Error::KeyspaceNotFound(k.to_string())),
            Place::At(leader) if no_forward => {
                return Err(Error::NotLeader {
                    leader: Some(leader),
                });
            }
            Place::At(leader) => {
                return Box::pin(ctx.forwarder.forward(&leader, req, deadline)).await;
            }
            Place::Here => Box::pin(wait_located(ctx, k, deadline)).await?,
        }
    }
    // The node that runs a transaction, leader or not, sends each part to
    // its keyspace's group, so it has to know them all. One that is nowhere
    // fails its part.
    if let Some(pb::request::Op::Txn(t)) = &req.op
        && (no_forward || ctx.leader_addr(group_of(&req)).is_none())
    {
        for k in wire::txn_keyspaces(t) {
            if ctx.locate(k).is_none()
                && !matches!(Box::pin(find(ctx, k, deadline)).await?, Place::Nowhere)
            {
                Box::pin(wait_located(ctx, k, deadline)).await?;
            }
        }
    }
    let mut req = Some(req);
    let mut unresolved = Duration::from_millis(1);
    loop {
        let req = match req.take() {
            Some(r) => r,
            None => again()?,
        };
        match run(ctx, req, no_forward, deadline).await {
            Err(Error::NotResolved { .. }) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(Error::DeadlineExceeded);
                }
                let pause = tokio::time::sleep(unresolved.min(deadline - now));
                trace::wait(Stage::Resolve, pause).await;
                unresolved = (unresolved * 2).min(MAX_RESOLVE_PAUSE);
            }
            Err(Error::KeyspaceNotFound(k)) if ctx.locate(&k).is_some() => {
                // Created, but its group has not installed it yet: that
                // group's leader is about to (R-PART-6). Or that leader's
                // copy of the directory is behind this one. Or its shard went
                // to another group, which this copy is about to say.
                let now = Instant::now();
                if now >= deadline {
                    return Err(unavailable(format!(
                        "keyspace {k} is not yet installed in its group"
                    )));
                }
                let pause = tokio::time::sleep(INSTALL_PAUSE.min(deadline - now));
                trace::wait(Stage::Install, pause).await;
            }
            Err(Error::NotLeader { mut leader }) => {
                let req = again()?;
                // A replica only knows that it does not lead. The directory may
                // have learned of the keyspace meanwhile.
                if leader.is_none() {
                    leader = ctx.leader_addr(group_of(&req));
                }
                let of = req.op.as_ref().and_then(wire::request_keyspace);
                return Ok(refusal(ctx, of, &Error::NotLeader { leader }));
            }
            r => return r,
        }
    }
}

/// The longest pause between two looks at whether a timestamp is resolved.
const MAX_RESOLVE_PAUSE: Duration = Duration::from_millis(8);

/// The longest a request waits for a feed to have something. Its place is taken
/// even if its connection is gone.
const MAX_FEED_WAIT: Duration = Duration::from_secs(10);

/// The shortest and the longest pause of a feed that waits for something new,
/// after a write that was not for it.
const FEED_PAUSE: Duration = Duration::from_millis(5);
const MAX_FEED_PAUSE: Duration = Duration::from_millis(10);

/// How long a group's leader waits for an install it proposed before it
/// proposes another.
pub(crate) const INSTALL_RETRY: Duration = Duration::from_millis(500);

/// The most shards in one answer.
const MAX_SHARDS: usize = 1_000;

/// How long another node has to say what it counted.
const REPORT_WAIT: Duration = Duration::from_secs(2);

/// Keyspaces one topology request may ask the groups of.
const MAX_PLACEMENTS: usize = 64;

/// The pause between two looks at whether a group has installed a
/// keyspace definition.
const INSTALL_PAUSE: Duration = Duration::from_millis(2);

/// Wait until this node's directory has a keyspace that exists.
async fn wait_located(ctx: &Ctx, name: &str, deadline: Instant) -> Result<(), Error> {
    while ctx.locate(name).is_none() {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        let pause = tokio::time::sleep(INSTALL_PAUSE.min(deadline - now));
        trace::wait(Stage::Install, pause).await;
    }
    Ok(())
}

/// Wait until the group holding keyspace `name` has installed the
/// definition of it that the directory holds now (R-PART-6). A schema change's reply waits
/// for this, so that a request after it finds the change in place.
async fn wait_installed(ctx: &Ctx, name: &str, deadline: Instant) -> Result<(), Error> {
    loop {
        // Anew each time: a shard may move meanwhile. While it does, its next
        // group is the one to look at.
        let dir = ctx.dbs[layout::META_GROUP as usize].directory();
        let moves = dir.keyspaces.get(name).is_ok_and(|d| d.moving.is_some());
        if !moves && ctx.installed(&dir, name) {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(unavailable(format!(
                "keyspace {name} is defined, but not yet installed in its group"
            )));
        }
        let pause = tokio::time::sleep(INSTALL_PAUSE.min(deadline - now));
        trace::wait(Stage::Install, pause).await;
    }
}

/// A response without an id, which its connection fills in.
fn response(ts: u64, result: pb::response::Result) -> pb::Response {
    pb::Response {
        ts,
        result: Some(result),
        ..Default::default()
    }
}

/// Where a keyspace is that this node's directory lacks.
enum Place {
    /// In a group the node at this address leads.
    At(String),
    /// In a group this node leads: its directory is about to have it.
    Here,
    Nowhere,
}

/// Find a keyspace this node's directory lacks. Only the meta group's
/// leader can tell (R-PART-6): ask it, or, on that node, make sure the
/// directory has every change committed. Whatever fails here, the request
/// this is for has not run.
async fn find(ctx: &Ctx, keyspace: &str, deadline: Instant) -> Result<Place, Error> {
    let meta = layout::META_GROUP;
    let unknown = || Error::NotLeader { leader: None };
    if ctx.leads(meta) {
        read_permit(ctx, meta, deadline).await?;
        return match ctx.locate(keyspace) {
            None => Ok(Place::Nowhere),
            Some(r) if ctx.leads(r) => Ok(Place::Here),
            Some(r) => ctx.leader_addr(r).map(Place::At).ok_or_else(unknown),
        };
    }
    let addr = ctx.leader_addr(meta).ok_or_else(unknown)?;
    let ask = pb::Request {
        op: Some(pb::request::Op::Topology(pb::TopologyRequest {
            keyspaces: vec![keyspace.to_string()],
        })),
        ..Default::default()
    };
    let answer = match ctx.forwarder.forward(&addr, ask, deadline).await {
        Ok(a) => a,
        Err(Error::DeadlineExceeded) => return Err(Error::DeadlineExceeded),
        Err(_) => return Err(unknown()),
    };
    let t = match answer.result {
        // Its word counts only while it leads the meta group.
        Some(pb::response::Result::Topology(t)) if t.leads.first() == Some(&true) => t,
        _ => return Err(unknown()),
    };
    let Some(group) = t.placements.first().and_then(|p| p.group) else {
        return Ok(Place::Nowhere);
    };
    match t.leaders.get(group as usize) {
        Some(a) if Some(a) == ctx.peer_addr(ctx.cfg.id).as_ref() => Ok(Place::Here),
        Some(a) if !a.is_empty() => Ok(Place::At(a.clone())),
        _ => Err(unknown()),
    }
}

/// Run one request on this node, or forward it to the leader of its group.
pub(crate) async fn run(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    no_forward: bool,
    deadline: Instant,
) -> Result<pb::Response, Error> {
    use pb::request::Op;
    let mode = read_mode(&req)?;
    // A group another node leads: forward the request there, unless it
    // asks for a redirect (R-WIRE-2). With no leader known, it runs here
    // and is answered `NotLeader`. A read that need not be strong runs
    // here first (R-CONS-3), and so does a scan if this node has a replica
    // (R-HA-7).
    let feed = matches!(req.op, Some(Op::Changes(_)));
    let scan = matches!(req.op, Some(Op::Scan(_)));
    if !no_forward
        && mode.is_none()
        && !feed
        && let Some(op) = req.op.as_ref().filter(|op| !matches!(op, Op::Topology(_)))
    {
        let group = wire::request_group(op, ctx.dbs.count(), |k| ctx.locate(k));
        if let Some(addr) = ctx.leader_addr(group)
            && !(scan && ctx.dbs[group as usize].held())
        {
            return Box::pin(ctx.forwarder.forward(&addr, req, deadline)).await;
        }
    }
    // Only the meta group's leader knows which nodes are live.
    let lists = match &req.op {
        Some(Op::Nodes(n)) => n.action() == pb::nodes_request::Action::List,
        Some(Op::Shards(s)) => s.r#move.is_none(),
        _ => false,
    };
    let original = (mode.is_some() || feed || scan || lists).then(|| req.clone());
    let origin = req.origin;
    let op = req
        .op
        .ok_or_else(|| Error::InvalidArgument("request without an operation".into()))?;
    // Only writes run in a session (R-API-6); an origin anywhere else would
    // promise a deduplication that does not happen.
    if origin.is_some()
        && !matches!(
            op,
            Op::Put(_)
                | Op::AddKeys(_)
                | Op::RemoveKeys(_)
                | Op::Delete(_)
                | Op::Increment(_)
                | Op::SetTtl(_)
                | Op::Txn(_)
        )
    {
        return Err(Error::InvalidArgument(
            "only writes and transactions carry an origin".into(),
        ));
    }
    let group = wire::request_group(&op, ctx.dbs.count(), |k| ctx.locate(k));
    // No keyspace is in the meta group: it is nowhere, or this node learned
    // only just now where.
    if group == layout::META_GROUP
        && let Some(k) = wire::request_keyspace(&op)
    {
        return Err(Error::KeyspaceNotFound(k.to_string()));
    }
    let used = crate::usage::Usage::sample(&op);
    let origin = origin_of(ctx, &op, origin)?;
    let call = Call {
        ctx,
        db: &ctx.dbs[group as usize],
        group,
        mode,
        scan,
        original,
        no_forward,
        deadline,
    };
    let served = match op {
        Op::Topology(t) => Box::pin(topology(ctx, t, deadline)).await,
        Op::Get(g) => call.get(g).await,
        Op::GetBy(g) => call.get_by(g).await,
        Op::GetMany(g) => call.get_many(g).await,
        Op::Scan(s) => call.scan(s).await,
        Op::Changes(c) => Box::pin(call.changes(c)).await,
        Op::Batch(w) => {
            let results = batch(ctx, w.ops, no_forward, deadline).await?;
            // This node leads none of it, so none of it ran: say so once,
            // as for a single write, and the client looks elsewhere.
            if let Some(e) = all_redirected(&results) {
                return Err(e);
            }
            let ts = results.iter().map(|r| r.ts).max().unwrap_or(0);
            let results = pb::BatchResponse { results };
            Ok(response(ts, pb::response::Result::Batch(results)))
        }
        Op::DeleteRange(d) => Box::pin(call.delete_range(d)).await,
        Op::CreateKeyspace(c) => Box::pin(call.create_keyspace(c)).await,
        Op::CreateIndex(c) => Box::pin(call.create_index(c)).await,
        Op::RegisterSession(r) => {
            let session = wire::session_from_pb(&r.session)?;
            let missing = || Error::KeyspaceNotFound(r.keyspace.clone());
            let shard = ctx.shard(&r.keyspace).ok_or_else(missing)?;
            call.ask(|tx| Input::RegisterSession(group, shard, session, tx))
                .await
        }
        Op::Nodes(n) => Box::pin(call.nodes(n)).await,
        Op::Shards(s) => Box::pin(call.shards(s)).await,
        Op::ReadPoint(r) => call.read_point(r).await,
        write => call.write(prepare(ctx, group, write)?, origin).await,
    };
    // A weaker read that this node had to pass on counts on both.
    if let Some(used) = used
        && served.is_ok()
    {
        ctx.usage.count(used);
    }
    served
}

/// What `read` finds of what is `asked`. It runs here if it finds all in memory,
/// and else on a thread that may wait for the disk, so that the requests which this
/// thread serves do not (R-LAT-1).
async fn from_disk<A, T>(
    ctx: &Ctx,
    deadline: Instant,
    asked: A,
    read: impl Fn(&A) -> Result<T, Error> + Send + 'static,
) -> Result<T, Error>
where
    A: Send + 'static,
    T: Send + 'static,
{
    match vfs::without_waiting(|| read(&asked)) {
        Some(r) => r,
        None => {
            let turn = disk_turn(ctx, deadline).await?;
            found(on_disk(turn, move || read(&asked))).await
        }
    }
}

/// Wait until fewer than [`MAX_DISK_READS`] wait for the disk, but not past the
/// deadline (R-API-3).
async fn disk_turn(ctx: &Ctx, deadline: Instant) -> Result<OwnedSemaphorePermit, Error> {
    let turn = ctx.disk_reads.clone().acquire_owned();
    let turn = tokio::time::timeout_at(deadline.into(), turn).await;
    // Invariant: it is never closed.
    let turn = turn.map_err(|_| Error::DeadlineExceeded)?;
    Ok(turn.expect("an open semaphore"))
}

/// Start `read` on a thread that may wait for the disk.
fn on_disk<T: Send + 'static>(
    turn: OwnedSemaphorePermit,
    read: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> JoinHandle<Result<T, Error>> {
    tokio::task::spawn_blocking(move || {
        let _turn = turn;
        read()
    })
}

/// What a read that [`on_disk`] started found.
async fn found<T>(read: JoinHandle<Result<T, Error>>) -> Result<T, Error> {
    let r = read.await;
    r.map_err(|e| Error::Storage(format!("a read ended: {e}")))?
}

/// Records that several threads read, each the next one that none has begun.
struct Many {
    keyspace: String,
    pks: Vec<Tuple>,
    at: At,
    next: AtomicUsize,
    /// What those read so far take.
    bytes: AtomicUsize,
}

impl Many {
    /// What an answer holds: well within a frame, keys included. The client asks
    /// for the rest at the same timestamp (R-API-8).
    const BUDGET: usize = zeta_core::limits::MAX_SCAN_BYTES;

    /// Read until they fill an answer. Whoever takes one reads it, so all that
    /// are read follow each other.
    fn read(&self) -> Result<Vec<(usize, Option<Record>)>, Error> {
        let mut out = Vec::new();
        while self.bytes.load(Relaxed) < Self::BUDGET {
            let i = self.next.fetch_add(1, Relaxed);
            let Some(pk) = self.pks.get(i) else { break };
            let r = self.at.get(&self.keyspace, pk)?;
            self.bytes
                .fetch_add(r.as_ref().map_or(0, Record::size), Relaxed);
            out.push((i, r));
        }
        Ok(out)
    }
}

/// The records under `pks`, as many of the first as fit an answer. If some are on
/// disk, as many threads read them as are free, but at least one.
async fn many_from_disk(
    ctx: &Ctx,
    deadline: Instant,
    keyspace: String,
    pks: Vec<Tuple>,
    at: At,
) -> Result<Vec<Option<Record>>, Error> {
    let all = || at.get_many(&keyspace, &pks, Many::BUDGET);
    if let Some(r) = vfs::without_waiting(all) {
        return r;
    }
    let most = pks.len().min(MANY_PARTS);
    let many = Arc::new(Many {
        keyspace,
        pks,
        at,
        next: AtomicUsize::new(0),
        bytes: AtomicUsize::new(0),
    });
    let first = disk_turn(ctx, deadline).await?;
    let free = std::iter::from_fn(|| ctx.disk_reads.clone().try_acquire_owned().ok());
    let reads: Vec<_> = std::iter::once(first)
        .chain(free)
        .take(most)
        .map(|turn| {
            let many = many.clone();
            on_disk(turn, move || many.read())
        })
        .collect();
    let mut out = Vec::new();
    for read in reads {
        out.extend(found(read).await?);
    }
    Ok(fitting(out, Many::BUDGET))
}

/// Of records that follow each other, given in any order, the first until they take
/// `budget`: what reading one after another would have ended with. Threads that read
/// at once pass it by up to a record each.
fn fitting(mut records: Vec<(usize, Option<Record>)>, budget: usize) -> Vec<Option<Record>> {
    records.sort_unstable_by_key(|(i, _)| *i);
    let mut bytes = 0;
    let first = records.into_iter().take_while(|(_, r)| {
        let fits = bytes < budget;
        bytes += r.as_ref().map_or(0, Record::size);
        fits
    });
    first.map(|(_, r)| r).collect()
}

/// Reads that wait for the disk at once: as many as keep an NVMe drive busy.
pub(crate) const MAX_DISK_READS: usize = 64;

/// The most threads that read the records of one request for many.
const MANY_PARTS: usize = 16;

/// A request running on this node, and what running it needs whatever its
/// operation.
struct Call<'a> {
    ctx: &'a Arc<Ctx>,
    /// This node's replica of the request's group.
    db: &'a Arc<Db>,
    group: u32,
    /// How stale a read may be; `None` for a strong one.
    mode: Option<Mode>,
    /// A scan, which any replica may serve (R-HA-7).
    scan: bool,
    /// The request as it came, if another node may have to run it: a read
    /// this replica is not fresh enough for, or a listing of nodes, which
    /// goes to the meta group's leader.
    original: Option<pb::Request>,
    no_forward: bool,
    deadline: Instant,
}

impl Call<'_> {
    fn leads(&self) -> bool {
        self.ctx.leads(self.group)
    }

    /// Send the request on to its group's leader.
    async fn redirect(self) -> Result<pb::Response, Error> {
        redirect(
            self.ctx,
            self.group,
            self.original,
            self.no_forward,
            self.deadline,
        )
        .await
    }

    /// As of when another replica of the group may serve a strong scan, and what
    /// it has to have applied for that (R-HA-7).
    async fn read_point(self, r: pb::ReadPointRequest) -> Result<pb::Response, Error> {
        let ts = order::read_ts(
            self.ctx,
            self.db,
            self.group,
            Records::All(&r.keyspace),
            r.at,
            self.deadline,
        )
        .await?;
        let status = &self.ctx.status[self.group as usize];
        // Invariant: only a group that has them gives a read its timestamp.
        let reads = status.order_reads.get().expect("an ordered group");
        let index = reads.index();
        if reads.untold() {
            // If it cannot be asked now, the next tick does it.
            let _ = submit(self.ctx, Input::Tell(self.group));
        }
        if r.stale {
            status.stale_reads_at.store(now_ms(), Relaxed);
        }
        let point = pb::ReadPointResponse { index };
        Ok(response(ts, pb::response::Result::ReadPoint(point)))
    }

    /// Read what `asked` says in the request's mode with `read`, from a
    /// snapshot this replica has, or send the request to the leader. `records` says
    /// which records it is about, and `cursor` is the timestamp a scan goes on at.
    async fn read<A: Send + Sync + 'static, T: Send + 'static>(
        self,
        cursor: Option<u64>,
        asked: A,
        records: impl FnOnce(&A) -> Records<'_>,
        read: impl AsyncFnOnce(&Arc<Ctx>, A, At) -> Result<T, Error>,
        respond: impl FnOnce(T) -> pb::Response,
    ) -> Result<pb::Response, Error> {
        let exact = cursor.or(match self.mode {
            Some(Mode::AsOf(t)) => Some(t),
            _ => None,
        });
        let served = match fresh(self.ctx, self.db, self.group, self.mode, cursor) {
            // The leader knows when nothing can change there any more before
            // its log says so.
            Err(Error::NotResolved { .. }) if self.leads() => Fresh::Strong,
            r => r?,
        };
        let snapshot = match served {
            Fresh::At(snapshot) => snapshot,
            Fresh::Strong | Fresh::Elsewhere if self.scan && !self.leads() => {
                let stale = self.mode.is_some() && exact.is_none();
                let (ctx, group) = (self.ctx, self.group);
                let (Records::All(keyspace) | Records::Of(keyspace, _) | Records::By(keyspace, ..)) =
                    records(&asked);
                match follow(ctx, self.db, group, keyspace, exact, stale, self.deadline).await {
                    Some(snapshot) => snapshot,
                    None => return Box::pin(self.redirect()).await,
                }
            }
            Fresh::Strong => {
                let ts = order::read_ts(
                    self.ctx,
                    self.db,
                    self.group,
                    records(&asked),
                    exact,
                    self.deadline,
                )
                .await?;
                self.db.as_of(ts)?
            }
            Fresh::Elsewhere => return Box::pin(self.redirect()).await,
        };
        if self.scan && self.mode.is_none() && !self.leads() {
            self.ctx.gauges.followed.fetch_add(1, Relaxed);
        }
        let read = read(self.ctx, asked, snapshot);
        Ok(respond(trace::wait(Stage::Read, read).await?))
    }

    async fn get(self, g: pb::GetRequest) -> Result<pb::Response, Error> {
        let pk = wire::tuple_from_pb(g.pk)?;
        let deadline = self.deadline;
        self.read(
            None,
            (g.keyspace, pk),
            |(keyspace, pk)| Records::Of(keyspace, std::slice::from_ref(pk)),
            async |ctx, asked, at| {
                let ts = at.ts();
                let get = move |(keyspace, pk): &(String, Tuple)| at.get(keyspace, pk);
                Ok((from_disk(ctx, deadline, asked, get).await?, ts))
            },
            record_response,
        )
        .await
    }

    async fn get_by(self, g: pb::GetByRequest) -> Result<pb::Response, Error> {
        let key = wire::tuple_from_pb(g.key)?;
        let deadline = self.deadline;
        self.read(
            None,
            (g.keyspace, g.index, key),
            |(keyspace, index, key)| Records::By(keyspace, index, key),
            async |ctx, asked, at| {
                let ts = at.ts();
                let get = move |(keyspace, index, key): &(String, String, Tuple)| {
                    at.get_by(keyspace, index, key)
                };
                Ok((from_disk(ctx, deadline, asked, get).await?, ts))
            },
            record_response,
        )
        .await
    }

    async fn get_many(self, g: pb::GetManyRequest) -> Result<pb::Response, Error> {
        let pks = g
            .pks
            .into_iter()
            .map(|t| wire::tuple_from_pb(Some(t)))
            .collect::<Result<Vec<_>, _>>()?;
        let deadline = self.deadline;
        self.read(
            None,
            (g.keyspace, pks),
            |(keyspace, pks)| Records::Of(keyspace, pks),
            async |ctx, (keyspace, pks), at| {
                let ts = at.ts();
                Ok((many_from_disk(ctx, deadline, keyspace, pks, at).await?, ts))
            },
            |(records, ts)| {
                let records = records
                    .into_iter()
                    .map(|r| pb::GetResponse {
                        record: r.map(wire::record_to_pb),
                    })
                    .collect();
                let records = pb::GetManyResponse { records };
                response(ts, pb::response::Result::GetMany(records))
            },
        )
        .await
    }

    async fn scan(self, s: pb::ScanRequest) -> Result<pb::Response, Error> {
        let req = ScanRequest {
            keyspace: s.keyspace,
            index: (!s.index.is_empty()).then_some(s.index),
            start: wire::bound_from_pb(s.start)?,
            end: wire::bound_from_pb(s.end)?,
            reverse: s.reverse,
            limit: s.limit,
            cursor: (!s.cursor.is_empty()).then(|| s.cursor.to_vec()),
            filters: wire::filters_from_pb(s.filters)?,
        };
        let cursor = req.cursor.as_deref().map(Db::scan_cursor_ts).transpose()?;
        let (db, hlc, deadline) = (self.db, &self.ctx.hlc, self.deadline);
        // Each page holds the scan's snapshot on this node for a while
        // longer (E-0152); the client sends the pages after the first
        // to one node.
        if let Some(ts) = cursor {
            db.hold_snapshot(ts, hlc.now());
        }
        self.read(
            cursor,
            req,
            |req| Records::All(&req.keyspace),
            async |ctx, req, at| {
                let ts = at.ts();
                let page = move |req: &ScanRequest| {
                    let mut items = wire::ScanItems::default();
                    let scanned = at.scan_each(req, |key, r| items.add(key, r, req.limit))?;
                    Ok((items.into_items(), scanned))
                };
                let (items, scanned) = from_disk(ctx, deadline, req, page).await?;
                ctx.gauges.scans.count(scanned.visited, items.len());
                Ok(((items, scanned.cursor), ts))
            },
            |((items, next), ts)| {
                if next.is_some() && cursor.is_none() {
                    db.hold_snapshot(ts, hlc.now());
                }
                let scan = pb::ScanResponse {
                    items,
                    cursor: next.map(Bytes::from).unwrap_or_default(),
                };
                response(ts, pb::response::Result::Scan(scan))
            },
        )
        .await
    }

    async fn changes(self, c: pb::ChangesRequest) -> Result<pb::Response, Error> {
        let wait = Duration::from_millis(c.wait_ms.into());
        let mut req = wire::changes_request_from_pb(c)?;
        // Nothing more comes once a round is where it is to end.
        let wait = if req.upto.is_none() {
            wait
        } else {
            Duration::ZERO
        };
        // With time left to read and to answer.
        let now = Instant::now();
        let left = self.deadline.saturating_duration_since(now);
        let until = now + wait.min(MAX_FEED_WAIT).min(left / 2);
        let written = &self.ctx.status[self.group as usize].written;
        let mut place = None;
        let mut pause = Duration::ZERO;
        let page = loop {
            // From before the read, so that no write after it goes unnoticed.
            let news = written.notified();
            // On a budget, so that feeds never crowd out foreground requests
            // (R-CDC-6). The permit covers the read only, not a forward.
            let read = match FeedPermit::take(self.ctx) {
                Some(_permit) => {
                    let (db, req) = (self.db.clone(), req.clone());
                    let read = from_disk(self.ctx, self.deadline, req, move |req| db.changes(req));
                    trace::wait(Stage::Read, read).await
                }
                // One write woke many: in turn.
                None if place.is_some() && Instant::now() < self.deadline => {
                    pause = (pause * 2).clamp(FEED_PAUSE, MAX_FEED_PAUSE);
                    trace::wait(Stage::Resolve, tokio::time::sleep(pause)).await;
                    continue;
                }
                None => Err(self.ctx.gauges.refuse(Refused::FeedReads, Some(5))),
            };
            let page = match read {
                Ok(p) => p,
                // Behind the cursor or the round's end: the leader waits for
                // it; any other replica sends it there.
                Err(Error::NotResolved { .. }) if !self.leads() => return self.redirect().await,
                Err(e) => return Err(e),
            };
            let nothing = page.changes.is_empty() && page.watermark.is_some();
            if !nothing || Instant::now() >= until {
                break page;
            }
            if place.is_none() {
                place = self.ctx.feed_waits.try_acquire().ok();
                if place.is_none() {
                    break page;
                }
            }
            // Not again what it has seen, such as changes of other keys.
            req.from = ChangesFrom::Cursor(page.cursor);
            // A group may write much that is not for this feed: look less often
            // each time that it was not.
            let quiet = async {
                tokio::time::sleep(pause).await;
                news.await;
            };
            let _ = trace::wait(Stage::Resolve, tokio::time::timeout_at(until.into(), quiet)).await;
            pause = (pause * 2).clamp(FEED_PAUSE, MAX_FEED_PAUSE);
        };
        // A page reports its watermark, not a timestamp.
        let page = wire::changes_page_to_pb(page);
        Ok(response(0, pb::response::Result::Changes(page)))
    }

    /// Delete the first records of a range of keys, as many as fit in a
    /// batch, and say where the next step starts (R-API-8).
    async fn delete_range(self, d: pb::DeleteRangeRequest) -> Result<pb::Response, Error> {
        use pb::response::Result as R;
        // The leader picks the records: a follower's state may lag.
        if !self.leads() {
            return self.redirect().await;
        }
        let req = ScanRequest {
            keyspace: d.keyspace.clone(),
            index: None,
            start: wire::bound_from_pb(d.start)?,
            end: wire::bound_from_pb(d.end)?,
            reverse: false,
            limit: zeta_core::limits::MAX_BATCH_OPS as u32,
            cursor: None,
            filters: vec![],
        };
        // As a strong read: a new leader that has not yet applied
        // every acknowledged write must not miss its records.
        let ts = order::read_ts(
            self.ctx,
            self.db,
            self.group,
            Records::All(&d.keyspace),
            None,
            self.deadline,
        )
        .await?;
        let at = self.db.as_of(ts)?;
        let page = from_disk(self.ctx, self.deadline, req, move |req| at.scan(req)).await?;
        // The next step starts at the last key, not after it: under a
        // scan's prefix bounds, "after (1)" would skip (1, x) too. The
        // key itself is deleted by then, or has expired. Not the last
        // record's key: a page of expired ones has none (R-API-9).
        let next = page
            .cursor
            .map(|c| Db::scan_cursor_pk(&c))
            .transpose()?
            .map(std::ops::Bound::Included);
        let ops = page
            .items
            .iter()
            .map(|i| pb::Request {
                op: Some(pb::request::Op::Delete(pb::DeleteRequest {
                    keyspace: d.keyspace.clone(),
                    pk: Some(wire::tuple_to_pb(&i.record.pk)),
                    cond: None,
                })),
                ..Default::default()
            })
            .collect();
        let mut deleted = 0;
        let mut ts = 0;
        for r in batch(self.ctx, ops, self.no_forward, self.deadline).await? {
            ts = ts.max(r.ts);
            match r.result {
                Some(R::Write(w)) => deleted += u32::from(w.existed),
                Some(R::Error(e)) => return Err(wire::error_from_pb(e)),
                _ => return Err(unavailable("unexpected response type")),
            }
        }
        let next = next.as_ref().map(wire::bound_to_pb);
        let deleted = pb::DeleteRangeResponse { deleted, next };
        Ok(response(ts, R::DeleteRange(deleted)))
    }

    async fn create_keyspace(self, c: pb::CreateKeyspaceRequest) -> Result<pb::Response, Error> {
        let name = c.name.clone();
        let indexes = c.indexes.into_iter().map(wire::index_def_from_pb).collect();
        // The node's default, resolved here so that the log entry says for
        // every replica (R-CDC-5).
        let changes = c.changes.unwrap_or(self.ctx.cfg.changes);
        let group = self.group;
        let input = |tx| Input::CreateKeyspace(group, c.name, indexes, changes, c.home, tx);
        ask(self.ctx, self.deadline, input).await?;
        wait_installed(self.ctx, &name, self.deadline).await?;
        Ok(self.done())
    }

    async fn create_index(self, c: pb::CreateIndexRequest) -> Result<pb::Response, Error> {
        let name = c.keyspace.clone();
        let index = c
            .index
            .map(wire::index_def_from_pb)
            .ok_or_else(|| Error::InvalidArgument("missing index".into()))?;
        let group = self.group;
        let input = |tx| Input::CreateIndex(group, c.keyspace, index, tx);
        ask(self.ctx, self.deadline, input).await?;
        wait_installed(self.ctx, &name, self.deadline).await?;
        Ok(self.done())
    }

    /// List the nodes, or change one and answer with the list.
    async fn nodes(self, n: pb::NodesRequest) -> Result<pb::Response, Error> {
        if n.action() != pb::nodes_request::Action::List {
            let group = self.group;
            let input = |tx| Input::Nodes(group, n, tx);
            ask(self.ctx, self.deadline, input).await?;
        } else if !self.leads() {
            return self.redirect().await;
        }
        Ok(response(
            0,
            pb::response::Result::Nodes(node_list(self.ctx)),
        ))
    }

    /// Move a shard, list them, or say what they are used for.
    async fn shards(self, s: pb::ShardsRequest) -> Result<pb::Response, Error> {
        let report = match s.r#use() {
            pb::ShardUse::Unspecified => None,
            pb::ShardUse::Node => Some(self.ctx.usage.counted()),
            pb::ShardUse::Cluster if !self.leads() => return self.redirect().await,
            pb::ShardUse::Cluster => Some(self.shard_report().await?),
        };
        if report.is_some() {
            let shards = pb::ShardsResponse {
                report,
                ..Default::default()
            };
            return Ok(response(0, pb::response::Result::Shards(shards)));
        }
        let shards = match s.r#move {
            Some(m) => {
                let shard = self.move_shard(m.keyspace, m.group).await?;
                pb::ShardsResponse {
                    shards: vec![shard],
                    ..Default::default()
                }
            }
            None if !self.leads() => return self.redirect().await,
            None => {
                read_permit(self.ctx, self.group, self.deadline).await?;
                let dir = self.db.directory();
                let names = &dir.keyspaces.by_name;
                let mut all: Vec<_> = names.values().filter(|d| d.name > s.after).collect();
                all.sort_unstable_by(|a, b| a.name.cmp(&b.name));
                pb::ShardsResponse {
                    more: all.len() > MAX_SHARDS,
                    shards: all
                        .iter()
                        .take(MAX_SHARDS)
                        .map(|d| shard_to_pb(d))
                        .collect(),
                    report: None,
                }
            }
        };
        Ok(response(0, pb::response::Result::Shards(shards)))
    }

    /// What the shards are used for, as all nodes counted it (R-OBS-7).
    async fn shard_report(&self) -> Result<pb::ShardReport, Error> {
        read_permit(self.ctx, self.group, self.deadline).await?;
        let asked = pb::ShardsRequest {
            r#use: pb::ShardUse::Node as i32,
            ..Default::default()
        };
        let asked = pb::Request {
            op: Some(pb::request::Op::Shards(asked)),
            ..Default::default()
        };
        let mut nodes = tokio::task::JoinSet::new();
        let others = node_list(self.ctx).nodes.into_iter();
        for n in others.filter(|n| n.member && n.slot != self.ctx.cfg.id) {
            let (ctx, req) = (self.ctx.clone(), asked.clone());
            let deadline = self.deadline.min(Instant::now() + REPORT_WAIT);
            nodes.spawn(async move {
                let r = match n.live {
                    true => ctx.forwarder.forward(&n.addr, req, deadline).await.ok(),
                    false => None,
                };
                match r.and_then(|r| r.result) {
                    Some(pb::response::Result::Shards(s)) => (n.slot, s.report),
                    _ => (n.slot, None),
                }
            });
        }
        let (mut counted, mut silent) = (vec![self.ctx.usage.counted()], Vec::new());
        while let Some(r) = nodes.join_next().await {
            // Invariant: none of them panics or is cancelled.
            match r.expect("a node was asked") {
                (_, Some(r)) => counted.push(r),
                (slot, None) => silent.push(slot),
            }
        }
        silent.sort_unstable();
        let dir = self.db.directory();
        let table = self.db.placement();
        let groups: Vec<u32> = (1..=table.in_use).collect();
        let known = self.db.nodes();
        let site = |g| {
            let led_by = known.get(&slot_of(self.ctx.leader(g)));
            let site = crate::usage::Site {
                led_in: led_by.map(|n| n.region.clone()).unwrap_or_default(),
                home: table.home_of(g).first().cloned(),
            };
            (g, site)
        };
        let sites = (0..self.ctx.dbs.count()).map(site).collect();
        let from: Vec<_> = counted
            .iter_mut()
            .flat_map(|c| std::mem::take(&mut c.from))
            .collect();
        // Away from the network threads: there may be thousands of keyspaces.
        let work = move || {
            let all = dir.keyspaces.by_name.values();
            let at = |d: &Arc<zeta_core::catalog::KeyspaceDef>| crate::usage::Place {
                group: d.group,
                moving: d.moving.is_some() || d.goal.is_some(),
            };
            let place = all.map(|d| (d.name.clone(), at(d))).collect();
            let alike = |a, b| table.home_of(a) == table.home_of(b);
            let report = crate::usage::report(counted, &place, &groups, alike);
            let from = crate::usage::from_where(from, &place, &report.groups, &sites);
            pb::ShardReport { from, ..report }
        };
        let report = tokio::task::spawn_blocking(work)
            .await
            .map_err(|e| unavailable(e.to_string()))?;
        Ok(pb::ShardReport { silent, ..report })
    }

    /// Move the shard of `keyspace` to group `to`, and wait until it is there.
    async fn move_shard(&self, keyspace: String, to: u32) -> Result<pb::Shard, Error> {
        let input = |tx| Input::SendShard(self.group, keyspace.clone(), to, tx);
        ask(self.ctx, self.deadline, input).await?;
        loop {
            let dir = self.db.directory();
            let def = dir.keyspaces.get(&keyspace)?;
            if def.moving.is_none() && def.goal.is_none() && def.group == to {
                return Ok(shard_to_pb(def));
            }
            // Somebody else had another idea.
            let home = def.home();
            if home != to {
                return Err(Error::InvalidArgument(format!(
                    "keyspace {keyspace} was sent to group {home} meanwhile"
                )));
            }
            let now = Instant::now();
            // Another node knows more once this one stops.
            if now >= self.deadline || self.ctx.order.stopped.load(Ordering::SeqCst) {
                return Err(unavailable(format!(
                    "keyspace {keyspace} is still on its way to group {to}, and goes on"
                )));
            }
            let pause = tokio::time::sleep(INSTALL_PAUSE.min(self.deadline - now));
            trace::wait(Stage::Install, pause).await;
        }
    }

    /// Have the replica thread do something, and answer with its result.
    async fn ask(self, input: impl FnOnce(ReplyTx) -> Input) -> Result<pb::Response, Error> {
        ask(self.ctx, self.deadline, input).await?;
        Ok(self.done())
    }

    /// Run a write or a transaction.
    async fn write(self, p: Prepared, origin: Option<Origin>) -> Result<pb::Response, Error> {
        // One across groups runs on any node, but a client that follows
        // leaders chose this one for a group that it should lead.
        let runs = self.leads() || (p.parts.len() > 1 && !self.no_forward);
        if let Some(over) = p.too_large(self.ctx) {
            return Err(match runs {
                true => Error::LimitExceeded(over),
                false => Error::NotLeader {
                    leader: self.ctx.leader_addr(self.group),
                },
            });
        }
        let txn = p.txn;
        let (outcome, ts) = self.order(p, origin).await?;
        respond(outcome, ts, txn)
    }

    /// Run it, and return its commit timestamp too.
    async fn order(&self, p: Prepared, origin: Option<Origin>) -> Result<(TxnOutcome, u64), Error> {
        let ctx = self.ctx;
        let here = matches!(&p.parts[..], [p] if p.group == self.group);
        if here && !self.leads() {
            // Before any of it is sent, so that whoever asked can go elsewhere.
            return Err(Error::NotLeader {
                leader: ctx.leader_addr(self.group),
            });
        }
        let (outcome, ts) = order::run(ctx, p, origin, self.deadline).await?;
        match moved(ctx, &outcome) {
            Some(e) => Err(e),
            None => Ok((outcome, ts)),
        }
    }

    fn done(&self) -> pb::Response {
        // The change's commit timestamp, or a later one: enough for a
        // session to read its writes (R-CONS-6). The change is in: a
        // failure to read the timestamp only leaves the session's as it
        // was.
        let ts = self.db.applied_ts().unwrap_or(0);
        response(ts, pb::response::Result::Ok(pb::Empty {}))
    }
}

fn shard_to_pb(d: &zeta_core::catalog::KeyspaceDef) -> pb::Shard {
    pb::Shard {
        keyspace: d.name.clone(),
        group: d.group,
        moving_to: d.goal.or(d.moving),
    }
}

fn record_response((record, ts): (Option<Record>, u64)) -> pb::Response {
    let record = record.map(wire::record_to_pb);
    response(ts, pb::response::Result::Get(pb::GetResponse { record }))
}

/// Which node leads each group, and where the keyspaces asked about live.
async fn topology(
    ctx: &Ctx,
    t: pb::TopologyRequest,
    deadline: Instant,
) -> Result<pb::Response, Error> {
    if t.keyspaces.len() > MAX_PLACEMENTS {
        return Err(Error::LimitExceeded("keyspaces in a topology request"));
    }
    // Those known now: another may begin while this asks around.
    let count = ctx.dbs.count();
    let groups = 0..count;
    let leaders = groups
        .clone()
        // Unknown, or a single node (which has no peer addresses): empty.
        .map(|r| ctx.peer_addr(ctx.leader(r)).unwrap_or_default())
        .collect();
    let mut leads: Vec<bool> = groups.map(|r| ctx.leads(r)).collect();
    // The meta group's leader says that a keyspace does not exist only once
    // its directory has every change committed (R-PART-6). If it cannot make
    // sure, it may no longer be that leader.
    let meta = layout::META_GROUP as usize;
    if leads[meta] && t.keyspaces.iter().any(|k| ctx.locate(k).is_none()) {
        leads[meta] = read_permit(ctx, layout::META_GROUP, deadline).await.is_ok();
    }
    let placements = t
        .keyspaces
        .into_iter()
        .map(|k| pb::Placement {
            group: ctx.locate(&k).filter(|g| *g < count),
            keyspace: k,
        })
        .collect();
    let holders = (0..count)
        .map(|r| pb::Holders {
            slots: ctx.announced.holders(r),
        })
        .collect();
    let topology = pb::TopologyResponse {
        groups: count,
        leaders,
        placements,
        max_request_bytes: ctx.cfg.max_request_bytes() as u64,
        leads,
        holders,
    };
    Ok(response(0, pb::response::Result::Topology(topology)))
}

/// Run single writes of one group at once, each as a request of its own
/// with its own origin, and give each one's response in order: a write
/// result or an error (R-API-8). The replica's batching proposes them
/// together.
///
/// Boxed, as a `Send` future: it runs requests through [`run`], which
/// runs it, and the compiler cannot see through that cycle otherwise.
fn batch(
    ctx: &Arc<Ctx>,
    ops: Vec<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<pb::Response>, Error>> + Send + '_>> {
    Box::pin(batch_inner(ctx, ops, no_forward, deadline))
}

async fn batch_inner(
    ctx: &Arc<Ctx>,
    ops: Vec<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> Result<Vec<pb::Response>, Error> {
    use pb::request::Op;
    if ops.len() as u64 > zeta_core::limits::SESSION_WINDOW {
        return Err(Error::LimitExceeded("batch size"));
    }
    if ops.iter().any(|r| {
        !matches!(
            r.op,
            Some(
                Op::Put(_)
                    | Op::AddKeys(_)
                    | Op::RemoveKeys(_)
                    | Op::Delete(_)
                    | Op::Increment(_)
                    | Op::SetTtl(_)
            )
        ) || r.read.is_some()
    }) {
        return Err(Error::InvalidArgument(
            "a batch holds only puts, add_keys, remove_keys, deletes, adds and set_ttls".into(),
        ));
    }
    let mut set = tokio::task::JoinSet::new();
    let n = ops.len();
    let trace = trace::current();
    for (i, op) in ops.into_iter().enumerate() {
        let ctx = ctx.clone();
        // As a request of its own: it waits for an install too.
        set.spawn(async move {
            let what = metrics::OPS[metrics::op_index(op.op.as_ref())];
            let again = op.clone();
            let run = Box::pin(run_waiting(&ctx, op, no_forward, deadline, move || {
                Ok(again.clone())
            }));
            let (r, part) = trace::follow(&ctx.metrics, trace, run).await;
            (i, what, r, part)
        });
    }
    let mut out: Vec<Option<pb::Response>> = vec![None; n];
    while let Some(r) = set.join_next().await {
        let (i, what, r, part) =
            r.map_err(|e| Error::Unavailable(format!("a batched write failed: {e}")))?;
        trace::part_done(what, None, part);
        out[i] = Some(r.unwrap_or_else(|e| error_response(&e)));
    }
    // Invariant: every task above sent its index once.
    Ok(out
        .into_iter()
        .map(|r| r.expect("every write answered"))
        .collect())
}

/// The `NotLeader` that every write of a batch was answered with, if they
/// all were and name the same group and leader.
fn all_redirected(results: &[pb::Response]) -> Option<Error> {
    let first = &results.first()?.result;
    let Some(pb::response::Result::Error(e)) = first else {
        return None;
    };
    let same = e.code() == pb::ErrorCode::NotLeader && results.iter().all(|r| r.result == *first);
    same.then(|| wire::error_from_pb(e.clone()))
}

/// The cluster's nodes as this node knows them (R-REPL-4b): those of the
/// table of nodes, its peers, and the meta group's members, with what
/// this node's replica of the meta group says of each.
fn node_list(ctx: &Ctx) -> pb::NodesResponse {
    let meta = layout::META_GROUP as usize;
    let table = ctx.dbs[meta].nodes();
    let placement = ctx.dbs[meta].placement();
    let s = &ctx.status[meta];
    // Invariant: no code panics while holding these locks.
    let members = s.members.lock().expect("members lock poisoned").clone();
    let members = [members.0, members.1].concat();
    let live = s.live.lock().expect("live lock poisoned").clone();
    let mut slots: BTreeSet<u64> = table.keys().copied().collect();
    slots.extend(ctx.cfg.peers.keys());
    slots.extend(ctx.book.snapshot().into_keys());
    slots.extend(members.iter().map(|&v| slot_of(v)));
    slots.insert(ctx.cfg.id);
    let nodes = slots
        .into_iter()
        .map(|slot| {
            let info = table.get(&slot);
            pb::Node {
                slot,
                addr: ctx.peer_addr(slot).unwrap_or_default(),
                zone: info.map(|n| n.zone.clone()).unwrap_or_default(),
                region: info.map(|n| n.region.clone()).unwrap_or_default(),
                removed: info.is_some_and(|n| n.removed),
                member: members.iter().any(|&v| slot_of(v) == slot),
                // This node is live: it is answering.
                live: slot == ctx.cfg.id || live.iter().any(|&v| slot_of(v) == slot),
                replicas: placement.replicas_on(slot) as u32,
            }
        })
        .collect();
    pb::NodesResponse {
        nodes,
        risks: risks(ctx),
        replication_factor: placement.factor,
        groups: placement.in_use,
        homes: (placement.homes.iter())
            .map(|(group, regions)| pb::Home {
                group: *group,
                regions: regions.clone(),
            })
            .collect(),
    }
}

/// The regions whose loss would stop groups in use, as the meta group's leader
/// sees it.
fn risks(ctx: &Ctx) -> Vec<pb::RegionRisk> {
    let meta = &ctx.dbs[layout::META_GROUP as usize];
    let (known, table) = (meta.nodes(), meta.placement());
    let s = &ctx.status[layout::META_GROUP as usize];
    // Invariant: no code panics while holding these locks.
    let voters = s.members.lock().expect("members lock poisoned").0.clone();
    let live = s.live.lock().expect("live lock poisoned").clone();
    let live: BTreeSet<u64> = live.into_iter().map(slot_of).collect();
    let used = table.groups.range(..=table.in_use);
    let used = used.map(|(g, p)| (*g, p.holding().iter().map(|r| r.id).collect()));
    let mut all: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
    for (group, on) in std::iter::once((layout::META_GROUP, voters)).chain(used) {
        let sites = Sites::of(&known, on.iter().copied());
        let up: Vec<u64> = on.iter().map(|id| slot_of(*id)).collect();
        let up: Vec<u64> = up.into_iter().filter(|s| live.contains(s)).collect();
        for region in sites.fatal(on.len(), &up) {
            all.entry(region).or_default().push(group);
        }
    }
    let risk = |(region, groups): (&str, _)| pb::RegionRisk {
        region: region.into(),
        groups,
    };
    all.into_iter().map(risk).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::WriteOutcome;

    /// However many records threads have read at once, an answer holds as many as
    /// if they had been read one after another, and at least one.
    // spec: R-API-8
    #[test]
    fn an_answer_ends_with_the_record_that_fills_it() {
        let record = |size: usize| Record {
            pk: Tuple::default(),
            value: vec![0; size],
            version: 1,
            keys: vec![],
            expires_at_ms: None,
        };
        // 0 stands for one that is not there.
        let answer = |sizes: &[usize]| -> Vec<usize> {
            let all = sizes.iter().map(|&s| (s > 0).then(|| record(s)));
            // Whoever began last may end first.
            let read = all.enumerate().rev().collect();
            let got = fitting(read, 1000).into_iter();
            got.map(|r| r.map_or(0, |r| r.value.len())).collect()
        };
        assert_eq!(answer(&[5000, 5001, 5002]), [5000]);
        assert_eq!(answer(&[600, 0, 601, 602]), [600, 0, 601]);
        assert_eq!(answer(&[1, 0, 2]), [1, 0, 2]);
    }

    /// A faulty client gives a write the number of a transaction. The reply that
    /// is remembered answers it only if it is that of one write.
    // spec: R-API-6
    #[test]
    fn a_write_takes_no_reply_that_does_not_fit() {
        let one = || WriteOutcome::Deleted { existed: true };
        let write = |outs| respond(TxnOutcome::Committed(outs), 1, false);
        assert!(write(vec![one()]).is_ok());
        for outs in [vec![], vec![one(), one()]] {
            assert!(matches!(write(outs), Err(Error::InvalidArgument(_))));
        }
    }
}
