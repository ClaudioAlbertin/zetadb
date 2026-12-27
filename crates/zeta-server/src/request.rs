//! Client requests, from a decoded frame to its response.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use prost::Message;
use zeta_core::{
    At, BatchOp, Db, Error, Holder, Moment, Origin, Record, ScanRequest, coord, layout,
};
use zeta_proto::ipb::node_frame::Body;
use zeta_proto::{self as wire, pb};
use zeta_replica::Reply;
use zeta_replica::membership::slot_of;
use zeta_replica::order::Names;

use crate::cross::{
    MAX_LOCK_PAUSE, coordinate, new_txn_id, now_ms, run_step, wait_gone, wait_turn,
};
use crate::ctx::Ctx;
use crate::lines::Ahead;
use crate::net::{decode_node_frame, error_response};
use crate::order;
use crate::queue::{Input, ReplyTx, WRITE_COST, ask, enqueue, outcome};
use crate::read::{
    Began, Expiring, FeedPermit, Fresh, Many, Mode, current_read, fresh, read_mode, read_permit,
    redirect, strong_read,
};
use crate::trace::{self, Stage};
use crate::{metrics, unavailable};

/// Execute one request; `op` is set to its operation's index in
/// [`metrics::OPS`] once it is decoded.
///
/// `raw` is the frame `req` came in: a request run again is decoded from
/// it once more, rather than cloned up front for a retry that is rare.
pub(crate) async fn execute(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    raw: Bytes,
    op_kind: &mut usize,
) -> Result<pb::Response, Error> {
    let no_forward = req.no_forward;
    let decode = move || match decode_node_frame(raw.clone()) {
        Some(Body::Request(r)) => Ok(r),
        _ => Err(Error::InvalidArgument("undecodable request".into())),
    };
    *op_kind = metrics::op_index(req.op.as_ref());
    if req.timeout_ms == 0 {
        return Err(Error::InvalidArgument("a request needs a timeout".into()));
    }
    let deadline = Instant::now() + Duration::from_millis(req.timeout_ms as u64);
    run_waiting(ctx, req, no_forward, deadline, decode).await
}

/// Run a request; one that meets a cross-range transaction's lock did
/// nothing: wait for the lock and run it again, from `again` (R-TXN-6).
/// A read at a timestamp this replica has not resolved yet waits for it
/// the same way (R-CONS-5), and so does a request for a keyspace its
/// range has not installed yet (R-PART-6).
async fn run_waiting(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    no_forward: bool,
    deadline: Instant,
    again: impl Fn() -> Result<pb::Request, Error>,
) -> Result<pb::Response, Error> {
    let range_of = |req: &pb::Request| {
        let op = req.op.as_ref();
        op.and_then(|op| wire::request_range(op, ctx.cfg.all_ranges(), |k| ctx.locate(k)).ok())
            .unwrap_or(0)
    };
    // About a keyspace this node does not know: to where it is (R-WIRE-2).
    if let Some(k) = req.op.as_ref().and_then(wire::request_keyspace)
        && ctx.locate(k).is_none()
    {
        match find(ctx, k, deadline).await? {
            Place::Nowhere => return Err(Error::KeyspaceNotFound(k.to_string())),
            Place::At(leader) if no_forward => {
                return Err(Error::NotLeader {
                    leader: Some(leader),
                });
            }
            Place::At(leader) => return ctx.forwarder.forward(&leader, req, deadline).await,
            Place::Here => wait_located(ctx, k, deadline).await?,
        }
    }
    let range = range_of(&req);
    // The node that runs a transaction, leader or not, sends each part to
    // its keyspace's range, so it has to know them all. One that is nowhere
    // fails its part.
    if let Some(pb::request::Op::Txn(t)) = &req.op
        && (no_forward || ctx.leader_addr(range).is_none())
    {
        for k in wire::txn_keyspaces(t) {
            if ctx.locate(k).is_none() && !matches!(find(ctx, k, deadline).await?, Place::Nowhere) {
                wait_located(ctx, k, deadline).await?;
            }
        }
    }
    let writes = {
        use pb::request::Op::*;
        !matches!(
            req.op,
            Some(Get(_) | GetBy(_) | GetMany(_) | Scan(_) | Changes(_) | DeleteRange(_))
        )
    };
    let mut req = Some(req);
    let mut waiting = None;
    let mut me = None;
    let mut ahead = None;
    let mut began = None;
    let mut unresolved = Duration::from_millis(1);
    loop {
        let req = match req.take() {
            Some(r) => r,
            None => again()?,
        };
        match run(ctx, req, no_forward, deadline, ahead.take(), &mut began).await {
            // A read need not queue: it waits for those that hold locks now,
            // and not for whoever comes after them.
            Err(Error::Locked(lock)) if !writes => {
                if began.is_none() {
                    began = Some(Began {
                        moment: ctx.dbs[range as usize].moment()?,
                        current: false,
                    });
                }
                wait_gone(ctx, range, lock, &mut waiting, deadline).await?;
            }
            Err(Error::Locked(lock)) => {
                let me = *me.get_or_insert_with(|| Holder {
                    age: now_ms(),
                    id: new_txn_id(ctx),
                    anchor: range,
                });
                let turn = wait_turn(ctx, range, lock, me, &mut waiting, deadline);
                ahead = Some(turn.await?);
            }
            Err(Error::NotResolved { .. }) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(Error::DeadlineExceeded);
                }
                let pause = tokio::time::sleep(unresolved.min(deadline - now));
                trace::wait(Stage::Resolve, pause).await;
                unresolved = (unresolved * 2).min(MAX_LOCK_PAUSE);
            }
            Err(Error::KeyspaceNotFound(k)) if ctx.locate(&k).is_some() => {
                // Created, but its range has not installed it yet: that
                // range's leader is about to (R-PART-6). Or that leader's
                // copy of the directory is behind this one.
                let now = Instant::now();
                if now >= deadline {
                    return Err(unavailable(format!(
                        "keyspace {k} is not yet installed in its range"
                    )));
                }
                let pause = tokio::time::sleep(INSTALL_PAUSE.min(deadline - now));
                trace::wait(Stage::Install, pause).await;
            }
            // A replica only knows that it does not lead.
            Err(Error::NotLeader { leader: None }) => {
                // The directory may have learned of the keyspace meanwhile.
                let range = again().as_ref().map_or(range, range_of);
                return Err(Error::NotLeader {
                    leader: ctx.leader_addr(range),
                });
            }
            r => return r,
        }
    }
}

/// How long a range's leader waits for an install it proposed before it
/// proposes another.
pub(crate) const INSTALL_RETRY: Duration = Duration::from_millis(500);

/// Keyspaces one topology request may ask the ranges of.
const MAX_PLACEMENTS: usize = 64;

/// The pause between two looks at whether a range has installed a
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

/// Wait until the range holding keyspace `name` has installed the
/// definition of it that the directory holds now (R-PART-6). A schema change's reply waits
/// for this, so that a request after it finds the change in place.
async fn wait_installed(ctx: &Ctx, name: &str, deadline: Instant) -> Result<(), Error> {
    let dir = ctx.dbs[layout::META_RANGE as usize].directory();
    loop {
        if ctx.installed(&dir, name) {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(unavailable(format!(
                "keyspace {name} is defined, but not yet installed in its range"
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
    /// In a range the node at this address leads.
    At(String),
    /// In a range this node leads: its directory is about to have it.
    Here,
    Nowhere,
}

/// Find a keyspace this node's directory lacks. Only the meta range's
/// leader can tell (R-PART-6): ask it, or, on that node, make sure the
/// directory has every change committed. Whatever fails here, the request
/// this is for has not run.
async fn find(ctx: &Ctx, keyspace: &str, deadline: Instant) -> Result<Place, Error> {
    let meta = layout::META_RANGE;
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
        // Its word counts only while it leads the meta range.
        Some(pb::response::Result::Topology(t)) if t.leads.first() == Some(&true) => t,
        _ => return Err(unknown()),
    };
    let Some(range) = t.placements.first().and_then(|p| p.range) else {
        return Ok(Place::Nowhere);
    };
    match t.leaders.get(range as usize) {
        Some(a) if Some(a) == ctx.peer_addr(ctx.cfg.id).as_ref() => Ok(Place::Here),
        Some(a) if !a.is_empty() => Ok(Place::At(a.clone())),
        _ => Err(unknown()),
    }
}

/// Run one request on this node, or forward it to the leader of its range.
/// If a write had to wait for a lock, those behind it in line are `ahead`'s
/// to call: they go on once it is queued. A read that had to wait reads as
/// of when it `began` to.
pub(crate) async fn run(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    no_forward: bool,
    deadline: Instant,
    ahead: Option<Ahead<'_>>,
    began: &mut Option<Began>,
) -> Result<pb::Response, Error> {
    use pb::request::Op;
    let mode = read_mode(&req)?;
    // A range another node leads: forward the request there, unless it
    // asks for a redirect (R-WIRE-2). With no leader known, it runs here
    // and is answered `NotLeader`. A read that need not be strong runs
    // here first (R-CONS-3).
    let feed = matches!(req.op, Some(Op::Changes(_)));
    if !no_forward
        && mode.is_none()
        && !feed
        && let Some(op) = req.op.as_ref().filter(|op| !matches!(op, Op::Topology(_)))
    {
        let range = wire::request_range(op, ctx.cfg.all_ranges(), |k| ctx.locate(k))?;
        if let Some(addr) = ctx.leader_addr(range) {
            drop(ahead);
            return ctx.forwarder.forward(&addr, req, deadline).await;
        }
    }
    // Only the meta range's leader knows which nodes are live.
    let lists =
        matches!(&req.op, Some(Op::Nodes(n)) if n.action() == pb::nodes_request::Action::List);
    let original = (mode.is_some() || feed || lists).then(|| req.clone());
    let origin = wire::origin_from_pb(req.origin)?;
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
    let range = wire::request_range(&op, ctx.cfg.all_ranges(), |k| ctx.locate(k))?;
    let call = Call {
        ctx,
        db: &ctx.dbs[range as usize],
        range,
        mode,
        original,
        no_forward,
        deadline,
        ahead,
        began,
    };
    match op {
        Op::Topology(t) => topology(ctx, t, deadline).await,
        Op::Get(g) => call.get(g).await,
        Op::GetBy(g) => call.get_by(g).await,
        Op::GetMany(g) => call.get_many(g).await,
        Op::Scan(s) => call.scan(s).await,
        Op::Changes(c) => call.changes(c).await,
        Op::Txn(t) => call.txn(t, origin).await,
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
        Op::DeleteRange(d) => call.delete_range(d).await,
        Op::Cross(c) => {
            let only_wait = c.only_wait;
            let (_, op) = wire::cross_from_pb(c)?;
            let r = run_step(ctx, range, op, only_wait, deadline).await?;
            Ok(call.done(r))
        }
        Op::CreateKeyspace(c) => call.create_keyspace(c).await,
        Op::CreateIndex(c) => call.create_index(c).await,
        Op::RegisterSession(r) => {
            let session = wire::session_from_pb(&r.session)?;
            call.ask(|tx| Input::RegisterSession(range, session, tx))
                .await
        }
        Op::Nodes(n) => call.nodes(n).await,
        write => {
            let bytes = write.encoded_len() + WRITE_COST;
            let op = wire::write_op_from_pb(write)?;
            call.check_sizes(op.longest_key(), op.longest_value(), call.leads())?;
            call.write(BatchOp::Write(op), origin, bytes).await
        }
    }
}

/// A request running on this node, and what running it needs whatever its
/// operation.
struct Call<'a> {
    ctx: &'a Arc<Ctx>,
    /// This node's replica of the request's range.
    db: &'a Arc<Db>,
    range: u32,
    /// How stale a read may be; `None` for a strong one.
    mode: Option<Mode>,
    /// The request as it came, if another node may have to run it: a read
    /// this replica is not fresh enough for, or a listing of nodes, which
    /// goes to the meta range's leader.
    original: Option<pb::Request>,
    no_forward: bool,
    deadline: Instant,
    /// Has who waits behind this request in line go on, when dropped.
    ahead: Option<Ahead<'a>>,
    /// When a strong read met a lock, if it did.
    began: &'a mut Option<Began>,
}

impl Call<'_> {
    fn leads(&self) -> bool {
        self.ctx.leads(self.range)
    }

    /// The operator's limits on keys to store and on values (R-DATA-8),
    /// given the longest of each. Checked here rather than as the log is
    /// applied: nodes may differ in them while they are being changed.
    /// So only the node that `runs` the request refuses it; another one
    /// names the leader, whose limit may be higher.
    fn check_sizes(&self, key: usize, value: usize, runs: bool) -> Result<(), Error> {
        let over = if key > self.ctx.cfg.max_key_bytes {
            "key size"
        } else if value > self.ctx.cfg.max_value_bytes {
            "value size"
        } else {
            return Ok(());
        };
        if runs {
            return Err(Error::LimitExceeded(over));
        }
        Err(Error::NotLeader {
            leader: self.ctx.leader_addr(self.range),
        })
    }

    /// Send the request on to its range's leader.
    async fn redirect(self) -> Result<pb::Response, Error> {
        redirect(
            self.ctx,
            self.range,
            self.original,
            self.no_forward,
            self.deadline,
        )
        .await
    }

    /// Read in the request's mode: with `at` from a snapshot this replica
    /// has, or that a read which met a lock goes on with, or `strong` from its latest state once that is allowed; or
    /// send the request to the leader. `cursor` is the timestamp a scan
    /// goes on at.
    async fn read<T: Expiring>(
        self,
        cursor: Option<u64>,
        names: Option<Names>,
        at: impl Fn(At<'_>) -> Result<T, Error>,
        strong: impl Fn() -> Result<T, Error>,
        respond: impl FnOnce(T) -> pb::Response,
    ) -> Result<pb::Response, Error> {
        let ordered = order::is(self.ctx, self.range);
        let exact = cursor.or(match self.mode {
            Some(Mode::AsOf(t)) => Some(t),
            _ => None,
        });
        let served = match fresh(self.ctx, self.db, self.range, self.mode, cursor) {
            // The leader of an ordered group knows when nothing can change
            // there any more before its log says so.
            Err(Error::NotResolved { .. }) if ordered && self.leads() => Fresh::Strong,
            r => r?,
        };
        let read = match served {
            Fresh::At(snapshot) => trace::time(Stage::Read, || at(snapshot))?,
            Fresh::Strong if ordered => {
                let (ctx, range) = (self.ctx, self.range);
                let ts = order::read_ts(ctx, range, names, exact, self.deadline).await?;
                trace::time(Stage::Read, || at(self.db.as_of(ts)?))?
            }
            // A scan's later pages read at their cursor's timestamp.
            Fresh::Strong if cursor.is_some() => {
                strong_read(self.ctx, self.range, self.deadline, strong).await?
            }
            Fresh::Strong => {
                let (ctx, db) = (self.ctx, self.db);
                let read = |began: Option<&Moment>| match began {
                    Some(m) => at(db.since(m)?),
                    None => strong(),
                };
                current_read(ctx, db, self.range, self.deadline, self.began, read).await?
            }
            Fresh::Elsewhere => return self.redirect().await,
        };
        Ok(respond(read))
    }

    async fn get(self, g: pb::GetRequest) -> Result<pb::Response, Error> {
        let pk = wire::tuple_from_pb(g.pk)?;
        let db = self.db;
        self.read(
            None,
            Some(order::name(&g.keyspace, None, &pk)),
            |at| Ok((at.get(&g.keyspace, &pk)?, at.ts())),
            || db.get_ts(&g.keyspace, &pk),
            record_response,
        )
        .await
    }

    async fn get_by(self, g: pb::GetByRequest) -> Result<pb::Response, Error> {
        let key = wire::tuple_from_pb(g.key)?;
        let db = self.db;
        self.read(
            None,
            Some(order::name(&g.keyspace, Some(&g.index), &key)),
            |at| Ok((at.get_by(&g.keyspace, &g.index, &key)?, at.ts())),
            || db.get_by_ts(&g.keyspace, &g.index, &key),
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
        // Well within a frame, keys included: the client asks for the
        // rest at the same timestamp (R-API-8).
        let budget = zeta_core::limits::MAX_SCAN_BYTES;
        let db = self.db;
        let names = pks.iter().flat_map(|pk| order::name(&g.keyspace, None, pk));
        let names = names.collect();
        let many = |(records, ts): (Vec<_>, u64)| Many {
            more: records.len() < pks.len(),
            records,
            ts,
        };
        self.read(
            None,
            Some(names),
            |at| Ok(many((at.get_many(&g.keyspace, &pks, budget)?, at.ts()))),
            || db.get_many_ts(&g.keyspace, &pks, budget).map(many),
            |Many { records, ts, .. }| {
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
        };
        let cursor = req.cursor.as_deref().map(Db::scan_cursor_ts).transpose()?;
        let (db, hlc) = (self.db, &self.ctx.hlc);
        // Each page holds the scan's snapshot on this node for a while
        // longer (E-0152); the client sends the pages after the first
        // to one node.
        if let Some(ts) = cursor {
            db.hold_snapshot(ts, hlc.now());
        }
        self.read(
            cursor,
            None,
            |at| at.scan(&req),
            || db.scan(&req),
            |page| {
                if page.cursor.is_some() && cursor.is_none() {
                    db.hold_snapshot(page.ts, hlc.now());
                }
                let items = page
                    .items
                    .into_iter()
                    .map(|i| pb::ScanItem {
                        key: Some(wire::tuple_into_pb(i.key)),
                        record: Some(wire::record_to_pb(i.record)),
                    })
                    .collect();
                let scan = pb::ScanResponse {
                    items,
                    cursor: page.cursor.map(Bytes::from).unwrap_or_default(),
                };
                response(page.ts, pb::response::Result::Scan(scan))
            },
        )
        .await
    }

    async fn changes(self, c: pb::ChangesRequest) -> Result<pb::Response, Error> {
        let req = wire::changes_request_from_pb(c)?;
        // On a budget, so that feeds never crowd out foreground requests
        // (R-CDC-6). The permit covers the read only, not a forward.
        let read = {
            let _permit = FeedPermit::take(self.ctx)?;
            trace::time(Stage::Read, || self.db.changes(&req))
        };
        match read {
            // A page reports its watermark, not a timestamp.
            Ok(p) => Ok(response(
                0,
                pb::response::Result::Changes(wire::changes_page_to_pb(p)),
            )),
            // Behind the cursor or the round's end: the leader waits for
            // it; any other replica sends it there.
            Err(Error::NotResolved { .. } | Error::Locked(_)) if !self.leads() => {
                self.redirect().await
            }
            Err(e) => Err(e),
        }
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
        };
        // As a strong read: a new leader that has not yet applied
        // every acknowledged write must not miss its records.
        let db = self.db;
        let began = self.began.as_ref();
        let scan = || match began {
            Some(b) => db.since(&b.moment)?.scan(&req),
            None => db.scan(&req),
        };
        let page = if order::is(self.ctx, self.range) {
            let ts = order::read_ts(self.ctx, self.range, None, None, self.deadline).await?;
            db.as_of(ts)?.scan(&req)?
        } else {
            strong_read(self.ctx, self.range, self.deadline, scan).await?
        };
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

    async fn txn(self, t: pb::TxnRequest, origin: Option<Origin>) -> Result<pb::Response, Error> {
        let ctx = self.ctx;
        let bytes = t.encoded_len() + WRITE_COST;
        let txn = wire::txn_from_pb(t)?;
        zeta_core::model::check_txn(&txn)?;
        let compared = txn.conditions.iter().map(|c| c.cond.value_len());
        let written = txn.ops.iter().map(|op| op.longest_value());
        let value = compared.chain(written).max().unwrap_or(0);
        let key = txn.ops.iter().map(|op| op.longest_key()).max().unwrap_or(0);
        let ordered = order::on();
        // What names a keyspace that is nowhere goes with another part, whose
        // range does not have it either: it says so in its turn.
        let keyspaces = txn.conditions.iter().map(|c| c.keyspace.as_str());
        let mut keyspaces = keyspaces.chain(txn.ops.iter().map(coord::op_keyspace));
        let lost = match ordered {
            true => keyspaces.find_map(|k| ctx.locate(k)),
            false => None,
        };
        let lost = lost.unwrap_or(layout::META_RANGE);
        let parts = coord::split(&txn, |k| ctx.locate(k).unwrap_or(lost));
        // One across ranges runs on any node, but a client that follows
        // leaders is better served by the anchor's.
        let runs = self.leads() || (parts.len() > 1 && !self.no_forward);
        self.check_sizes(key, value, runs)?;
        if ordered && (parts.len() > 1 || parts[0].range != self.range) {
            let (outcome, ts) = order::run(ctx, &parts, None, bytes, self.deadline).await?;
            // Created, but its range had not installed it, or it was nowhere
            // when the parts were made: again (R-PART-6).
            if let zeta_core::TxnOutcome::Aborted(failed) = &outcome {
                for (_, e) in failed {
                    if let Error::KeyspaceNotFound(k) = e
                        && ctx.locate(k).is_some()
                    {
                        return Err(e.clone());
                    }
                }
            }
            let outcome = wire::txn_outcome_to_pb(outcome);
            return Ok(response(ts, pb::response::Result::Txn(outcome)));
        }
        if parts.len() <= 1 {
            return self.write(BatchOp::Txn(txn), origin, bytes).await;
        }
        // Across ranges: this node coordinates (R-TXN-6). The origin is
        // not used: such a transaction is not yet deduplicated by its
        // session (T-059).
        let (outcome, ts) = coordinate(ctx, parts, self.deadline).await?;
        let outcome = wire::txn_outcome_to_pb(outcome);
        Ok(response(ts, pb::response::Result::Txn(outcome)))
    }

    async fn create_keyspace(self, c: pb::CreateKeyspaceRequest) -> Result<pb::Response, Error> {
        let name = c.name.clone();
        let indexes = c.indexes.into_iter().map(wire::index_def_from_pb).collect();
        // The node's default, resolved here so that the log entry says for
        // every replica (R-CDC-5).
        let changes = c.changes.unwrap_or(self.ctx.cfg.changes);
        let range = self.range;
        let input = |tx| Input::CreateKeyspace(range, c.name, indexes, changes, tx);
        let r = ask(self.ctx, self.deadline, input).await?;
        wait_installed(self.ctx, &name, self.deadline).await?;
        Ok(self.done(r))
    }

    async fn create_index(self, c: pb::CreateIndexRequest) -> Result<pb::Response, Error> {
        let name = c.keyspace.clone();
        let index = c
            .index
            .map(wire::index_def_from_pb)
            .ok_or_else(|| Error::InvalidArgument("missing index".into()))?;
        let range = self.range;
        let input = |tx| Input::CreateIndex(range, c.keyspace, index, tx);
        let r = ask(self.ctx, self.deadline, input).await?;
        wait_installed(self.ctx, &name, self.deadline).await?;
        Ok(self.done(r))
    }

    /// List the nodes, or change one and answer with the list.
    async fn nodes(self, n: pb::NodesRequest) -> Result<pb::Response, Error> {
        if n.action() != pb::nodes_request::Action::List {
            let range = self.range;
            let input = |tx| Input::Nodes(range, n, tx);
            ask(self.ctx, self.deadline, input).await?;
        } else if !self.leads() {
            return self.redirect().await;
        }
        Ok(response(
            0,
            pb::response::Result::Nodes(node_list(self.ctx)),
        ))
    }

    /// Have the replica thread do something, and answer with its result.
    async fn ask(self, input: impl FnOnce(ReplyTx) -> Input) -> Result<pb::Response, Error> {
        let r = ask(self.ctx, self.deadline, input).await?;
        Ok(self.done(r))
    }

    /// Run a write of `bytes`, and answer with its result.
    async fn write(
        mut self,
        op: BatchOp,
        origin: Option<Origin>,
        bytes: usize,
    ) -> Result<pb::Response, Error> {
        let (ctx, deadline) = (self.ctx, self.deadline);
        use zeta_core::{Txn, TxnOutcome};
        let again = order::on().then(|| op.clone());
        let mut ordered = order::always(self.range) || order::is(ctx, self.range);
        if !ordered {
            let queued = enqueue(ctx, self.range, op, origin, bytes, deadline).await?;
            // They land behind it in the log, and it leaves no lock.
            self.ahead.take();
            match outcome(ctx, queued, deadline).await {
                // It began to be ordered meanwhile.
                Err(Error::InvalidArgument(e)) if order::on() && e.contains("ordered") => {
                    ordered = true
                }
                r => return Ok(self.done(r?)),
            }
        }
        assert!(ordered);
        let (txn, one) = match again {
            Some(BatchOp::Write(op)) => (
                Txn {
                    ops: vec![op],
                    ..Default::default()
                },
                true,
            ),
            Some(BatchOp::Txn(t)) => (t, false),
            _ => return Err(Error::InvalidArgument("not in an ordered group".into())),
        };
        if !ctx.leads(self.range) {
            // Before any of it is sent, so that whoever asked can go elsewhere.
            return Err(Error::NotLeader {
                leader: ctx.leader_addr(self.range),
            });
        }
        let parts = coord::split(&txn, |_| self.range);
        let (o, ts) = order::run(ctx, &parts, origin, bytes, deadline).await?;
        let result = match (o, one) {
            (TxnOutcome::Committed(mut o), true) => {
                pb::response::Result::Write(wire::write_outcome_to_pb(o.remove(0)))
            }
            (TxnOutcome::Aborted(mut f), true) => return Err(f.remove(0).1),
            (o, false) => pb::response::Result::Txn(wire::txn_outcome_to_pb(o)),
        };
        Ok(response(ts, result))
    }

    fn done(&self, r: Reply) -> pb::Response {
        use pb::response::Result as R;
        // The write's commit timestamp, or a later one: enough for a
        // session to read its writes (R-CONS-6). The write is in: a
        // failure to read the timestamp only leaves the session's as it
        // was.
        let ts = self.db.applied_ts().unwrap_or(0);
        let result = match r {
            Reply::Write(w) => R::Write(wire::write_outcome_to_pb(w)),
            Reply::Ok => R::Ok(pb::Empty {}),
            Reply::Txn(o) => R::Txn(wire::txn_outcome_to_pb(o)),
            Reply::Cross(o) => R::Cross(wire::cross_outcome_to_pb(o)),
        };
        response(ts, result)
    }
}

fn record_response((record, ts): (Option<Record>, u64)) -> pb::Response {
    let record = record.map(wire::record_to_pb);
    response(ts, pb::response::Result::Get(pb::GetResponse { record }))
}

/// Which node leads each range, and where the keyspaces asked about live.
async fn topology(
    ctx: &Ctx,
    t: pb::TopologyRequest,
    deadline: Instant,
) -> Result<pb::Response, Error> {
    if t.keyspaces.len() > MAX_PLACEMENTS {
        return Err(Error::LimitExceeded("keyspaces in a topology request"));
    }
    let ranges = 0..ctx.cfg.all_ranges();
    let leaders = ranges
        .clone()
        // Unknown, or a single node (which has no peer addresses): empty.
        .map(|r| ctx.peer_addr(ctx.leader(r)).unwrap_or_default())
        .collect();
    let mut leads: Vec<bool> = ranges.map(|r| ctx.leads(r)).collect();
    // The meta range's leader says that a keyspace does not exist only once
    // its directory has every change committed (R-PART-6). If it cannot make
    // sure, it may no longer be that leader.
    let meta = layout::META_RANGE as usize;
    if leads[meta] && t.keyspaces.iter().any(|k| ctx.locate(k).is_none()) {
        leads[meta] = read_permit(ctx, layout::META_RANGE, deadline).await.is_ok();
    }
    let placements = t
        .keyspaces
        .into_iter()
        .map(|k| pb::Placement {
            range: ctx.locate(&k),
            keyspace: k,
        })
        .collect();
    let holders = (0..ctx.cfg.all_ranges())
        .map(|r| pb::Holders {
            slots: ctx.announced.holders(r),
        })
        .collect();
    let topology = pb::TopologyResponse {
        ranges: ctx.cfg.all_ranges(),
        leaders,
        placements,
        max_request_bytes: ctx.cfg.max_request_bytes() as u64,
        leads,
        holders,
    };
    Ok(response(0, pb::response::Result::Topology(topology)))
}

/// Run single writes of one range at once, each as a request of its own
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
    // More could not all be in one session.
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
        // As a request of its own: it waits for locks and installs too.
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
/// all were and name the same leader.
fn all_redirected(results: &[pb::Response]) -> Option<Error> {
    let error = |r: &pb::Response| match &r.result {
        Some(pb::response::Result::Error(e)) => Some(wire::error_from_pb(e.clone())),
        _ => None,
    };
    let first = error(results.first()?)?;
    let same = matches!(first, Error::NotLeader { .. })
        && results.iter().all(|r| error(r).as_ref() == Some(&first));
    same.then_some(first)
}

/// The cluster's nodes as this node knows them (R-REPL-4b): those of the
/// table of nodes, its peers, and the meta range's members, with what
/// this node's replica of the meta range says of each.
fn node_list(ctx: &Ctx) -> pb::NodesResponse {
    let meta = layout::META_RANGE as usize;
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
        replication_factor: placement.factor,
    }
}
