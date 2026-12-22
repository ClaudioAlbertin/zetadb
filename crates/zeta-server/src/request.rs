//! Client requests, from a decoded frame to its response.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use prost::Message;
use tokio::sync::oneshot;
use zeta_core::{BatchOp, Db, Error, ScanRequest, coord, layout};
use zeta_proto::ipb::node_frame::Body;
use zeta_proto::{self as wire, pb};
use zeta_replica::Reply;
use zeta_replica::membership::slot_of;

use crate::cross::{MAX_LOCK_PAUSE, coordinate, wait_for_lock};
use crate::ctx::Ctx;
use crate::net::{decode_node_frame, error_response};
use crate::queue::{Input, submit, submit_write};
use crate::read::{FeedPermit, Fresh, fresh, read_mode, read_permit, redirect, strong_read};
use crate::{metrics, unavailable, unknown_outcome};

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
    let timeout = if req.timeout_ms == 0 {
        ctx.cfg.default_timeout
    } else {
        Duration::from_millis(req.timeout_ms as u64)
    };
    let deadline = Instant::now() + timeout;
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
    let range = req
        .op
        .as_ref()
        .and_then(|op| wire::request_range(op, ctx.cfg.ranges, |k| ctx.locate(k)).ok())
        .unwrap_or(0);
    let mut req = Some(req);
    let mut waiting = None;
    let mut unresolved = Duration::from_millis(1);
    let mut confirmed = false;
    loop {
        let req = match req.take() {
            Some(r) => r,
            None => again()?,
        };
        match run(ctx, req, no_forward, deadline).await {
            Err(Error::Locked { anchor, id, age }) => {
                wait_for_lock(ctx, &mut waiting, (anchor, id), Some(age), range, deadline).await?;
            }
            Err(Error::NotResolved { .. }) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(Error::DeadlineExceeded);
                }
                tokio::time::sleep(unresolved.min(deadline - now)).await;
                unresolved = (unresolved * 2).min(MAX_LOCK_PAUSE);
            }
            Err(Error::KeyspaceNotFound(k)) if !confirmed && !ctx.installing(&k) => {
                // Not in this node's directory. As the meta range's
                // leader, make sure the directory here has every change
                // committed before answering so (R-PART-6); elsewhere, the
                // request reached this node without asking to be
                // forwarded, and the answer stands.
                // A node that cannot check says why, not that the keyspace
                // does not exist.
                confirmed = true;
                let meta = layout::META_RANGE;
                let leads = ctx.leaders[meta as usize].load(Ordering::Relaxed) == ctx.id;
                if leads {
                    read_permit(ctx, meta, deadline).await?;
                }
                if !leads || ctx.locate(&k).is_none() {
                    return Err(Error::KeyspaceNotFound(k));
                }
            }
            Err(Error::KeyspaceNotFound(k)) if ctx.installing(&k) => {
                // Created, but its range has not installed it yet: that
                // range's leader is about to (R-PART-6).
                let now = Instant::now();
                if now >= deadline {
                    return Err(unavailable(format!(
                        "keyspace {k} is not yet installed in its range"
                    )));
                }
                tokio::time::sleep(INSTALL_PAUSE.min(deadline - now)).await;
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

/// Wait until the range holding keyspace `name` has installed the
/// directory's definition of it (R-PART-6). A schema change's reply waits
/// for this, so that a request after it finds the change in place.
async fn wait_installed(ctx: &Ctx, name: &str, deadline: Instant) -> Result<(), Error> {
    loop {
        if !ctx.installing(name) {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(unavailable(format!(
                "keyspace {name} is defined, but not yet installed in its range"
            )));
        }
        tokio::time::sleep(INSTALL_PAUSE.min(deadline - now)).await;
    }
}

pub(crate) async fn run(
    ctx: &Arc<Ctx>,
    req: pb::Request,
    no_forward: bool,
    deadline: Instant,
) -> Result<pb::Response, Error> {
    use pb::request::Op;
    use pb::response::Result as R;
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
        let range = wire::request_range(op, ctx.cfg.ranges, |k| ctx.locate(k))?;
        let leader = ctx.leaders[range as usize].load(Ordering::Relaxed);
        if leader != ctx.id {
            if let Some(addr) = ctx.cfg.peers.get(&slot_of(leader)) {
                return ctx.forwarder.forward(addr, req, deadline).await;
            }
            if let Some(addr) = ctx.book.addr(slot_of(leader)) {
                return ctx.forwarder.forward(&addr, req, deadline).await;
            }
        }
    }
    // Only the meta range's leader knows which nodes are live.
    let lists =
        matches!(&req.op, Some(Op::Nodes(n)) if n.action() == pb::nodes_request::Action::List);
    // Kept to forward a read this replica is not fresh enough for, or a
    // listing of nodes to the meta range's leader.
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
                | Op::Add(_)
                | Op::Txn(_)
        )
    {
        return Err(Error::InvalidArgument(
            "only writes and transactions carry an origin".into(),
        ));
    }
    let range = wire::request_range(&op, ctx.cfg.ranges, |k| ctx.locate(k))?;
    // A schema change's keyspace: the reply waits until its range has
    // installed the change (R-PART-6).
    // A change to the table of nodes answers with the table.
    let lists = matches!(&op, Op::Nodes(_));
    let installs = match &op {
        Op::CreateKeyspace(c) => Some(c.name.clone()),
        Op::CreateIndex(c) => Some(c.keyspace.clone()),
        _ => None,
    };
    let db = &ctx.dbs[range as usize];
    let (tx, rx) = oneshot::channel();
    match op {
        Op::Topology(_) => {
            let leaders: Vec<String> = ctx
                .leaders
                .iter()
                // Unknown, or a single node (which has no peer addresses):
                // empty.
                .map(|l| {
                    let id = l.load(Ordering::Relaxed);
                    ctx.peer_addr(slot_of(id)).unwrap_or_default()
                })
                .collect();
            let Op::Topology(t) = op else {
                unreachable!("matched above")
            };
            if t.keyspaces.len() > MAX_PLACEMENTS {
                return Err(Error::LimitExceeded("keyspaces in a topology request"));
            }
            let placements = t
                .keyspaces
                .into_iter()
                .map(|k| pb::Placement {
                    range: ctx.locate(&k),
                    keyspace: k,
                })
                .collect();
            return Ok(pb::Response {
                id: 0,
                ts: 0,
                result: Some(R::Topology(pb::TopologyResponse {
                    ranges: ctx.cfg.ranges,
                    leaders,
                    placements,
                })),
            });
        }
        Op::Get(g) => {
            let pk = wire::tuple_from_pb(g.pk)?;
            let strong = || db.get_ts(&g.keyspace, &pk);
            let (rec, ts) = match fresh(ctx, db, range, mode, None)? {
                Fresh::At(at) => (at.get(&g.keyspace, &pk)?, at.ts()),
                Fresh::Strong => strong_read(ctx, range, deadline, strong).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::Get(pb::GetResponse {
                    record: rec.map(wire::record_to_pb),
                })),
            });
        }
        Op::GetMany(g) => {
            let pks = g
                .pks
                .into_iter()
                .map(|t| wire::tuple_from_pb(Some(t)))
                .collect::<Result<Vec<_>, _>>()?;
            // A few frames' worth of values at most: the client asks for
            // the rest at the same timestamp (R-API-8).
            let budget = zeta_core::limits::MAX_SCAN_BYTES;
            let strong = || db.get_many_ts(&g.keyspace, &pks, budget);
            let (recs, ts) = match fresh(ctx, db, range, mode, None)? {
                Fresh::At(at) => (at.get_many(&g.keyspace, &pks, budget)?, at.ts()),
                Fresh::Strong => strong_read(ctx, range, deadline, strong).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::GetMany(pb::GetManyResponse {
                    records: recs
                        .into_iter()
                        .map(|r| pb::GetResponse {
                            record: r.map(wire::record_to_pb),
                        })
                        .collect(),
                })),
            });
        }
        Op::WriteMany(w) => {
            let results = write_many(ctx, w.ops, no_forward, deadline).await?;
            return Ok(pb::Response {
                id: 0,
                ts: results.iter().map(|r| r.ts).max().unwrap_or(0),
                result: Some(R::WriteMany(pb::WriteManyResponse { results })),
            });
        }
        Op::DeleteRange(d) => {
            // The leader picks the records: a follower's state may lag.
            if ctx.leaders[range as usize].load(Ordering::Relaxed) != ctx.id {
                return redirect(ctx, range, None, no_forward, deadline).await;
            }
            let start = wire::bound_from_pb(d.start)?;
            let end = wire::bound_from_pb(d.end)?;
            let req = zeta_core::ScanRequest {
                keyspace: d.keyspace.clone(),
                index: None,
                start,
                end,
                reverse: false,
                limit: zeta_core::limits::MAX_BATCH_OPS as u32,
                cursor: None,
            };
            // As a strong read: a new leader that has not yet applied
            // every acknowledged write must not miss its records.
            let page = strong_read(ctx, range, deadline, || db.scan(&req)).await?;
            // The next step starts at the last key, not after it: under a
            // scan's prefix bounds, "after (1)" would skip (1, x) too. The
            // key itself is deleted by then.
            let next = page
                .cursor
                .and(page.items.last())
                .map(|i| std::ops::Bound::Included(i.record.pk.clone()));
            let ops = page
                .items
                .iter()
                .map(|i| pb::Request {
                    id: 0,
                    no_forward: false,
                    op: Some(Op::Delete(pb::DeleteRequest {
                        keyspace: d.keyspace.clone(),
                        pk: Some(wire::tuple_to_pb(&i.record.pk)),
                        cond: None,
                    })),
                    ..Default::default()
                })
                .collect();
            let results = write_many(ctx, ops, no_forward, deadline).await?;
            let mut deleted = 0;
            let mut ts = 0;
            for r in results {
                ts = ts.max(r.ts);
                match r.result {
                    Some(R::Write(w)) => deleted += u32::from(w.existed),
                    Some(R::Error(e)) => return Err(wire::error_from_pb(e)),
                    _ => return Err(Error::Unavailable("unexpected response type".into())),
                }
            }
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::DeleteRange(pb::DeleteRangeResponse {
                    deleted,
                    next: next.as_ref().map(wire::bound_to_pb),
                })),
            });
        }
        Op::GetBy(g) => {
            let key = wire::tuple_from_pb(g.key)?;
            let strong = || db.get_by_ts(&g.keyspace, &g.index, &key);
            let (rec, ts) = match fresh(ctx, db, range, mode, None)? {
                Fresh::At(at) => (at.get_by(&g.keyspace, &g.index, &key)?, at.ts()),
                Fresh::Strong => strong_read(ctx, range, deadline, strong).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            return Ok(pb::Response {
                id: 0,
                ts,
                result: Some(R::Get(pb::GetResponse {
                    record: rec.map(wire::record_to_pb),
                })),
            });
        }
        Op::Scan(s) => {
            let req = ScanRequest {
                keyspace: s.keyspace,
                index: if s.index.is_empty() {
                    None
                } else {
                    Some(s.index)
                },
                start: wire::bound_from_pb(s.start)?,
                end: wire::bound_from_pb(s.end)?,
                reverse: s.reverse,
                limit: s.limit,
                cursor: if s.cursor.is_empty() {
                    None
                } else {
                    Some(s.cursor.to_vec())
                },
            };
            let at_cursor = req.cursor.as_deref().map(Db::scan_cursor_ts).transpose()?;
            // Each page holds the scan's snapshot on this node for a while
            // longer (E-0152); the client sends the pages after the first
            // to one node.
            if let Some(ts) = at_cursor {
                db.hold_snapshot(ts, ctx.hlc.now());
            }
            let page = match fresh(ctx, db, range, mode, at_cursor)? {
                Fresh::At(at) => at.scan(&req)?,
                Fresh::Strong => strong_read(ctx, range, deadline, || db.scan(&req)).await?,
                Fresh::Elsewhere => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
            };
            if page.cursor.is_some() && at_cursor.is_none() {
                db.hold_snapshot(page.ts, ctx.hlc.now());
            }
            let items = page
                .items
                .into_iter()
                .map(|i| pb::ScanItem {
                    key: Some(wire::tuple_to_pb(&i.key)),
                    record: Some(wire::record_to_pb(i.record)),
                })
                .collect();
            return Ok(pb::Response {
                id: 0,
                ts: page.ts,
                result: Some(R::Scan(pb::ScanResponse {
                    items,
                    cursor: page.cursor.map(Bytes::from).unwrap_or_default(),
                })),
            });
        }
        Op::Changes(c) => {
            let req = wire::changes_request_from_pb(c)?;
            // On a budget, so that feeds never crowd out foreground
            // requests (R-CDC-6).
            // The permit covers the read only, not a forward.
            let read = {
                let _permit = FeedPermit::take(&ctx.feed_reads)?;
                db.changes(&req)
            };
            let page = match read {
                Ok(p) => p,
                // Behind the cursor or the round's end: the leader waits
                // for it; any other replica sends it there.
                Err(e @ (Error::NotResolved { .. } | Error::Locked { .. }))
                    if ctx.leaders[range as usize].load(Ordering::Relaxed) == ctx.id =>
                {
                    return Err(e);
                }
                Err(Error::NotResolved { .. } | Error::Locked { .. }) => {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
                Err(e) => return Err(e),
            };
            return Ok(pb::Response {
                id: 0,
                // A page reports its watermark instead.
                ts: 0,
                result: Some(R::Changes(wire::changes_page_to_pb(page))),
            });
        }
        Op::CreateKeyspace(c) => submit(
            ctx,
            Input::CreateKeyspace(
                range,
                c.name,
                c.indexes.into_iter().map(wire::index_def_from_pb).collect(),
                // The node's default, resolved here so that the log entry
                // says for every replica (R-CDC-5).
                c.changes.unwrap_or(ctx.cfg.changes),
                tx,
            ),
        )?,
        Op::CreateIndex(c) => submit(
            ctx,
            Input::CreateIndex(
                range,
                c.keyspace,
                wire::index_def_from_pb(
                    c.index
                        .ok_or_else(|| Error::InvalidArgument("missing index".into()))?,
                ),
                tx,
            ),
        )?,
        Op::RegisterSession(r) => submit(
            ctx,
            Input::RegisterSession(range, wire::session_from_pb(&r.session)?, tx),
        )?,
        Op::Nodes(n) => {
            if n.action() == pb::nodes_request::Action::List {
                if ctx.leaders[range as usize].load(Ordering::Relaxed) != ctx.id {
                    return redirect(ctx, range, original, no_forward, deadline).await;
                }
                return Ok(pb::Response {
                    id: 0,
                    ts: 0,
                    result: Some(R::Nodes(node_list(ctx))),
                });
            }
            submit(ctx, Input::Nodes(range, n, tx))?;
        }
        Op::Txn(t) => {
            let bytes = t.encoded_len() + 64;
            let txn = wire::txn_from_pb(t)?;
            zeta_core::model::check_txn(&txn)?;
            let parts = coord::split(&txn, |k| ctx.locate(k).unwrap_or(layout::META_RANGE));
            if parts.len() > 1 {
                // Across ranges: this node coordinates (R-TXN-6). The
                // origin is not used: such a transaction is not yet
                // deduplicated by its session (T-059).
                let (o, ts) = coordinate(ctx, parts, deadline).await?;
                return Ok(pb::Response {
                    id: 0,
                    ts,
                    result: Some(R::Txn(wire::txn_outcome_to_pb(o))),
                });
            }
            submit_write(ctx, range, BatchOp::Txn(txn), origin, bytes, deadline, tx).await?;
        }
        Op::Cross(c) => {
            let bytes = c.encoded_len() + 64;
            let (_, op) = wire::cross_from_pb(c)?;
            submit_write(ctx, range, BatchOp::Cross(op), None, bytes, deadline, tx).await?;
        }
        write => {
            // What the write carries (value, keys, names), plus a fixed
            // cost per write.
            let bytes = write.encoded_len() + 64;
            let op = wire::write_op_from_pb(write)?;
            submit_write(ctx, range, BatchOp::Write(op), origin, bytes, deadline, tx).await?;
        }
    }
    // A write: wait for its result, but not past the deadline. Once it was
    // queued it may be proposed and applied at any time, so giving up on it
    // means its outcome is unknown (R-API-5): never `DeadlineExceeded`,
    // which promises it was not executed.
    let r = match tokio::time::timeout_at(deadline.into(), rx).await {
        Ok(Ok(r)) => r?,
        Ok(Err(_)) => return Err(unknown_outcome()),
        Err(_) => return Err(unknown_outcome()),
    };
    if let Some(name) = installs {
        wait_installed(ctx, &name, deadline).await?;
    }
    if lists {
        return Ok(pb::Response {
            id: 0,
            ts: 0,
            result: Some(R::Nodes(node_list(ctx))),
        });
    }
    // The write's commit timestamp, or a later one: enough for a session
    // to read its writes (R-CONS-6).
    // The write is in: a failure to read the timestamp only leaves the
    // session's as it was.
    let ts = db.applied_ts().unwrap_or(0);
    Ok(pb::Response {
        id: 0,
        ts,
        result: Some(match r {
            Reply::Write(w) => R::Write(wire::write_outcome_to_pb(w)),
            Reply::Ok => R::Ok(pb::Empty {}),
            Reply::Txn(o) => R::Txn(wire::txn_outcome_to_pb(o)),
            Reply::Cross(o) => R::Cross(wire::cross_outcome_to_pb(o)),
        }),
    })
}

/// Run single writes of one range at once, each as a request of its own
/// with its own origin, and give each one's response in order: a write
/// result or an error (R-API-8). The replica's batching proposes them
/// together.
///
/// Boxed, as a `Send` future: it runs requests through [`run`], which
/// runs it, and the compiler cannot see through that cycle otherwise.
fn write_many(
    ctx: &Arc<Ctx>,
    ops: Vec<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<pb::Response>, Error>> + Send + '_>> {
    Box::pin(write_many_inner(ctx, ops, no_forward, deadline))
}

async fn write_many_inner(
    ctx: &Arc<Ctx>,
    ops: Vec<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> Result<Vec<pb::Response>, Error> {
    use pb::request::Op;
    if ops.len() > zeta_core::limits::MAX_BATCH_OPS {
        return Err(Error::LimitExceeded("batch size"));
    }
    if ops.iter().any(|r| {
        !matches!(
            r.op,
            Some(Op::Put(_) | Op::AddKeys(_) | Op::RemoveKeys(_) | Op::Delete(_) | Op::Add(_))
        ) || r.read.is_some()
    }) {
        return Err(Error::InvalidArgument(
            "a batch holds only puts, add_keys, remove_keys, deletes and adds".into(),
        ));
    }
    let mut set = tokio::task::JoinSet::new();
    let n = ops.len();
    for (i, op) in ops.into_iter().enumerate() {
        let ctx = ctx.clone();
        // As a request of its own: it waits for locks and installs too.
        set.spawn(async move {
            let again = op.clone();
            let r = Box::pin(run_waiting(&ctx, op, no_forward, deadline, move || {
                Ok(again.clone())
            }))
            .await;
            (i, r)
        });
    }
    let mut out: Vec<Option<pb::Response>> = vec![None; n];
    while let Some(r) = set.join_next().await {
        let (i, r) = r.map_err(|e| Error::Unavailable(format!("a batched write failed: {e}")))?;
        out[i] = Some(r.unwrap_or_else(|e| error_response(&e)));
    }
    // Invariant: every task above sent its index once.
    Ok(out
        .into_iter()
        .map(|r| r.expect("every write answered"))
        .collect())
}

/// The cluster's nodes as this node knows them (R-REPL-4b): those of the
/// table of nodes, its peers, and the meta range's members, with what
/// this node's replica of the meta range says of each.
fn node_list(ctx: &Ctx) -> pb::NodesResponse {
    let meta = layout::META_RANGE as usize;
    let table = ctx.dbs[meta].nodes();
    let s = &ctx.status[meta];
    // Invariant: no code panics while holding these locks.
    let voters = s.members.lock().expect("members lock poisoned").0.clone();
    let live = s.live.lock().expect("live lock poisoned").clone();
    let mut slots: BTreeSet<u64> = table.keys().copied().collect();
    slots.extend(ctx.cfg.peers.keys());
    slots.extend(ctx.book.snapshot().into_keys());
    slots.extend(voters.iter().map(|&v| slot_of(v)));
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
                member: voters.iter().any(|&v| slot_of(v) == slot),
                // This node is live: it is answering.
                live: slot == ctx.cfg.id || live.iter().any(|&v| slot_of(v) == slot),
            }
        })
        .collect();
    pb::NodesResponse { nodes }
}
