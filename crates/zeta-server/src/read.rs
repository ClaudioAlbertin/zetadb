//! Reads: what a read mode (R-CONS-3) asks of this node's replica, and
//! the permission a strong read needs.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use tokio::sync::oneshot;
use zeta_core::{Db, Error, layout};
use zeta_proto::pb;

use crate::ctx::Ctx;
use crate::queue::{Input, submit};
use crate::trace::{self, Stage};
use crate::{now_ms, unavailable};

/// How long a group is advanced more often after its leader last served a
/// `session` or `bounded` read as a strong one (E-0154).
pub(crate) const FRESH_WANTED_FOR_MS: u64 = 10_000;

/// Run a strong read of the meta group (R-HA-2). Under the leader's lease it runs on this
/// task, with no hop to the replica thread (E-0104), and its result counts
/// only if the lease held from before the read to after it; otherwise it
/// runs after a permit from the replica thread.
pub(crate) async fn strong_read<T>(
    ctx: &Ctx,
    deadline: Instant,
    f: impl Fn() -> Result<T, Error>,
) -> Result<T, Error> {
    let group = layout::META_GROUP;
    let gate = ctx.dbs.gate(group);
    let now = || Instant::now().duration_since(ctx.epoch).as_nanos() as u64;
    if let Some(ticket) = gate.open(now()) {
        let r = trace::time(Stage::Read, &f);
        if gate.held(ticket, now()) {
            return r;
        }
    }
    read_permit(ctx, group, deadline).await?;
    trace::time(Stage::Read, f)
}

/// A place among the feed pages being read, given back when dropped. A
/// node reads only so many at once (R-CDC-6), as a page may be large and
/// is never urgent.
pub(crate) struct FeedPermit<'a>(&'a AtomicU64);

impl FeedPermit<'_> {
    pub(crate) fn take(ctx: &Ctx) -> Option<FeedPermit<'_>> {
        let reads = &ctx.feed_reads;
        if reads.fetch_add(1, Ordering::AcqRel) >= ctx.cfg.max_feed_reads as u64 {
            reads.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(FeedPermit(reads))
    }
}

impl Drop for FeedPermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A read mode other than strong (R-CONS-3).
#[derive(Clone, Copy)]
pub(crate) enum Mode {
    /// At or after this timestamp.
    Session(u64),
    /// No older than this many milliseconds.
    Bounded(u32),
    /// At exactly this timestamp.
    AsOf(u64),
}

/// The request's read mode; `None` for strong.
pub(crate) fn read_mode(req: &pb::Request) -> Result<Option<Mode>, Error> {
    use pb::read_mode::Mode as M;
    use pb::request::Op;
    let Some(m) = req.read.as_ref() else {
        return Ok(None);
    };
    if !matches!(
        req.op,
        Some(Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_))
    ) {
        return Err(Error::InvalidArgument("only reads take a read mode".into()));
    }
    Ok(match m.mode {
        None => None,
        Some(M::Session(t)) => Some(Mode::Session(t)),
        Some(M::BoundedMs(ms)) => Some(Mode::Bounded(ms)),
        Some(M::AsOf(t)) => Some(Mode::AsOf(t)),
    })
}

/// Where a read is served.
pub(crate) enum Fresh {
    /// Here, at this snapshot.
    At(zeta_core::db::At),
    /// As a strong read: by the leader, or for a scan by any replica
    /// ([`follow`]).
    Strong,
    /// At the group's leader.
    Elsewhere,
}

/// Where to serve a read in `mode` (`None`: strong) of group `group`,
/// whose scan cursor, if any, reads at `at_cursor` (R-CONS-3..5). Any
/// replica serves it from a snapshot it has resolved; one that has not
/// sends it to the leader, which serves a `session` or `bounded` read as
/// a strong one, always fresh enough, and makes an exact timestamp wait
/// until resolved.
pub(crate) fn fresh(
    ctx: &Ctx,
    db: &Db,
    group: u32,
    mode: Option<Mode>,
    at_cursor: Option<u64>,
) -> Result<Fresh, Error> {
    let Some(mode) = mode else {
        // The next page of a scan, where nothing can change any more: nobody
        // has to be asked.
        let resolved = at_cursor.and_then(|t| db.at(t).ok());
        return Ok(resolved.map_or(Fresh::Strong, Fresh::At));
    };
    let leader = ctx.leads(group);
    let exact = at_cursor.or(match mode {
        Mode::AsOf(t) => Some(t),
        _ => None,
    });
    // No node gives out a timestamp this far ahead of its clock (R-TXN-7):
    // a request carrying one made it up, and no wait would resolve it.
    let asked = match mode {
        Mode::Session(t) | Mode::AsOf(t) => t,
        Mode::Bounded(_) => 0,
    };
    let limit = zeta_core::hlc::from_millis(now_ms() + 2 * zeta_core::hlc::MAX_CLOCK_JUMP_MS);
    if asked > limit {
        return Err(Error::InvalidArgument(
            "a read timestamp ahead of every node's clock".into(),
        ));
    }
    let stale = |exact: bool, e: Error| match (leader, exact) {
        (false, _) => Ok(Fresh::Elsewhere),
        (true, false) => {
            // Followers would have served it, were the group resolved
            // closer to the clock: have it advanced more often (E-0154).
            ctx.status[group as usize]
                .stale_reads_at
                .store(now_ms(), Ordering::Relaxed);
            Ok(Fresh::Strong)
        }
        (true, true) => Err(e),
    };
    let ts = match exact {
        Some(t) => t,
        None => {
            let resolved = db.resolved_ts()?;
            let fresh_enough = match mode {
                Mode::Session(t) => resolved >= t,
                Mode::Bounded(ms) => {
                    resolved >= zeta_core::hlc::from_millis(now_ms().saturating_sub(ms as u64))
                }
                Mode::AsOf(_) => unreachable!("an exact timestamp is handled above"),
            };
            if !fresh_enough {
                return stale(false, Error::NotResolved { resolved });
            }
            resolved
        }
    };
    match db.at(ts) {
        Ok(at) => Ok(Fresh::At(at)),
        // A `session` or `bounded` read never fails for freshness: the
        // leader serves it as a strong read, even when a transaction that
        // is not decided holds its resolved timestamp below its history
        // (R-CONS-5).
        Err(e @ (Error::NotResolved { .. } | Error::SnapshotExpired)) => stale(exact.is_some(), e),
        Err(e) => Err(e),
    }
}

/// The state a strong scan reads at a replica that does not lead (R-HA-7): the
/// leader says as of when, and this replica has to catch up with it. `at` is
/// the timestamp that the scan's earlier pages were served at, and `stale` that
/// it need not be strong. `None` if the leader has to serve the scan, or say
/// what is wrong with it.
pub(crate) async fn follow(
    ctx: &Ctx,
    db: &Db,
    group: u32,
    keyspace: &str,
    at: Option<u64>,
    stale: bool,
    deadline: Instant,
) -> Option<zeta_core::db::At> {
    let addr = ctx.leader_addr(group).filter(|_| db.held())?;
    // One that is far behind would only make every scan wait in vain.
    let status = &ctx.status[group as usize];
    if status.applied.load(Ordering::Relaxed) < status.missed.load(Ordering::Relaxed) {
        return None;
    }
    let ask = pb::Request {
        op: Some(pb::request::Op::ReadPoint(pb::ReadPointRequest {
            group,
            at,
            stale,
            keyspace: keyspace.into(),
        })),
        ..Default::default()
    };
    // The leader may be out of reach from here only. After an election timeout
    // the others would have replaced one that is gone, and the scan needs time
    // to go to it.
    let start = Instant::now();
    let election = ctx.cfg.tick * ctx.cfg.tuning.election_ticks as u32;
    let limit = start + election.min(deadline.saturating_duration_since(start) / 2);
    let asked = ctx.forwarder.forward(&addr, ask, limit).await.ok()?;
    let Some(pb::response::Result::ReadPoint(point)) = asked.result else {
        return None;
    };
    // What the leader sent this replica meanwhile is on its way for as long as the
    // answer was, at most.
    let away = start.elapsed();
    let start = Instant::now();
    let until = deadline.min(start + away + ctx.cfg.tick * CATCH_UP_TICKS);
    let (tx, rx) = oneshot::channel();
    submit(ctx, Input::CatchUp(group, asked.ts, point.index, tx)).ok()?;
    let caught_up = tokio::time::timeout_at(until.into(), rx).await;
    trace::spent(Stage::Order, start, start.elapsed());
    if caught_up.is_err() {
        status.missed.fetch_max(point.index, Ordering::Relaxed);
    }
    caught_up.ok()?.ok()?;
    db.as_of(asked.ts).ok()
}

/// How long a replica tries to catch up before the leader serves the scan, beyond the
/// time that the leader took to answer:
/// far longer than one that keeps up needs, and little next to a deadline.
const CATCH_UP_TICKS: u32 = 2;

/// Send a read this replica cannot serve to the group's leader: forward
/// it, or, if asked not to, answer `NotLeader` naming the leader.
pub(crate) async fn redirect(
    ctx: &Ctx,
    group: u32,
    req: Option<pb::Request>,
    no_forward: bool,
    deadline: Instant,
) -> Result<pb::Response, Error> {
    match (ctx.leader_addr(group), req) {
        (Some(addr), Some(req)) if !no_forward => ctx.forwarder.forward(&addr, req, deadline).await,
        (addr, _) => Err(Error::NotLeader { leader: addr }),
    }
}

/// Wait for a strong-read permit from the leader (R-HA-2).
pub(crate) async fn read_permit(ctx: &Ctx, group: u32, deadline: Instant) -> Result<(), Error> {
    let (tx, rx) = oneshot::channel();
    // From before it is queued: the thread can answer before this task goes on.
    let start = Instant::now();
    submit(ctx, Input::Read(group, tx))?;
    let permit = tokio::time::timeout_at(deadline.into(), rx).await;
    trace::spent(Stage::Lease, start, start.elapsed());
    match permit {
        Ok(Ok(r)) => r,
        Ok(Err(_)) => Err(unavailable("replica dropped the request")),
        Err(_) => Err(Error::DeadlineExceeded),
    }
}
