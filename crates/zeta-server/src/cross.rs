//! Transactions across ranges (R-TXN-6): coordinating them, waiting for
//! their locks, and recovering those left behind. The decisions are in
//! `zeta_core::coord`; this module sends the steps.

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::sync::SemaphorePermit;
use zeta_core::{BatchOp, CrossOp, CrossOutcome, Error, HeldLock, Holder, TxnOutcome, coord};
use zeta_proto::{self as wire, pb};
use zeta_replica::Reply;

use crate::ctx::Ctx;
use crate::lines::{Ahead, Place};
use crate::logs::Limiter;
use crate::metrics::Refused;
use crate::queue::{WRITE_COST, enqueue, outcome};
use crate::trace::{self, Finished, Stage};
use crate::unavailable;

/// How long a request waits on one transaction's locks before it
/// recovers that transaction, whose coordinator may be gone. A recovery
/// of a live transaction aborts it if it has not prepared everywhere, so
/// this is well above how long one normally holds its locks.
const RECOVER_AFTER: Duration = Duration::from_millis(200);

/// How old (by its start, a lock's `age`) a cross-range transaction is
/// once taken for abandoned: its coordinator stops trying 2 s before
/// (`STALE_MARGIN`), whatever the client's deadline. A recovery of one still running only aborts it if it has not prepared
/// everywhere, so taking a live one for abandoned costs a retry, never
/// correctness.
const STALE_AFTER: Duration = Duration::from_secs(10);

/// How long before `STALE_AFTER` a coordinator stops trying: room for the
/// clocks of the nodes that judge its age to run ahead of its own.
const STALE_MARGIN: Duration = Duration::from_secs(2);

/// Whether a transaction that began at `age` (ms) is taken for abandoned.
pub(crate) fn stale(age: u64) -> bool {
    now_ms().saturating_sub(age) >= STALE_AFTER.as_millis() as u64
}

/// How often a node looks for abandoned transactions in the ranges it
/// leads, and how many intents it visits in each per round: a budget, as
/// for any background work (R-LAT-3).
const SWEEP_EVERY: Duration = Duration::from_secs(1);

const SWEEP_VISIT: usize = 1024;

/// Recover the abandoned cross-range transactions whose parts the ranges
/// this node leads hold prepared (R-TXN-6). A coordinator that gave up
/// while overloaded may never have resolved them; until something met
/// their locks and waited on them, they blocked every read and write of
/// those keys. Each round visits a bounded slice of each range's intents,
/// resuming where the last left off, and starts at most as many
/// recoveries as `spawn_recovery` allows.
pub(crate) async fn sweep_stale(ctx: Arc<Ctx>) {
    let mut cursors: Vec<Option<u128>> = vec![None; ctx.dbs.len()];
    loop {
        tokio::time::sleep(SWEEP_EVERY).await;
        let older_than = now_ms().saturating_sub(STALE_AFTER.as_millis() as u64);
        for (range, cursor) in cursors.iter_mut().enumerate() {
            if !ctx.leads(range as u32) {
                *cursor = None;
                continue;
            }
            match ctx.dbs[range].stale_transactions(older_than, *cursor, SWEEP_VISIT) {
                Ok((stale, next)) => {
                    // Intents are keyed by transaction id, so the slice
                    // comes in id order: past the recoveries' limit, the
                    // next round resumes at the first one not started.
                    let mut resume = next;
                    let mut last = *cursor;
                    for holder in stale {
                        if !spawn_recovery(&ctx, holder, range as u32) {
                            resume = last;
                            break;
                        }
                        last = Some(holder.1);
                    }
                    *cursor = resume;
                }
                Err(e) => {
                    static LOG: Limiter = Limiter::every(10);
                    if let Some(skipped) = LOG.allow() {
                        tracing::warn!(range, error = %e, skipped, "cannot look for abandoned transactions");
                    }
                    *cursor = None;
                }
            }
        }
    }
}

/// The longest pause between two tries of a transaction that gave way or met
/// a lock in the log, or of a read above the resolved timestamp.
pub(crate) const MAX_LOCK_PAUSE: Duration = Duration::from_millis(8);

/// A request's wait for locks: which transaction it waits on, since when,
/// and the next pause of a prepare that met a lock in the log. It doubles from
/// 1 ms, as each try costs a log entry.
pub(crate) struct LockWait {
    holder: u128,
    since: Instant,
    pause: Duration,
}

/// Note a wait on transaction `holder` (anchor, id), met at `range`, and
/// recover it once waited on for too long. Returns the pause to take.
fn note_wait(
    ctx: &Arc<Ctx>,
    waiting: &mut Option<LockWait>,
    holder: (u32, u128),
    age: Option<u64>,
    range: u32,
) -> Duration {
    let now = Instant::now();
    // A transaction that began this long ago has almost surely lost its
    // coordinator: recover it at once rather than wait on it first.
    if age.is_some_and(stale) && waiting.as_ref().is_none_or(|w| w.holder != holder.1) {
        spawn_recovery(ctx, holder, range);
    }
    match waiting {
        Some(w) if w.holder == holder.1 => {
            if now - w.since >= RECOVER_AFTER {
                w.since = now;
                spawn_recovery(ctx, holder, range);
            }
            w.pause = (w.pause * 2).min(MAX_LOCK_PAUSE);
            w.pause
        }
        _ => {
            let pause = waiting
                .as_ref()
                .map_or(Duration::from_millis(1), |w| w.pause);
            *waiting = Some(LockWait {
                holder: holder.1,
                since: now,
                pause,
            });
            pause
        }
    }
}

/// Wait in line for `lock`, which a single-range write met in `range`.
/// Returns when it can go on: once the release is on its way to the log, as
/// it lands behind that. Those behind it wait until what is returned is
/// dropped. A write that met a lock did nothing, so a deadline reached here
/// is a plain `DeadlineExceeded`.
pub(crate) async fn wait_turn<'a>(
    ctx: &'a Arc<Ctx>,
    range: u32,
    lock: HeldLock,
    me: Holder,
    waiting: &mut Option<LockWait>,
    deadline: Instant,
) -> Result<Ahead<'a>, Error> {
    let db = &ctx.dbs[range as usize];
    let ahead = ctx.lines.ahead(range, me.id);
    let blocked = || {
        let lock = db.lock_on(&lock.key)?;
        Ok(lock.and_then(|l| {
            let first = ctx.lines.whom_to_wait_for(range, &l, me.id)?;
            Some((l, first))
        }))
    };
    let place = Place::Idle {
        who: me,
        passes: true,
    };
    let mut met = lock.holder;
    while let Some(until) = wait_until(ctx, range, met, waiting, deadline)? {
        match stand_in_line(ctx, range, place, until, &blocked).await? {
            Some(h) => met = h,
            None => break,
        }
    }
    Ok(ahead)
}

/// Wait until the holder of `lock`, which a read met in `range`, has let go
/// of it. A read does not go through the log, so the release has to be
/// applied.
pub(crate) async fn wait_gone(
    ctx: &Arc<Ctx>,
    range: u32,
    lock: HeldLock,
    waiting: &mut Option<LockWait>,
    deadline: Instant,
) -> Result<(), Error> {
    let db = &ctx.dbs[range as usize];
    while let Some(until) = wait_until(ctx, range, lock.holder, waiting, deadline)? {
        let mut gone = ctx.lines.gone(range, lock.holder.id);
        if db.lock_on(&lock.key)?.as_ref() != Some(&lock) {
            break;
        }
        let gone = tokio::time::timeout_at(until.into(), gone.wait());
        let _ = trace::wait(Stage::Lock, gone).await;
    }
    Ok(())
}

/// How long to wait for `holder` in `range` before looking again, having
/// noted that. `None` if this node does not lead the range: only the leader
/// hears of releases. To run the request again tells where it has to go now
/// (R-HA-3).
fn wait_until(
    ctx: &Arc<Ctx>,
    range: u32,
    holder: Holder,
    waiting: &mut Option<LockWait>,
    deadline: Instant,
) -> Result<Option<Instant>, Error> {
    if !ctx.leads(range) {
        return Ok(None);
    }
    note_wait(
        ctx,
        waiting,
        (holder.anchor, holder.id),
        Some(holder.age),
        range,
    );
    let now = Instant::now();
    if now >= deadline {
        return Err(Error::DeadlineExceeded);
    }
    Ok(Some(deadline.min(now + LINE_UP)))
}

/// A fresh id for one attempt at a cross-range transaction: this node's
/// replica id, then a counter that starts from the time the process
/// started, so ids stay unique across restarts.
pub(crate) fn new_txn_id(ctx: &Ctx) -> u128 {
    static START: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let start = *START.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64)
    });
    ((ctx.id as u128) << 64) | start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) as u128
}

/// Milliseconds of wall-clock time, for transaction ages and markers.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Send one step of a cross-range transaction to range `range`, here or
/// at its leader. An error means its outcome is unknown.
async fn send_cross(
    ctx: Arc<Ctx>,
    range: u32,
    op: CrossOp,
    deadline: Instant,
) -> (u32, Result<CrossOutcome, Error>) {
    (
        range,
        cross_retrying(&ctx, range, op, false, deadline).await,
    )
}

/// The longest pause between two tries of a step refused as overloaded.
const MAX_OVERLOAD_PAUSE: Duration = Duration::from_millis(50);

/// Run a step, trying again while it is refused as overloaded and the
/// deadline allows. A refusal means it did not run (R-LAT-2), so it is
/// not an unknown outcome: taken as one, a prepare would be recovered
/// and its attempt aborted, and a recovery would give up, leaving the
/// locks it came to clear (E-0199).
async fn cross_retrying(
    ctx: &Ctx,
    range: u32,
    op: CrossOp,
    only_wait: bool,
    deadline: Instant,
) -> Result<CrossOutcome, Error> {
    let mut pause = Duration::from_millis(1);
    loop {
        match cross_at(ctx, range, &op, only_wait, deadline).await {
            Err(Error::Overloaded { retry_after_ms }) => {
                let wait = retry_after_ms
                    .map_or(pause, |ms| Duration::from_millis(ms.into()))
                    .min(MAX_OVERLOAD_PAUSE);
                if Instant::now() + wait >= deadline {
                    return Err(Error::Overloaded { retry_after_ms });
                }
                trace::wait(Stage::Pacing, tokio::time::sleep(wait)).await;
                pause = (pause * 2).min(MAX_OVERLOAD_PAUSE);
            }
            r => return r,
        }
    }
}

async fn cross_at(
    ctx: &Ctx,
    range: u32,
    op: &CrossOp,
    only_wait: bool,
    deadline: Instant,
) -> Result<CrossOutcome, Error> {
    use pb::response::Result as R;
    if !ctx.leads(range) {
        // The leader if known, then every other node: one that does not
        // lead the range names the leader if it knows it. A node may not
        // know the leader for up to a second after it started.
        let own = ctx.cfg.id;
        let mut tries: Vec<String> = ctx.leader_addr(range).into_iter().collect();
        for (slot, a) in &ctx.cfg.peers {
            if *slot != own && !tries.contains(a) {
                tries.push(a.clone());
            }
        }
        let mut hinted = false;
        let mut last = None;
        let mut i = 0;
        while i < tries.len() && Instant::now() < deadline {
            let req = pb::Request {
                timeout_ms: deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .max(1) as u32,
                op: Some(pb::request::Op::Cross(pb::CrossRequest {
                    only_wait,
                    ..wire::cross_to_pb(op, range)
                })),
                ..Default::default()
            };
            let r = match ctx.forwarder.forward(&tries[i], req, deadline).await {
                Ok(pb::Response {
                    result: Some(R::Cross(c)),
                    ..
                }) => return wire::cross_outcome_from_pb(c),
                Ok(pb::Response {
                    result: Some(R::Error(e)),
                    ..
                }) => wire::error_from_pb(e),
                Ok(other) => Error::Unavailable(format!("unexpected reply {other:?}")),
                Err(e) => e,
            };
            match &r {
                // Not run there: try the leader it names, once, or the next.
                Error::NotLeader { leader: Some(l) } if !hinted && !tries[..=i].contains(l) => {
                    hinted = true;
                    tries.insert(i + 1, l.clone());
                }
                Error::NotLeader { .. } => {}
                // Anything else may have run: its outcome is the answer.
                _ => return Err(r),
            }
            last = Some(r);
            i += 1;
        }
        if let Some(e) = last {
            return Err(e);
        }
    }
    // Led here, or no leader known: run it here (answered `NotLeader`
    // if this node does not lead the range). A copy: one refused as
    // overloaded is tried again.
    match run_step(ctx, range, op.clone(), only_wait, deadline).await? {
        Reply::Cross(o) => Ok(o),
        other => Err(unavailable(format!("unexpected reply {other:?}"))),
    }
}

/// Run a step on this node's replica of `range`. A prepare first waits in
/// line for the locks it would meet, without a log entry, and with
/// `only_wait` that is all.
pub(crate) async fn run_step(
    ctx: &Ctx,
    range: u32,
    op: CrossOp,
    only_wait: bool,
    deadline: Instant,
) -> Result<Reply, Error> {
    let (prepares, resolves) = match &op {
        CrossOp::Prepare { id, .. } => (Some(*id), None),
        CrossOp::Resolve { id, .. } => (None, Some(*id)),
        CrossOp::Recover { .. } | CrossOp::Forget { .. } => (None, None),
    };
    let ahead = prepares.map(|id| ctx.lines.ahead(range, id));
    if ctx.leads(range) {
        if let Some(locked) = line_up(ctx, range, &op, only_wait, deadline).await? {
            return Ok(Reply::Cross(locked));
        }
    } else if only_wait {
        return Err(Error::NotLeader { leader: None });
    }
    if only_wait {
        // Its next attempt is on the way.
        if let Some(a) = ahead {
            a.stay();
        }
        return Ok(Reply::Cross(CrossOutcome::Done));
    }
    let bytes = wire::cross_to_pb(&op, range).encoded_len() + WRITE_COST;
    let queued = enqueue(ctx, range, BatchOp::Cross(op), None, bytes, deadline).await?;
    // Who is next in line for a lock that this releases can follow it into
    // the log, rather than wait until it is applied.
    let _going = resolves.map(|id| ctx.lines.go(range, id));
    let r = outcome(ctx, queued, deadline).await?;
    if let Reply::Cross(CrossOutcome::Prepared { .. }) = &r
        && let Some(a) = ahead
    {
        a.stay();
    }
    Ok(r)
}

/// How long a prepare waits in line before its coordinator hears of it,
/// which has the holder recovered if this goes on ([`RECOVER_AFTER`]).
const LINE_UP: Duration = Duration::from_millis(100);

/// Wait until no other transaction has locked a record that prepare `op`
/// names, as far as this node knows. Returns the lock it still meets if it
/// waited for long, or must give way: it is younger than whom it would wait
/// for, and may hold locks elsewhere (wait-die). With `only_wait` it holds
/// none.
async fn line_up(
    ctx: &Ctx,
    range: u32,
    op: &CrossOp,
    only_wait: bool,
    deadline: Instant,
) -> Result<Option<CrossOutcome>, Error> {
    let CrossOp::Prepare {
        id, age, anchor, ..
    } = op
    else {
        return Ok(None);
    };
    let me = Holder {
        age: *age,
        id: *id,
        anchor: *anchor,
    };
    let place = if only_wait {
        Place::Idle {
            who: me,
            passes: false,
        }
    } else {
        Place::Holding(Reverse(me))
    };
    let blocked = || {
        let db = &ctx.dbs[range as usize];
        db.blocked(op, |lock| ctx.lines.whom_to_wait_for(range, lock, me.id))
    };
    let until = deadline.min(Instant::now() + LINE_UP);
    let met = stand_in_line(ctx, range, place, until, blocked).await?;
    Ok(met.map(CrossOutcome::from))
}

/// Wait until nothing is `blocked` in `range` any more, but only `until`
/// then. Returns the transaction that the request at `place` must give way to
/// (wait-die), or that still holds the lock.
async fn stand_in_line(
    ctx: &Ctx,
    range: u32,
    place: Place,
    until: Instant,
    blocked: impl Fn() -> Result<Option<(HeldLock, Place)>, Error>,
) -> Result<Option<Holder>, Error> {
    let me = place.who();
    let mut next = blocked()?;
    while let Some(met) = next {
        let (lock, ahead) = &met;
        if place.gives_way_to(*ahead) {
            return Ok(Some(ahead.who()));
        }
        if Instant::now() >= until {
            return Ok(Some(lock.holder));
        }
        // It may be next in another line: who waits behind it goes on.
        ctx.lines.release(range, me.id);
        let mut waiter = ctx.lines.join(range, lock, place);
        match blocked()? {
            Some(still) if still == met => {
                let turn = tokio::time::timeout_at(until.into(), waiter.turn());
                let _ = trace::wait(Stage::Lock, turn).await;
            }
            // Gone since: nobody may be left to call those behind it.
            now if now.as_ref().is_none_or(|(l, _)| l.holder != lock.holder) => {
                ctx.lines.release(range, lock.holder.id);
            }
            _ => {}
        }
        drop(waiter);
        next = blocked()?;
    }
    Ok(None)
}

/// Wait in line in `range`, where the last attempt gave way, for prepare
/// `op` of the next one. The transaction holds no locks meanwhile, so it
/// can wait for anyone without a deadlock.
async fn wait_in_line(
    ctx: &Arc<Ctx>,
    (range, op): (u32, CrossOp),
    waiting: &mut Option<LockWait>,
    deadline: Instant,
) {
    while Instant::now() < deadline {
        // Not for long, should that node be silent.
        let until = deadline.min(Instant::now() + RECOVER_AFTER);
        match cross_retrying(ctx, range, op.clone(), true, until).await {
            Ok(CrossOutcome::Locked { anchor, id, age }) => {
                note_wait(ctx, waiting, (anchor, id), Some(age), range);
            }
            _ => return,
        }
    }
}

/// How long background steps (resolves, recoveries, an attempt finished
/// after its client's deadline) have to complete.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Background tasks of cross-range transactions running at once, at most
/// [`MAX_BACKGROUND`]. Past that, work is dropped: locks left behind are
/// recovered by whoever meets them.
static BACKGROUND: AtomicU64 = AtomicU64::new(0);

const MAX_BACKGROUND: u64 = 4096;

/// Run `f` in the background, unless too much already runs.
fn spawn_background(f: impl Future<Output = ()> + Send + 'static) -> bool {
    if BACKGROUND.fetch_add(1, Ordering::AcqRel) >= MAX_BACKGROUND {
        BACKGROUND.fetch_sub(1, Ordering::AcqRel);
        return false;
    }
    tokio::spawn(async move {
        f.await;
        BACKGROUND.fetch_sub(1, Ordering::AcqRel);
    });
    true
}

/// Hand out resolves in the background, each tried until it lands (a
/// resolve is idempotent) or its time is up; one never delivered leaves
/// locks for whoever meets them to recover. The future returned is ready
/// once all of them have ended.
fn send_in_background(
    ctx: &Arc<Ctx>,
    steps: Vec<(u32, CrossOp)>,
) -> impl Future<Output = ()> + use<> {
    let deadline = Instant::now() + RESOLVE_TIMEOUT;
    let (running, mut ended) = tokio::sync::mpsc::channel::<()>(1);
    for (range, op) in steps {
        let ctx = ctx.clone();
        let running = running.clone();
        spawn_background(async move {
            let _running = running;
            let mut pause = Duration::from_millis(1);
            while send_cross(ctx.clone(), range, op.clone(), deadline)
                .await
                .1
                .is_err()
                && Instant::now() + pause < deadline
            {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(RECOVER_AFTER);
            }
        });
    }
    async move {
        // Closed, as nothing is ever sent.
        ended.recv().await;
    }
}

/// What an attempt's step was, to feed its reply back.
#[derive(Clone, Copy)]
enum Step {
    Prepare,
    Recover,
}

type Steps = tokio::task::JoinSet<(Step, u32, Result<CrossOutcome, Error>, Finished)>;

/// Send a step after `delay`.
fn spawn_step(
    set: &mut Steps,
    ctx: &Arc<Ctx>,
    step: Step,
    (range, op): (u32, CrossOp),
    delay: Duration,
    deadline: Instant,
) {
    let ctx = ctx.clone();
    let trace = trace::current();
    set.spawn(async move {
        let run = async {
            if !delay.is_zero() {
                trace::wait(Stage::Lock, tokio::time::sleep(delay)).await;
            }
            cross_retrying(&ctx, range, op, false, deadline).await
        };
        let (r, part) = trace::follow(&ctx.metrics, trace, run).await;
        (step, range, r, part)
    });
}

/// Drive attempt `a` until it decides, or until `deadline` (`None`). If a
/// range does not answer as it should, as while it has no leader, the attempt
/// gives back its `turn`: it may wait for long, and must not keep those
/// between other ranges from running (R-HA-3). Notes in `gave_way` the range
/// where it last gave way to another transaction.
async fn decide(
    ctx: &Arc<Ctx>,
    a: &mut coord::Attempt,
    set: &mut Steps,
    waiting: &mut Option<LockWait>,
    turn: &mut Option<SemaphorePermit<'_>>,
    gave_way: &mut Option<u32>,
    deadline: Instant,
) -> Option<(Result<TxnOutcome, Error>, bool)> {
    let mut recover_pause = Duration::ZERO;
    loop {
        let joined = tokio::select! {
            j = set.join_next() => j,
            _ = tokio::time::sleep_until(deadline.into()) => return None,
        };
        // Every step answers, and an undecided attempt always has one
        // out: none left, or one that panicked, leaves it undecided.
        let Some(Ok((step, range, out, part))) = joined else {
            return None;
        };
        let what = match step {
            Step::Prepare => "prepare",
            Step::Recover => "recover",
        };
        trace::part_done(what, Some(range), part);
        let next = match step {
            Step::Prepare => a.on_prepare(range, out),
            Step::Recover => a.on_recover(range, out),
        };
        match next {
            coord::Next::Wait => {}
            coord::Next::Retry { range, holder } => {
                let pause = note_wait(ctx, waiting, holder, None, range);
                let p = a.prepare_for(range);
                spawn_step(set, ctx, Step::Prepare, p, pause, deadline);
            }
            coord::Next::Recover { range, holder } => {
                // Giving way to the same transaction across attempts
                // counts as waiting on it: it may have lost its
                // coordinator, and blocks every younger one until
                // recovered.
                match holder {
                    Some(h) => {
                        note_wait(ctx, waiting, h, None, range);
                        *gave_way = Some(range);
                    }
                    None => *turn = None,
                }
                // Asked again after an error: back off, as the range may
                // be electing a leader.
                let r = a.recover_for(range, now_ms());
                ctx.cross_recoveries.fetch_add(1, Ordering::Relaxed);
                spawn_step(set, ctx, Step::Recover, r, recover_pause, deadline);
                recover_pause = (recover_pause * 2).clamp(Duration::from_millis(1), RECOVER_AFTER);
            }
            coord::Next::Done { reply, retry } => return Some((reply, retry)),
        }
    }
}

/// Transactions across ranges a node coordinates at once; the others wait
/// their turn, before they lock anything. With more, those that meet each
/// other's locks give way and start again so often that hardly any gets
/// done (E-0298). With fewer, a node whose commits are slow has nothing to
/// do while they wait (E-0302).
pub(crate) const MAX_COORDINATED: usize = 1024;

/// Wait for a turn to coordinate. One that does not come in half the time
/// left is refused, so that whoever gets one has the time to use it.
pub(crate) async fn take_turn(ctx: &Ctx, deadline: Instant) -> Result<SemaphorePermit<'_>, Error> {
    if let Ok(turn) = ctx.coordinating.try_acquire() {
        return Ok(turn);
    }
    let start = Instant::now();
    let most = deadline.saturating_duration_since(start) / 2;
    let turn = tokio::time::timeout(most, ctx.coordinating.acquire()).await;
    trace::spent(Stage::Pacing, start, start.elapsed());
    match turn {
        Ok(Ok(turn)) => Ok(turn),
        _ => Err(ctx.gauges.refuse(Refused::Transactions, None)),
    }
}

/// Coordinate a transaction across ranges (R-TXN-6): prepare every part at
/// once, answer once decided, and resolve in the background. An attempt
/// that gives way to an older transaction is retried as a new one with the
/// same age, while the deadline allows. An attempt still undecided at the
/// deadline has an unknown outcome (R-API-5): it is finished in the
/// background, so that its locks do not wait for a recovery.
/// Returns the outcome and the commit timestamp (0 if not committed).
pub(crate) async fn coordinate(
    ctx: &Arc<Ctx>,
    parts: Vec<coord::Part>,
    deadline: Instant,
) -> Result<(TxnOutcome, u64), Error> {
    let mut turn = Some(take_turn(ctx, deadline).await?);
    // Wall-clock milliseconds: across nodes, skew only shifts which of
    // two conflicting transactions counts as older.
    let age = now_ms();
    // Done before others could take it for abandoned (`STALE_AFTER`),
    // allowing for their clocks to differ from this one: past that, its
    // attempts would be recovered, aborted, as soon as they prepared.
    let deadline = deadline.min(Instant::now() + STALE_AFTER - STALE_MARGIN);
    let mut pause = Duration::ZERO;
    let mut waiting = None;
    let mut id = new_txn_id(ctx);
    loop {
        let mut a = coord::Attempt::new(parts.clone(), id, age);
        let mut gave_way = None;
        let mut set = Steps::new();
        for p in a.prepares() {
            spawn_step(&mut set, ctx, Step::Prepare, p, Duration::ZERO, deadline);
        }
        let decided = decide(
            ctx,
            &mut a,
            &mut set,
            &mut waiting,
            &mut turn,
            &mut gave_way,
            deadline,
        )
        .await;
        let Some((reply, retry)) = decided else {
            let unsure = a.unsure(now_ms());
            // Its line cannot say what that range does, but names it.
            if let Some((range, _)) = unsure.first() {
                trace::unanswered(*range);
            }
            let ctx2 = ctx.clone();
            spawn_background(async move {
                let late = Instant::now() + RESOLVE_TIMEOUT;
                // The steps in flight end at the old deadline: ask again.
                set.abort_all();
                for r in unsure {
                    spawn_step(&mut set, &ctx2, Step::Recover, r, Duration::ZERO, late);
                }
                if decide(
                    &ctx2, &mut a, &mut set, &mut None, &mut None, &mut None, late,
                )
                .await
                .is_some()
                {
                    drop(send_in_background(&ctx2, a.resolves(now_ms())));
                }
            });
            return Err(zeta_replica::intake::unknown_outcome());
        };
        let resolved = send_in_background(ctx, a.resolves(now_ms()));
        let reply = reply.map(|o| (o, a.commit_ts().unwrap_or(0)));
        if !retry || Instant::now() + pause >= deadline {
            return reply;
        }
        ctx.gauges.cross_retries.fetch_add(1, Ordering::Relaxed);
        id = new_txn_id(ctx);
        // The line does not see every lock, such as those on index keys, so
        // pause as well, but not at first, nor once in line: others wait.
        trace::wait(Stage::Lock, tokio::time::sleep(pause)).await;
        pause = (pause * 2).clamp(Duration::from_millis(1), MAX_LOCK_PAUSE);
        if let Some(range) = gave_way {
            let next = coord::Attempt::new(parts.clone(), id, age).prepare_for(range);
            // Or the next attempt would meet this one's locks.
            let resolved = tokio::time::timeout(LINE_UP, resolved);
            let line = wait_in_line(ctx, next, &mut waiting, deadline);
            let _ = tokio::join!(resolved, line);
        }
        // It holds nothing, so what came of it is known.
        if Instant::now() >= deadline {
            return reply;
        }
        if turn.is_none() {
            turn = Some(take_turn(ctx, deadline).await?);
        }
    }
}

const MAX_RECOVERIES: u64 = 64;

/// The transactions being recovered, at most [`MAX_RECOVERIES`]: one is
/// not recovered twice at once.
static RECOVERING: std::sync::Mutex<Vec<u128>> = std::sync::Mutex::new(Vec::new());

/// Recover transaction `holder` (anchor, id), whose lock was met at range
/// `met`, in the background (R-TXN-6). False if the recoveries running are
/// at their limit; true if it started, or one was already running.
fn spawn_recovery(ctx: &Arc<Ctx>, holder: (u32, u128), met: u32) -> bool {
    {
        let mut r = RECOVERING
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if r.contains(&holder.1) {
            return true;
        }
        if r.len() as u64 >= MAX_RECOVERIES {
            return false;
        }
        r.push(holder.1);
    }
    ctx.cross_recoveries.fetch_add(1, Ordering::Relaxed);
    let ctx = ctx.clone();
    tokio::spawn(async move {
        // Released however the recovery ends, a panic included.
        struct Done(u128);
        impl Drop for Done {
            fn drop(&mut self) {
                let mut r = RECOVERING
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                r.retain(|id| *id != self.0);
            }
        }
        let _done = Done(holder.1);
        recover(&ctx, holder, met).await;
    });
    true
}

async fn recover(ctx: &Arc<Ctx>, (anchor, id): (u32, u128), met: u32) {
    let deadline = Instant::now() + RESOLVE_TIMEOUT;
    let mut r = coord::Recovery::new(anchor, id, met);
    let mut next = r.start(now_ms());
    let mut set = tokio::task::JoinSet::new();
    loop {
        match next {
            coord::RecoveryNext::Send(steps) => {
                if steps
                    .iter()
                    .any(|(_, op)| matches!(op, CrossOp::Resolve { .. }))
                {
                    drop(send_in_background(ctx, steps));
                    return;
                }
                for (range, op) in steps {
                    set.spawn(send_cross(ctx.clone(), range, op, deadline));
                }
            }
            coord::RecoveryNext::Done => return,
            coord::RecoveryNext::Wait => {}
        }
        let Some(Ok((range, out))) = set.join_next().await else {
            return;
        };
        next = r.on_recover(range, out, now_ms());
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use super::*;
    use zeta_client::raw::Client;
    use zeta_core::{Record, ScanRequest, Txn, WriteOp, tuple};

    /// With as many transactions across ranges under way as a node
    /// coordinates, one more waits for its turn. If that does not come while
    /// half its time is left, it is refused, and nothing of it ran.
    // spec: R-TXN-6, R-LAT-2, R-API-5
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transaction_across_ranges_waits_for_its_turn() {
        let dir = std::env::temp_dir().join(format!("zeta-turns-{}", std::process::id()));
        let server = crate::Server::start(crate::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            data: dir.clone(),
            tick: Duration::from_millis(10),
            ranges: 2,
            ..crate::Config::default()
        })
        .await
        .unwrap();
        let ctx = server.ctx.clone();
        let c = Client::connect(server.addr).await.unwrap();
        // Each new keyspace goes to the range with the fewest.
        for ks in ["a", "b"] {
            c.create_keyspace(ks, &[]).await.unwrap();
        }
        assert_ne!(ctx.locate("a"), ctx.locate("b"));
        let txn = || Txn {
            conditions: vec![],
            ops: ["a", "b"]
                .map(|ks| WriteOp::Put {
                    keyspace: ks.into(),
                    pk: tuple![1u64],
                    value: vec![1],
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                })
                .into(),
        };
        let others = ctx.coordinating.acquire_many(MAX_COORDINATED as u32);
        let others = others.await.unwrap();
        let hasty = c.with_timeout(Duration::from_millis(400));
        let began = Instant::now();
        let late = hasty.txn(&txn()).await;
        assert!(matches!(late, Err(Error::Overloaded { .. })), "{late:?}");
        assert!(began.elapsed() >= Duration::from_millis(200));
        for ks in ["a", "b"] {
            assert!(c.get(ks, &tuple![1u64]).await.unwrap().is_none());
        }
        let patient = tokio::spawn({
            let (c, txn) = (c.clone(), txn());
            async move { c.txn(&txn).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!patient.is_finished());
        drop(others);
        let done = patient.await.unwrap().unwrap();
        assert!(matches!(done, TxnOutcome::Committed(_)), "{done:?}");
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A transaction that waits for a range without a leader does not keep
    /// its turn, so those between other ranges go on.
    // spec: R-HA-3, R-TXN-6
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transaction_that_waits_for_a_leader_gives_its_turn_back() {
        let dir = std::env::temp_dir().join(format!("zeta-leaderless-{}", std::process::id()));
        let ports = [(); 3].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let addrs = ports.map(|l| l.local_addr().unwrap());
        let start = |id: u64| {
            tokio::spawn(crate::Server::start(crate::Config {
                id,
                listen: addrs[id as usize - 1],
                peers: (1..).zip(addrs.map(|a| a.to_string())).collect(),
                data: dir.join(format!("n{id}")),
                tick: Duration::from_millis(10),
                ranges: 2,
                ..crate::Config::default()
            }))
        };
        // All at once: the founders wait for each other.
        let starting = [start(1), start(2), start(3)];
        let mut nodes = Vec::new();
        for node in starting {
            nodes.push(node.await.unwrap().unwrap());
        }
        // Alone, the first soon leads nothing, and no other node does.
        nodes.drain(1..).for_each(|n| n.kill());
        let server = nodes.remove(0);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!(0..3).any(|r| server.ctx.leads(r)));
        let ctx = server.ctx.clone();
        let delete = |ks: &str| WriteOp::Delete {
            keyspace: ks.into(),
            pk: tuple![1u64],
            cond: None,
        };
        let txn = Txn {
            conditions: vec![],
            ops: vec![delete("a"), delete("b")],
        };
        let parts = coord::split(&txn, |ks| if ks == "a" { 1 } else { 2 });
        let waits = tokio::spawn({
            let ctx = ctx.clone();
            async move { coordinate(&ctx, parts, Instant::now() + Duration::from_secs(2)).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waits.is_finished());
        assert_eq!(ctx.coordinating.available_permits(), MAX_COORDINATED);
        let r = waits.await.unwrap();
        assert!(matches!(r, Err(Error::Unavailable(_))), "{r:?}");
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Every kind of strong read that has waited for a lock goes on as of when
    /// it began to: with what the holder committed, and without what was
    /// written since, whatever else has expired by then.
    // spec: R-TXN-6, R-API-8, R-API-9, R-CONS-1, R-CONS-2
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_that_waited_goes_on_as_of_when_it_began() {
        use std::ops::Bound::Unbounded;
        let dir = std::env::temp_dir().join(format!("zeta-moment-{}", std::process::id()));
        let server = crate::Server::start(crate::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            data: dir.clone(),
            tick: Duration::from_millis(10),
            ranges: 1,
            ..crate::Config::default()
        })
        .await
        .unwrap();
        let ctx = server.ctx.clone();
        let c = Client::connect(server.addr).await.unwrap();
        let name = zeta_core::IndexDef {
            name: "name".into(),
            unique: true,
        };
        c.create_keyspace("k", &[name]).await.unwrap();
        let range = ctx.locate("k").unwrap();
        let put = |pk: u64, value: u8, ttl_ms: Option<u64>| WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![pk],
            value: vec![value],
            keys: Some(vec![zeta_core::IndexKey {
                index: "name".into(),
                key: tuple![pk],
            }]),
            cond: None,
            ttl_ms,
        };
        for pk in 1..=3 {
            c.write(&put(pk, 0, None)).await.unwrap();
        }
        // It expires while the reads wait.
        c.write(&put(4, 0, Some(300))).await.unwrap();
        let later = Instant::now() + Duration::from_secs(60);
        let hold = |op: WriteOp| {
            let id = new_txn_id(&ctx);
            let prepare = CrossOp::Prepare {
                id,
                anchor: range,
                age: now_ms(),
                part: Txn {
                    conditions: vec![],
                    ops: vec![op],
                },
                participants: vec![range],
            };
            let ctx = ctx.clone();
            async move {
                let r = run_step(&ctx, range, prepare, false, later).await.unwrap();
                let Reply::Cross(CrossOutcome::Prepared { ts, .. }) = r else {
                    panic!("{r:?}");
                };
                CrossOp::Resolve {
                    id,
                    commit: true,
                    at: now_ms(),
                    ts,
                }
            }
        };
        let page = |cursor| ScanRequest {
            keyspace: "k".into(),
            index: None,
            start: Unbounded,
            end: Unbounded,
            reverse: false,
            limit: 2,
            cursor,
        };
        let values = |rs: &[Record]| -> Vec<u8> { rs.iter().map(|r| r.value[0]).collect() };

        let release = hold(put(1, 1, None)).await;
        let get = tokio::spawn({
            let c = c.clone();
            async move { c.get("k", &tuple![1u64]).await.unwrap().unwrap() }
        });
        let get_by = tokio::spawn({
            let c = c.clone();
            async move { c.get_by("k", "name", &tuple![1u64]).await.unwrap().unwrap() }
        });
        let scan = tokio::spawn({
            let (c, first) = (c.clone(), page(None));
            async move { c.scan(&first).await.unwrap() }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!get.is_finished() && !get_by.is_finished() && !scan.is_finished());
        c.write(&put(2, 7, None)).await.unwrap();
        // The lock goes only once record 4 has expired: what goes on at the
        // timestamp of the scan's first page must not bring it back.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(c.get("k", &tuple![4u64]).await.unwrap().is_none());
        // Another came later, which only who begins again has to wait for.
        let next = hold(put(3, 3, None)).await;
        run_step(&ctx, range, release, false, later).await.unwrap();
        assert_eq!(values(&[get.await.unwrap(), get_by.await.unwrap()]), [1, 1]);
        assert!(!scan.is_finished(), "a record expired: it began again");
        run_step(&ctx, range, next, false, later).await.unwrap();
        let first = scan.await.unwrap();
        let rest = c.scan(&page(first.cursor.clone())).await.unwrap();
        assert_eq!(rest.ts, first.ts);
        let all = first.items.into_iter().chain(rest.items);
        let all: Vec<Record> = all.map(|i| i.record).collect();
        assert_eq!(values(&all), [1, 7, 3]);

        // Nothing expires now: it keeps to its moment.
        let release = hold(put(1, 2, None)).await;
        let scan = tokio::spawn({
            let (c, first) = (c.clone(), page(None));
            async move { c.scan(&first).await.unwrap() }
        });
        let delete = tokio::spawn({
            let c = c.clone();
            async move { c.delete_range("k", Unbounded, Unbounded).await.unwrap() }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        c.write(&put(2, 8, None)).await.unwrap();
        c.write(&put(5, 5, None)).await.unwrap();
        run_step(&ctx, range, release, false, later).await.unwrap();
        let first = scan.await.unwrap();
        let first: Vec<Record> = first.items.into_iter().map(|i| i.record).collect();
        assert_eq!(values(&first), [2, 7]);
        assert_eq!(delete.await.unwrap(), 3);
        let left = c.scan(&page(None)).await.unwrap().items;
        assert_eq!(left.len(), 1, "written after the delete began");
        assert!(ctx.lines.is_empty());
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Transactions that want the same records run one after another, each
    /// having given way at most once to who was there first, rather than
    /// trying again and again.
    // spec: R-TXN-6, R-API-5, R-HA-3
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transaction_that_gave_way_waits_in_line() {
        let dir = std::env::temp_dir().join(format!("zeta-line-{}", std::process::id()));
        let server = crate::Server::start(crate::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            data: dir.clone(),
            tick: Duration::from_millis(10),
            ranges: 2,
            ..crate::Config::default()
        })
        .await
        .unwrap();
        let ctx = server.ctx.clone();
        let c = Client::connect(server.addr).await.unwrap();
        for ks in ["a", "b"] {
            c.create_keyspace(ks, &[]).await.unwrap();
        }
        let add = |ks: &str| WriteOp::Add {
            keyspace: ks.into(),
            pk: tuple![1u64],
            delta: 1,
            min: None,
            max: None,
            cond: None,
            ttl_ms: None,
        };
        let txn = Txn {
            conditions: vec![],
            ops: vec![add("a"), add("b")],
        };
        let later = Instant::now() + Duration::from_secs(60);

        // An older transaction holds the record of `a`.
        let range = ctx.locate("a").unwrap();
        let id = new_txn_id(&ctx);
        let holds = CrossOp::Prepare {
            id,
            anchor: range,
            age: now_ms(),
            part: Txn {
                conditions: vec![],
                ops: vec![add("a")],
            },
            participants: vec![range],
        };
        let held = run_step(&ctx, range, holds, false, later).await.unwrap();
        let Reply::Cross(CrossOutcome::Prepared { ts, .. }) = held else {
            panic!("{held:?}");
        };
        let run = || {
            let (c, txn) = (c.clone(), txn.clone());
            tokio::spawn(async move { c.txn(&txn).await })
        };
        // One still in line at its deadline did nothing, and says so.
        let hasty = c.with_timeout(Duration::from_millis(100));
        assert_eq!(hasty.txn(&txn).await, Err(Error::Conflict));
        let before = ctx.gauges.cross_retries.load(Ordering::Relaxed);
        let waits = run();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waits.is_finished());
        let resolve = CrossOp::Resolve {
            id,
            commit: true,
            at: now_ms(),
            ts,
        };
        run_step(&ctx, range, resolve, false, later).await.unwrap();
        let done = waits.await.unwrap().unwrap();
        assert!(matches!(done, TxnOutcome::Committed(_)), "{done:?}");
        let retries = ctx.gauges.cross_retries.load(Ordering::Relaxed);
        assert_eq!(retries, before + 1);

        // Writes of one range wait in the same line, and reads wait for who
        // holds the lock when they come. It is handed on so fast that who
        // only looked now and then could miss every gap.
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let busy: Vec<_> = (0..20)
            .map(|_| {
                let (c, txn, stopped) = (c.clone(), txn.clone(), stopped.clone());
                tokio::spawn(async move {
                    let mut n = 0;
                    while !*stopped.borrow() {
                        c.txn(&txn).await.unwrap();
                        n += 1;
                    }
                    n
                })
            })
            .collect();
        for _ in 0..50 {
            c.get("a", &tuple![1u64]).await.unwrap().unwrap();
            c.write(&add("a")).await.unwrap();
        }
        stop.send(true).unwrap();
        let mut n = 0;
        for b in busy {
            n += b.await.unwrap();
        }

        // Many at once.
        let all: Vec<_> = (0..100).map(|_| run()).collect();
        for t in all {
            let done = t.await.unwrap().unwrap();
            assert!(matches!(done, TxnOutcome::Committed(_)), "{done:?}");
        }
        for (ks, n) in [("a", n + 152), ("b", n + 101)] {
            let r = c.get(ks, &tuple![1u64]).await.unwrap().unwrap();
            assert_eq!(zeta_core::decode_number(&r.value), Some(n));
        }
        assert!(ctx.lines.is_empty(), "nobody is left in line");

        // A node that no longer leads the range does not hear of the release:
        // the request goes on, to be sent to who does (R-HA-3).
        let id = new_txn_id(&ctx);
        let holds = CrossOp::Prepare {
            id,
            anchor: range,
            age: now_ms(),
            part: Txn {
                conditions: vec![],
                ops: vec![add("a")],
            },
            participants: vec![range],
        };
        run_step(&ctx, range, holds, false, later).await.unwrap();
        let read = ctx.dbs[range as usize].get("a", &tuple![1u64]);
        let Err(Error::Locked(lock)) = read else {
            panic!("{read:?}");
        };
        let me = Holder {
            age: now_ms(),
            id: new_txn_id(&ctx),
            anchor: range,
        };
        let mut waiting = None;
        let late = Instant::now() + Duration::from_secs(60);
        let mut waits = None;
        let mut gone = pin!(wait_gone(&ctx, range, lock.clone(), &mut waits, late));
        let mut turn = pin!(wait_turn(&ctx, range, lock, me, &mut waiting, late));
        let both = async {
            (&mut gone).await.unwrap();
            drop((&mut turn).await.unwrap());
        };
        let led = ctx.leaders[range as usize].load(Ordering::Acquire);
        let deposed = async {
            loop {
                ctx.leaders[range as usize].store(0, Ordering::Release);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            _ = both => {}
            _ = deposed => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(20)) => panic!("still in line"),
        }
        ctx.leaders[range as usize].store(led, Ordering::Release);
        let still = ctx.dbs[range as usize].get("a", &tuple![1u64]);
        assert!(matches!(still, Err(Error::Locked(_))), "not a release");
        assert!(ctx.lines.is_empty());
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }
}
