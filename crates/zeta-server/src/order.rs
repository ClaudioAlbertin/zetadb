//! Transactions, writes and strong reads: this node's side of the ordered
//! groups that run them (`zeta_replica::order`, R-TXN-6). It sends each group
//! its part, waits for all of their answers, and puts them together.

use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use foldhash::fast::FixedState;
use tokio::sync::{SemaphorePermit, oneshot};
use zeta_core::coord::{self, Share};
use zeta_core::{Error, Origin, Tuple, TxnOutcome};
use zeta_replica::intake;
use zeta_replica::order::{Answer, Body, Id, Limits, Message, Name, Names, Sent, key};

use crate::ctx::Ctx;
use crate::metrics::Refused;
use crate::net::PeerMsg;
use crate::queue::{Input, Turn, answer_all, submit};
use crate::trace::{self, Stage};

/// A tick is 100 ms here, so outcomes are logged ten times a second.
pub(crate) const LIMITS: Limits = Limits {
    waiting: 4096,
    early: 4096,
    remembered: 1 << 20,
    batch: 1 << 14,
    kept: 16 << 20,
    unstored: 2048,
    ask_ms: 100,
    refuse_ms: 1_000,
    close_ms: 1_000,
    reserve_ms: 500,
    remember_ms: 10_000,
};

/// The low bits of a transaction's nonce: the node whose client sent it.
const NODE_BITS: u32 = zeta_core::SLOT_BITS;

/// Who a message to a client is for.
pub(crate) fn node_of(m: &Message) -> Option<u64> {
    id_of(m).map(|id| id.nonce & ((1 << NODE_BITS) - 1))
}

fn id_of(m: &Message) -> Option<Id> {
    match m {
        Message::Answer { id, .. }
        | Message::Replied { id, .. }
        | Message::Overloaded { id }
        | Message::NotYet { id, .. } => Some(*id),
        _ => None,
    }
}

const SHARDS: usize = 64;

type Shard = Mutex<HashMap<u64, Arc<Waiting>, FixedState>>;

/// A request that waits for its groups.
struct Waiting {
    /// How many there are.
    groups: usize,
    /// When it has something to do unless they have answered, in milliseconds
    /// since [`Clients::start`].
    look_at: AtomicU64,
    told: Mutex<Told>,
}

/// What a request has been told and has not seen yet.
#[derive(Default)]
struct Told {
    /// What its groups said so far.
    said: Vec<(u32, Answer)>,
    other: VecDeque<Message>,
    /// Its time has come, or a group has another leader ([`watch`]).
    look: bool,
    /// The node has stopped: it will hear nothing more.
    stopped: bool,
    /// The request, if it waits for any of this.
    asleep: Option<Waker>,
}

/// What wakes a request.
enum News {
    /// All of its groups have answered.
    All(Vec<(u32, Answer)>),
    Other(Message),
    Look,
    Stopped,
}

/// The most that is kept for a request. It is sent the rest again.
const MAX_OTHER: usize = 32;

impl Waiting {
    fn told(&self) -> MutexGuard<'_, Told> {
        // Invariant: no code panics while holding this lock.
        self.told.lock().expect("told lock poisoned")
    }

    /// Keep it for the request, and return that if it is to be woken.
    fn tell(&self, m: Message) -> Option<Waker> {
        let mut told = self.told();
        match m {
            Message::Answer { from, answer, .. } => {
                match told.said.iter_mut().find(|(g, _)| *g == from) {
                    Some((_, said)) => *said = answer,
                    None => told.said.push((from, answer)),
                }
                if told.said.len() < self.groups {
                    return None;
                }
            }
            // Nothing else counts then.
            m @ Message::Replied { .. } => told.other.push_front(m),
            m if told.other.len() < MAX_OTHER => told.other.push_back(m),
            _ => {}
        }
        told.asleep.take()
    }

    fn look(&self) {
        let mut told = self.told();
        told.look = true;
        let asleep = told.asleep.take();
        drop(told);
        asleep.into_iter().for_each(Waker::wake);
    }

    fn stop(&self) {
        let mut told = self.told();
        told.stopped = true;
        let asleep = told.asleep.take();
        drop(told);
        asleep.into_iter().for_each(Waker::wake);
    }

    /// Wait for the next news. A reply goes before the answers: its groups may
    /// all say of a copy that it did not happen.
    async fn news(&self) -> News {
        poll_fn(|cx| {
            let mut told = self.told();
            let replied = matches!(told.other.front(), Some(Message::Replied { .. }));
            if told.said.len() == self.groups && !replied {
                return Poll::Ready(News::All(std::mem::take(&mut told.said)));
            }
            if let Some(m) = told.other.pop_front() {
                return Poll::Ready(News::Other(m));
            }
            if told.stopped {
                return Poll::Ready(News::Stopped);
            }
            if std::mem::take(&mut told.look) {
                return Poll::Ready(News::Look);
            }
            match &mut told.asleep {
                Some(w) => w.clone_from(cx.waker()),
                none => *none = Some(cx.waker().clone()),
            }
            Poll::Pending
        })
        .await
    }
}

/// This node's requests that wait for ordered groups, by nonce.
pub(crate) struct Clients {
    pub(crate) node: u64,
    next: AtomicU64,
    waiting: Vec<Shard>,
    start: Instant,
    /// One of the node's threads has ended.
    pub(crate) stopped: AtomicBool,
}

impl Clients {
    pub(crate) fn new(node: u64) -> Clients {
        Clients {
            node,
            next: AtomicU64::new(0),
            waiting: (0..SHARDS).map(|_| Default::default()).collect(),
            start: Instant::now(),
            stopped: AtomicBool::new(false),
        }
    }

    fn shard(&self, nonce: u64) -> &Shard {
        &self.waiting[(nonce >> NODE_BITS) as usize % SHARDS]
    }

    /// Hand each message to the request it is for, if that still waits.
    pub(crate) fn tell(&self, all: Vec<Message>) {
        self.hand(all).for_each(Waker::wake);
    }

    /// The same from a replica's thread. Every request has what is for it at
    /// once, so that [`Clients::stop`] right after it takes no answer away.
    pub(crate) fn tell_from_outside(&self, all: Vec<Message>) {
        answer_all(self.hand(all).collect(), Waker::wake);
    }

    /// Returns those to wake.
    fn hand(&self, all: Vec<Message>) -> impl Iterator<Item = Waker> {
        all.into_iter().filter_map(|m| {
            let nonce = id_of(&m)?.nonce;
            // Invariant: no code panics while holding this lock.
            let shard = self.shard(nonce).lock().expect("order lock poisoned");
            shard.get(&nonce)?.tell(m)
        })
    }

    /// Nobody here is told anything any more: a thread of the node has ended.
    pub(crate) fn stop(&self) {
        // First, for those who register meanwhile.
        self.stopped.store(true, Ordering::SeqCst);
        for shard in &self.waiting {
            let mut shard = shard.lock().expect("order lock poisoned");
            shard.drain().for_each(|(_, w)| w.stop());
        }
    }

    fn register(&self, groups: usize) -> Registered<'_> {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let nonce = n << NODE_BITS | self.node;
        let waiting = Arc::new(Waiting {
            groups,
            look_at: AtomicU64::new(u64::MAX),
            told: Mutex::default(),
        });
        let mut shard = self.shard(nonce).lock().expect("order lock poisoned");
        shard.insert(nonce, waiting.clone());
        Registered {
            clients: self,
            nonce,
            waiting,
        }
    }
}

struct Registered<'a> {
    clients: &'a Clients,
    nonce: u64,
    waiting: Arc<Waiting>,
}

impl Registered<'_> {
    /// Be told to look at `t`, a little late.
    fn look_at(&self, t: Instant) {
        let ms = t.saturating_duration_since(self.clients.start).as_millis() as u64 + 1;
        self.waiting.look_at.store(ms, Ordering::Relaxed);
    }

    /// The groups that have answered so far.
    fn said(&self) -> Vec<u32> {
        self.waiting.told().said.iter().map(|(g, _)| *g).collect()
    }
}

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        let shard = self.clients.shard(self.nonce);
        let mut shard = shard.lock().expect("order lock poisoned");
        shard.remove(&self.nonce);
    }
}

/// Tell those who wait when their time has come, and all of them once another
/// node leads some group. One timer for everybody: with one for each of them,
/// the runtime's threads mostly wait for each other to set theirs.
pub(crate) async fn watch(ctx: Arc<Ctx>) {
    let leaders = || (0..ctx.dbs.count()).map(|r| ctx.leader(r)).collect();
    let mut before: Vec<u64> = leaders();
    loop {
        tokio::time::sleep(LOOK).await;
        let now: Vec<u64> = leaders();
        let moved = now != before;
        before = now;
        let ms = ctx.order.start.elapsed().as_millis() as u64;
        for shard in &ctx.order.waiting {
            // Invariant: no code panics while holding this lock.
            let shard = shard.lock().expect("order lock poisoned");
            let due = |w: &&Arc<Waiting>| moved || w.look_at.load(Ordering::Relaxed) <= ms;
            shard.values().filter(due).for_each(|w| w.look());
        }
    }
}

/// Send it to whoever leads the group. It may get lost on its way. An error
/// says that it is not even that far.
fn send(ctx: &Ctx, group: u32, m: Message, turn: &Arc<Turn>) -> Result<(), Error> {
    let node = ctx.leader(group);
    if node == ctx.cfg.id {
        let sent = ctx.input.try_send(Input::Part(group, m, turn.clone()));
        return sent.map_err(|e| match e {
            TrySendError::Full(_) => ctx.gauges.refuse(Refused::Queue, None),
            TrySendError::Disconnected(_) => Error::NotLeader { leader: None },
        });
    }
    let Some(p) = ctx.peer(node) else {
        return Err(Error::NotLeader { leader: None });
    };
    p.send(PeerMsg::Part(group, m, turn.deadline()));
    Ok(())
}

/// How long to wait before a transaction that did not happen is tried again:
/// longer each time.
const MIN_PAUSE: Duration = Duration::from_millis(1);
const MAX_PAUSE: Duration = Duration::from_millis(50);
/// How long before a part is sent again.
const AGAIN: Duration = Duration::from_millis(500);
/// How long to wait for a group to begin, or for its new leader.
const NOT_YET: Duration = Duration::from_millis(20);
/// How often to look whether another node leads now ([`watch`]). The one before
/// tells nobody what it dropped.
const LOOK: Duration = Duration::from_millis(20);

/// What a strong read is of.
#[derive(Clone, Copy)]
pub(crate) enum Records<'a> {
    /// These of a keyspace.
    Of(&'a str, &'a [Tuple]),
    /// The one that a unique index has under a key.
    By(&'a str, &'a str, &'a Tuple),
    /// Any.
    All,
}

impl Records<'_> {
    fn names(self) -> Option<Names> {
        let name = |keyspace: &str, index: Option<&str>, key: &Tuple| Name {
            keyspace: keyspace.into(),
            index: index.map(Into::into),
            key: key.clone(),
        };
        match self {
            Records::Of(ks, keys) => Some(keys.iter().map(|k| name(ks, None, k)).collect()),
            Records::By(ks, index, k) => Some([name(ks, Some(index), k)].into()),
            Records::All => None,
        }
    }
}

/// Transactions across groups a node coordinates at once; the others wait
/// their turn, before they are sent anywhere. With fewer, a node whose commits
/// are slow has nothing to do while they wait (E-0302).
pub(crate) const MAX_COORDINATED: usize = 1024;

/// Wait for a turn to coordinate. One that does not come in half the time
/// left is refused, so that whoever gets one has the time to use it. Who waits
/// for a group without a leader has no turn meanwhile: the others go on
/// (R-HA-3).
async fn take_turn<'a>(
    ctx: &'a Ctx,
    groups: &[u32],
    deadline: Instant,
) -> Result<SemaphorePermit<'a>, Error> {
    let led = || groups.iter().all(|g| ctx.leader(*g) != 0);
    loop {
        while !led() {
            if Instant::now() + LOOK >= deadline {
                return Err(Error::DeadlineExceeded);
            }
            trace::wait(Stage::Commit, tokio::time::sleep(LOOK)).await;
        }
        let turn = match ctx.coordinating.try_acquire() {
            Ok(turn) => turn,
            Err(_) => {
                let start = Instant::now();
                let most = deadline.saturating_duration_since(start) / 2;
                let turn = tokio::time::timeout(most, ctx.coordinating.acquire()).await;
                trace::spent(Stage::Pacing, start, start.elapsed());
                match turn {
                    Ok(Ok(turn)) => turn,
                    _ => return Err(ctx.gauges.refuse(Refused::Transactions, None)),
                }
            }
        };
        if led() {
            return Ok(turn);
        }
    }
}

/// Run a transaction of these parts, of `bytes`, and return its commit
/// timestamp too.
pub(crate) async fn run(
    ctx: &Ctx,
    parts: Vec<coord::Part>,
    origin: Option<Origin>,
    bytes: usize,
    deadline: Instant,
) -> Result<(TxnOutcome, u64), Error> {
    let groups: Vec<u32> = parts.iter().map(|p| p.group).collect();
    let first = groups.iter().copied().find(|r| ctx.leads(*r));
    let first = first.unwrap_or(groups[0]);
    let _held = intake::admit(ctx, first, bytes, ctx.since_epoch(deadline)).await?;
    // With more at once, the groups have so many that they refuse some, which
    // costs as much as running them.
    let place = match parts.len() {
        1 => None,
        _ => Some(take_turn(ctx, &groups, deadline).await?),
    };
    let start = Instant::now();
    let turn = Turn::new(deadline);
    let r = attempts(ctx, groups, parts, origin, &turn, place, start).await;
    let end = Instant::now();
    // Running it is no stage of its own: the groups do that while they wait
    // for each other.
    let taken = turn.taken().map_or(start, |t| t.clamp(start, end));
    if ctx.leads(first) {
        trace::spent(Stage::Queue, start, taken - start);
    }
    trace::spent(Stage::Commit, taken, end - taken);
    r
}

async fn attempts(
    ctx: &Ctx,
    groups: Vec<u32>,
    parts: Vec<coord::Part>,
    origin: Option<Origin>,
    turn: &Arc<Turn>,
    mut place: Option<SemaphorePermit<'_>>,
    start: Instant,
) -> Result<(TxnOutcome, u64), Error> {
    let deadline = turn.deadline();
    let shares: Arc<[Share]> = parts.iter().map(|p| p.share.clone()).collect();
    // The first one keeps the reply.
    let sent = origin.map(|origin| Sent {
        origin,
        shares: shares.clone(),
    });
    let bodies = parts.into_iter().map(|p| {
        let body = Body::from(p.txn);
        // Here, not on the group's thread.
        body.encoded();
        Arc::new(body)
    });
    let bodies: Vec<Arc<Body>> = bodies.collect();
    let single = groups.len() == 1;
    let mut first = true;
    // Whether a copy that nobody has answered for may be in the log.
    let mut unsure = false;
    let mut pause = MIN_PAUSE;
    'attempt: loop {
        if !single && place.is_none() {
            place = Some(take_turn(ctx, &groups, deadline).await?);
        }
        let me = ctx.order.register(groups.len());
        if ctx.order.stopped.load(Ordering::SeqCst) {
            return Err(match first {
                true => Error::NotLeader { leader: None },
                false => intake::unknown_outcome(),
            });
        }
        let id = Id {
            birth: ctx.hlc.now(),
            nonce: me.nonce,
        };
        let part = |i: usize| Message::Part {
            id,
            groups: groups.clone(),
            part: bodies[i].clone(),
            origin: sent.clone().filter(|_| i == 0),
        };
        for (i, g) in groups.iter().enumerate() {
            // One of several is sent again.
            if let Err(e) = send(ctx, *g, part(i), turn)
                && single
            {
                if first {
                    return Err(e);
                }
                // It is as if this attempt had not been made.
                if Instant::now() + NOT_YET >= deadline {
                    return Err(match unsure {
                        true => intake::unknown_outcome(),
                        false => Error::DeadlineExceeded,
                    });
                }
                tokio::time::sleep(NOT_YET).await;
                continue 'attempt;
            }
        }
        let sent_at = match first {
            true => start,
            false => Instant::now(),
        };
        first = false;
        let mut again = sent_at + AGAIN;
        let leaders = || groups.iter().map(|g| ctx.leader(*g)).collect::<Vec<_>>();
        let mut asked = leaders();
        let mut said = loop {
            me.look_at(again.min(deadline));
            match me.waiting.news().await {
                News::Look if Instant::now() >= deadline => {
                    let said = me.said();
                    if let Some(g) = groups.iter().find(|g| !said.contains(g)) {
                        trace::unanswered(*g);
                    }
                    return Err(match single && turn.give_up() {
                        true => Error::DeadlineExceeded,
                        false => intake::unknown_outcome(),
                    });
                }
                News::Look => {
                    let now = leaders();
                    if single && origin.is_none() && now != asked {
                        // It may be in the log or not, and nobody will say.
                        return Err(intake::unknown_outcome());
                    }
                    let moved = now != asked && !now.contains(&0);
                    if !moved && Instant::now() < again {
                        continue;
                    }
                    asked = now;
                    unsure = true;
                    again = Instant::now() + AGAIN;
                    if !single {
                        // A node may be gone. Those between other groups need
                        // not wait until that is noticed (R-HA-3).
                        place = None;
                        let said = me.said();
                        let missing = groups.iter().enumerate();
                        for (i, g) in missing.filter(|(_, g)| !said.contains(g)) {
                            let _ = send(ctx, *g, part(i), turn);
                        }
                    } else if origin.is_some() {
                        // The session keeps it from running twice.
                        continue 'attempt;
                    }
                }
                News::All(all) => break all,
                News::Other(Message::Replied { reply, ts, .. }) => {
                    return match reply {
                        // An earlier copy may have run before the session
                        // went. Who hears that it did not would send it again.
                        Err(Error::SessionExpired) if unsure => Err(intake::unknown_outcome()),
                        reply => reply.map(|o| (o, ts)),
                    };
                }
                News::Other(Message::Overloaded { .. }) => {
                    return Err(ctx.gauges.refuse(Refused::Transactions, None));
                }
                News::Other(Message::NotYet { from, .. }) => {
                    if Instant::now() + NOT_YET >= deadline {
                        return Err(match unsure || !me.said().is_empty() {
                            true => intake::unknown_outcome(),
                            false => Error::DeadlineExceeded,
                        });
                    }
                    tokio::time::sleep(NOT_YET).await;
                    if single {
                        continue 'attempt;
                    }
                    if let Some(i) = groups.iter().position(|g| *g == from) {
                        let _ = send(ctx, from, part(i), turn);
                    }
                }
                // The node is stopping.
                News::Stopped => return Err(intake::unknown_outcome()),
                News::Other(_) => {}
            }
        };
        // One place, if it has one in every group.
        let mut places = said.iter().map(|(_, a)| match a {
            Answer::Yes { place, .. } | Answer::No { place, .. } => Some(*place),
            Answer::Never => None,
        });
        let at = places.next().flatten();
        let Some(at) = at.filter(|_| places.all(|p| p == at)) else {
            // It did nothing, and not for its own conditions: a group has too
            // much to do, or none leads it.
            unsure = false;
            if Instant::now() + pause >= deadline {
                return Err(Error::DeadlineExceeded);
            }
            // Or a shard went to another group: to be split anew.
            for (group, body) in groups.iter().zip(&bodies) {
                let there = |k: &&str| ctx.locate(k).is_some_and(|g| g != *group);
                if let Some(k) = body.keyspaces().find(there) {
                    return Err(Error::KeyspaceNotFound(k.to_string()));
                }
            }
            ctx.gauges.cross_retries.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(MAX_PAUSE);
            continue;
        };
        let failed = said.iter().any(|(_, a)| matches!(a, Answer::No { .. }));
        let ts = if failed { 0 } else { at.ts };
        said.sort_by_key(|(from, _)| groups.iter().position(|g| g == from));
        let mut said = said.into_iter().map(|(_, a)| match a {
            Answer::Yes { outcomes, .. } => Ok(outcomes),
            Answer::No { failed, .. } => Err(failed),
            Answer::Never => Err(Vec::new()),
        });
        if single && let Some(said) = said.next() {
            let outcome = said.map_or_else(TxnOutcome::Aborted, TxnOutcome::Committed);
            return Ok((outcome, ts));
        }
        return Ok((coord::merge(&*shares, said), ts));
    }
}

/// The same without asking the group's thread, if that is not needed.
fn read_aside(ctx: &Ctx, group: u32, records: Records<'_>) -> Option<u64> {
    let reads = ctx.status[group as usize].order_reads.get()?;
    let gate = ctx.dbs.gate(group);
    let now = || Instant::now().duration_since(ctx.epoch).as_nanos() as u64;
    // It leads for all of this, so nobody else has answered a client.
    let ticket = gate.open(now())?;
    let wall = zeta_core::hlc::millis(ctx.hlc.wall());
    let ts = match records {
        Records::Of(ks, [k]) => reads.read_at(wall, Some(&[key(ks, None, k)])),
        Records::Of(ks, all) => {
            let all: Vec<u64> = all.iter().map(|k| key(ks, None, k)).collect();
            reads.read_at(wall, Some(&all))
        }
        Records::By(..) | Records::All => reads.read_at(wall, None),
    }?;
    gate.held(ticket, now()).then_some(ts)
}

/// Wait until a strong read of `group` may read these records. Returns as of
/// which timestamp, which is `at` if there is one: an earlier read's, that this
/// one goes on with.
pub(crate) async fn read_ts(
    ctx: &Ctx,
    group: u32,
    records: Records<'_>,
    at: Option<u64>,
    deadline: Instant,
) -> Result<u64, Error> {
    if at.is_none()
        && let Some(ts) = read_aside(ctx, group, records)
    {
        return Ok(ts);
    }
    let (tx, rx) = oneshot::channel();
    let start = Instant::now();
    submit(ctx, Input::OrderRead(group, records.names(), at, tx))?;
    let read = tokio::time::timeout_at(deadline.into(), rx).await;
    trace::spent(Stage::Order, start, start.elapsed());
    match read {
        Ok(Ok(r)) => r,
        Ok(Err(_)) => Err(crate::unavailable("replica dropped the request")),
        Err(_) => Err(Error::DeadlineExceeded),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_client::raw::Client;
    use zeta_core::{Txn, WriteOp, tuple};

    fn answer(nonce: u64, from: u32) -> Message {
        Message::Answer {
            id: Id { birth: 1, nonce },
            from,
            answer: Answer::Never,
        }
    }

    fn now(me: &Registered<'_>) -> Option<News> {
        let mut cx = std::task::Context::from_waker(Waker::noop());
        match std::pin::pin!(me.waiting.news()).poll(&mut cx) {
            Poll::Ready(news) => Some(news),
            Poll::Pending => None,
        }
    }

    // spec: R-API-5
    #[test]
    fn a_node_that_stops_takes_no_answer_away() {
        let clients = Clients::new(1);
        let me = clients.register(2);
        clients.tell_from_outside(vec![answer(me.nonce, 1), answer(me.nonce, 0)]);
        clients.stop();
        let Some(News::All(all)) = now(&me) else {
            panic!("the answers are gone");
        };
        assert_eq!(all.into_iter().map(|(g, _)| g).collect::<Vec<_>>(), [1, 0]);
        assert!(matches!(now(&me), Some(News::Stopped)));
    }

    // spec: R-API-5
    #[test]
    fn no_answer_is_lost_among_much_else() {
        let clients = Clients::new(1);
        let me = clients.register(2);
        let id = Id {
            birth: 1,
            nonce: me.nonce,
        };
        assert!(now(&me).is_none());
        clients.tell(vec![answer(me.nonce, 0)]);
        assert!(now(&me).is_none());
        assert_eq!(me.said(), [0]);
        clients.tell((0..40).map(|_| Message::NotYet { id, from: 0 }).collect());
        // Again, as if it had been asked twice.
        clients.tell(vec![answer(me.nonce, 0), answer(me.nonce, 1)]);
        assert!(matches!(now(&me), Some(News::All(all)) if all.len() == 2));
        for _ in 0..MAX_OTHER {
            assert!(matches!(now(&me), Some(News::Other(_))));
        }
        assert!(now(&me).is_none());
        me.waiting.look();
        assert!(matches!(now(&me), Some(News::Look)));
        assert!(now(&me).is_none());
    }

    /// The first group knows the reply, and both refuse the copy, before the
    /// request gets to look.
    // spec: R-API-5, R-API-6
    #[test]
    fn a_reply_goes_before_what_the_groups_say_of_a_copy() {
        let clients = Clients::new(1);
        let me = clients.register(2);
        let id = Id {
            birth: 1,
            nonce: me.nonce,
        };
        clients.tell(vec![answer(me.nonce, 0), answer(me.nonce, 1)]);
        let not_yet = |_| Message::NotYet { id, from: 0 };
        clients.tell((0..MAX_OTHER).map(not_yet).collect());
        let reply = Ok(TxnOutcome::Committed(Vec::new()));
        clients.tell(vec![Message::Replied { id, reply, ts: 7 }]);
        let news = now(&me);
        assert!(matches!(
            news,
            Some(News::Other(Message::Replied { ts: 7, .. }))
        ));
        assert!(matches!(now(&me), Some(News::All(_))));
    }

    /// With as many transactions across groups under way as a node
    /// coordinates, one more waits for its turn. If that does not come while
    /// half its time is left, it is refused, and nothing of it ran.
    // spec: R-TXN-6, R-LAT-2, R-API-5
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transaction_across_groups_waits_for_its_turn() {
        let dir = std::env::temp_dir().join(format!("zeta-turns-{}", std::process::id()));
        let server = crate::Server::start(crate::Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            data: dir.clone(),
            tick: Duration::from_millis(10),
            groups: 2,
            ..crate::Config::default()
        })
        .await
        .unwrap();
        let ctx = server.ctx.clone();
        let c = Client::connect(server.addr).await.unwrap();
        // Each new keyspace goes to the group with the fewest.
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

    /// A transaction that waits for a group without a leader does not keep
    /// its turn, so those between other groups go on.
    // spec: R-HA-3, R-TXN-6
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transaction_that_waits_for_a_leader_gives_its_turn_back() {
        let dir = std::env::temp_dir().join(format!("zeta-leaderless-{}", std::process::id()));
        let addrs = [(); 3]
            .map(|()| std::net::SocketAddr::from(([127, 0, 0, 1], crate::ports::free_port())));
        let start = |id: u64| {
            tokio::spawn(crate::Server::start(crate::Config {
                id,
                listen: addrs[id as usize - 1],
                peers: (1..).zip(addrs.map(|a| a.to_string())).collect(),
                data: dir.join(format!("n{id}")),
                tick: Duration::from_millis(10),
                groups: 2,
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
        let parts = coord::split(txn, |ks| if ks == "a" { 1 } else { 2 });
        let waits = tokio::spawn({
            let ctx = ctx.clone();
            async move {
                run(
                    &ctx,
                    parts,
                    None,
                    64,
                    Instant::now() + Duration::from_secs(2),
                )
                .await
            }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waits.is_finished());
        assert_eq!(ctx.coordinating.available_permits(), MAX_COORDINATED);
        let r = waits.await.unwrap();
        assert!(matches!(r, Err(Error::DeadlineExceeded)), "{r:?}");
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }
}
