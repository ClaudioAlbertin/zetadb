//! Transactions, writes and strong reads: this node's side of the ordered
//! groups that run them (`zeta_replica::order`, R-TXN-6). It sends each group
//! its part, waits for all of their answers, and puts them together.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use tokio::sync::{SemaphorePermit, oneshot};
use zeta_core::coord::{self, Share};
use zeta_core::map::Map;
use zeta_core::{Error, Origin, Tuple, TxnOutcome};
use zeta_replica::intake;
use zeta_replica::order::{Answer, Body, Id, Limits, Message, Name, Names, Sent, key};

use crate::ctx::Ctx;
use crate::direct::InHand;
use crate::metrics::Refused;
use crate::net::PeerMsg;
use crate::queue::{Input, Turn, answer_all, submit};
use crate::request::Prepared;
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

type Shard = Mutex<Map<Id, Waiter>>;

/// Who waits for what the groups say.
enum Waiter {
    Task(Arc<Waiting>),
    /// Nobody: a connection has it ([`crate::direct`]).
    Connection(Box<InHand>),
}

impl Waiter {
    /// Have a task take over from the connection, and tell it this.
    fn give_to_task(&mut self, tell: impl FnOnce(&Waiting)) -> Option<Wake> {
        // Invariant: what a connection has is of one group (`send_direct`).
        let waiting = Arc::new(Waiting::new(1));
        tell(&waiting);
        match std::mem::replace(self, Waiter::Task(waiting.clone())) {
            Waiter::Connection(w) => Some(Wake::Told(w, waiting)),
            task => {
                *self = task;
                None
            }
        }
    }
}

/// What is left to do for a request that was told something. It may take a
/// while, so not while others wait.
enum Wake {
    Task(Waker),
    Answer(Box<InHand>, Message),
    Told(Box<InHand>, Arc<Waiting>),
}

impl Wake {
    fn wake(self) {
        match self {
            Wake::Task(w) => w.wake(),
            Wake::Answer(w, m) => w.answer(m),
            Wake::Told(w, waiting) => w.told(waiting),
        }
    }
}

/// What a transaction of a single group came to, and its commit timestamp, if
/// the group has said so.
fn decided(m: Answer) -> Option<(TxnOutcome, u64)> {
    match m {
        Answer::Yes { place, outcomes } => Some((TxnOutcome::Committed(outcomes), place.ts)),
        Answer::No { failed, .. } => Some((TxnOutcome::Aborted(failed), 0)),
        Answer::Never => None,
    }
}

/// Whether nothing is left to do for one of a single group after this.
fn is_last(m: &Message) -> bool {
    match m {
        Message::Answer { answer, .. } => !matches!(answer, Answer::Never),
        Message::Replied { .. } | Message::Overloaded { .. } => true,
        _ => false,
    }
}

/// What a message that [is the last](is_last) says.
pub(crate) fn outcome(ctx: &Ctx, m: Message) -> Result<(TxnOutcome, u64), Error> {
    let said = match m {
        Message::Answer { answer, .. } => decided(answer),
        Message::Replied { reply, ts, .. } => return reply.map(|o| (o, ts)),
        Message::Overloaded { .. } => return Err(ctx.gauges.refuse(Refused::Transactions, None)),
        _ => None,
    };
    said.ok_or_else(intake::unknown_outcome)
}

/// A request that waits for its groups.
pub(crate) struct Waiting {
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
    fn new(groups: usize) -> Waiting {
        Waiting {
            groups,
            look_at: AtomicU64::new(u64::MAX),
            told: Mutex::default(),
        }
    }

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

/// This node's requests that wait for ordered groups. By the whole ID: nonces
/// begin at 0 again when the node restarts, and an answer to one from before
/// may still come.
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

    fn shard(&self, id: Id) -> &Shard {
        &self.waiting[(id.nonce >> NODE_BITS) as usize % SHARDS]
    }

    /// Hand each message to the request it is for, if that still waits.
    pub(crate) fn tell(&self, all: Vec<Message>) {
        self.hand(all).for_each(Wake::wake);
    }

    /// The same from a replica's thread. Every request has what is for it at
    /// once, so that [`Clients::stop`] right after it takes no answer away.
    pub(crate) fn tell_from_outside(&self, all: Vec<Message>) {
        answer_all(self.hand(all).collect(), Wake::wake);
    }

    /// Returns those to wake.
    fn hand(&self, all: Vec<Message>) -> impl Iterator<Item = Wake> {
        all.into_iter().filter_map(|m| {
            let id = id_of(&m)?;
            // Invariant: no code panics while holding this lock.
            let mut shard = self.shard(id).lock().expect("order lock poisoned");
            match shard.get_mut(&id)? {
                Waiter::Task(w) => w.tell(m).map(Wake::Task),
                Waiter::Connection(_) if is_last(&m) => match shard.remove(&id) {
                    Some(Waiter::Connection(w)) => Some(Wake::Answer(w, m)),
                    _ => None,
                },
                w => w.give_to_task(|w| drop(w.tell(m))),
            }
        })
    }

    /// Nobody here is told anything any more: a thread of the node has ended.
    pub(crate) fn stop(&self) {
        // First, for those who register meanwhile.
        self.stopped.store(true, Ordering::SeqCst);
        for shard in &self.waiting {
            let mut shard = shard.lock().expect("order lock poisoned");
            shard.drain().for_each(|(_, w)| match w {
                Waiter::Task(w) => w.stop(),
                Waiter::Connection(w) => w.end(Err(intake::unknown_outcome())),
            });
        }
    }

    /// A new one, for a transaction that starts at `birth`.
    pub(crate) fn id(&self, birth: u64) -> Id {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        Id {
            birth,
            nonce: n << NODE_BITS | self.node,
        }
    }

    /// Send one that no task waits for to its group, which this node leads.
    pub(crate) fn send_direct(&self, ctx: &Ctx, w: Box<InHand>) {
        let (id, order) = (w.id(), w.order());
        let turn = order.turn.clone();
        // Invariant: `direct` gives back what is of several groups.
        let [group] = order.groups[..] else {
            panic!("sent past the task that waits for several groups");
        };
        let part = order.part(0, id);
        // Held until it is known whether it was sent: nobody gives it to a task
        // before, its answer finds it, and `stop` comes either before or after.
        // Invariant: no code panics while holding this lock.
        let mut shard = self.shard(id).lock().expect("order lock poisoned");
        let sent = match self.stopped.load(Ordering::SeqCst) {
            true => Err(Error::NotLeader { leader: None }),
            false => send(ctx, group, part, &turn),
        };
        match sent {
            Ok(()) => {
                shard.insert(id, Waiter::Connection(w));
            }
            Err(e) => {
                drop(shard);
                w.came_to(Err(e));
            }
        }
    }

    fn register(&self, birth: u64, groups: usize) -> Registered<'_> {
        let id = self.id(birth);
        let waiting = Arc::new(Waiting::new(groups));
        // Invariant: no code panics while holding this lock.
        let mut shard = self.shard(id).lock().expect("order lock poisoned");
        shard.insert(id, Waiter::Task(waiting.clone()));
        drop(shard);
        self.registered(id, waiting)
    }

    /// The end of a task for one that was given to it.
    pub(crate) fn registered(&self, id: Id, waiting: Arc<Waiting>) -> Registered<'_> {
        Registered {
            clients: self,
            id,
            waiting,
        }
    }
}

/// A request that was sent to its groups.
pub(crate) struct Before<'a> {
    pub(crate) me: Registered<'a>,
    /// Who led each of them just before ([`Ctx::led_by`]).
    pub(crate) by: Vec<(u64, u64)>,
}

pub(crate) struct Registered<'a> {
    clients: &'a Clients,
    id: Id,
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
        let shard = self.clients.shard(self.id);
        let mut shard = shard.lock().expect("order lock poisoned");
        shard.remove(&self.id);
    }
}

/// Tell those who wait when their time has come, and all of them once another
/// node leads some group. One timer for everybody: with one for each of them,
/// the runtime's threads mostly wait for each other to set theirs.
pub(crate) async fn watch(ctx: Arc<Ctx>) {
    let leaders = || (0..ctx.dbs.count()).map(|r| ctx.leader(r)).collect();
    let mut before: Vec<u64> = leaders();
    let mut late = Vec::new();
    loop {
        tokio::time::sleep(LOOK).await;
        let now: Vec<u64> = leaders();
        let moved = now != before;
        before = now;
        let at = Instant::now();
        let ms = at.duration_since(ctx.order.start).as_millis() as u64;
        for shard in &ctx.order.waiting {
            // Invariant: no code panics while holding this lock.
            let mut shard = shard.lock().expect("order lock poisoned");
            for w in shard.values_mut() {
                match w {
                    Waiter::Task(w) => {
                        if moved || w.look_at.load(Ordering::Relaxed) <= ms {
                            w.look();
                        }
                    }
                    Waiter::Connection(c) => {
                        if moved || c.order().look_at() <= at {
                            late.extend(w.give_to_task(Waiting::look));
                        }
                    }
                }
            }
        }
        late.drain(..).for_each(Wake::wake);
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
    turn.sent_away();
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
    /// Any of a keyspace.
    All(&'a str),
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
            Records::All(_) => None,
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

/// Run this, and return its commit timestamp too.
pub(crate) async fn run(
    ctx: &Ctx,
    p: Prepared,
    origin: Option<Origin>,
    deadline: Instant,
) -> Result<(TxnOutcome, u64), Error> {
    let groups: Vec<u32> = p.parts.iter().map(|p| p.group).collect();
    let first = first_led(ctx, &groups);
    let _held = intake::admit(ctx, first, p.bytes, ctx.since_epoch(deadline)).await?;
    // With more at once, the groups have so many that they refuse some, which
    // costs as much as running them.
    let place = match groups.len() {
        1 => None,
        _ => Some(take_turn(ctx, &groups, deadline).await?),
    };
    let order = Order::new(p, origin, deadline, Instant::now());
    order.run(ctx, place, None).await
}

/// The first of these that this node leads, or else the first.
fn first_led(ctx: &Ctx, groups: &[u32]) -> u32 {
    let first = groups.iter().copied().find(|r| ctx.leads(*r));
    first.unwrap_or(groups[0])
}

/// A transaction on its way to its groups.
pub(crate) struct Order {
    groups: Vec<u32>,
    shares: Arc<[Share]>,
    /// What each group gets.
    bodies: Vec<Arc<Body>>,
    origin: Option<Origin>,
    turn: Arc<Turn>,
    start: Instant,
}

impl Order {
    pub(crate) fn new(
        p: Prepared,
        origin: Option<Origin>,
        deadline: Instant,
        start: Instant,
    ) -> Order {
        let Prepared {
            parts, mut encoded, ..
        } = p;
        let bodies = |p: coord::Part| {
            // Here, not on the group's thread.
            Arc::new(match encoded.take() {
                Some(encoded) => Body::with(p.txn, encoded),
                None => {
                    let body = Body::from(p.txn);
                    body.encoded();
                    body
                }
            })
        };
        Order {
            groups: parts.iter().map(|p| p.group).collect(),
            shares: parts.iter().map(|p| p.share.clone()).collect(),
            bodies: parts.into_iter().map(bodies).collect(),
            origin,
            turn: Turn::new(deadline),
            start,
        }
    }

    /// It had to wait before it could be sent.
    pub(crate) fn start_now(&mut self) {
        self.start = Instant::now();
    }

    /// What its `i`th group gets.
    fn part(&self, i: usize, id: Id) -> Message {
        Message::Part {
            id,
            groups: self.groups.clone(),
            part: self.bodies[i].clone(),
            // The first one keeps the reply.
            origin: self.origin.filter(|_| i == 0).map(|origin| Sent {
                origin,
                shares: self.shares.clone(),
            }),
        }
    }

    /// When to look after it if no answer has come to the first copy.
    fn look_at(&self) -> Instant {
        (self.start + AGAIN).min(self.turn.deadline())
    }

    /// Where it spent its time. Running it is no stage of its own: the groups
    /// do that while they wait for each other.
    pub(crate) fn stages(&self, end: Instant) -> [(Stage, Instant, Duration); 2] {
        let (start, end) = (self.start, end.max(self.start));
        let taken = self.turn.taken().map_or(start, |t| t.clamp(start, end));
        [
            (Stage::Queue, start, taken - start),
            (Stage::Commit, taken, end - taken),
        ]
    }

    /// Run it. `sent` is what waits for it if it was sent already, once, to the
    /// one group it has, which this node led.
    pub(crate) async fn run(
        &self,
        ctx: &Ctx,
        place: Option<SemaphorePermit<'_>>,
        sent: Option<Before<'_>>,
    ) -> Result<(TxnOutcome, u64), Error> {
        let r = attempts(ctx, self, place, sent).await;
        for (stage, at, took) in self.stages(Instant::now()) {
            // How long another node had it in its queue is not known here.
            if !matches!(stage, Stage::Queue) || ctx.leads(first_led(ctx, &self.groups)) {
                trace::spent(stage, at, took);
            }
        }
        r
    }
}

async fn attempts(
    ctx: &Ctx,
    order: &Order,
    mut place: Option<SemaphorePermit<'_>>,
    mut sent: Option<Before<'_>>,
) -> Result<(TxnOutcome, u64), Error> {
    let Order {
        groups,
        shares,
        bodies,
        origin,
        turn,
        start,
    } = order;
    let deadline = turn.deadline();
    let leaders = || groups.iter().map(|g| ctx.led_by(*g)).collect::<Vec<_>>();
    let single = groups.len() == 1;
    let mut first = true;
    // Whether a copy that nobody has answered for may be in the log.
    let mut unsure = false;
    let mut pause = MIN_PAUSE;
    'attempt: loop {
        if !single && place.is_none() {
            place = Some(take_turn(ctx, groups, deadline).await?);
        }
        let before = sent.take();
        let new = before.is_none();
        let Before { me, by } = before.unwrap_or_else(|| Before {
            me: ctx.order.register(ctx.hlc.now(), groups.len()),
            by: leaders(),
        });
        let id = me.id;
        if new && ctx.order.stopped.load(Ordering::SeqCst) {
            return Err(match first {
                true => Error::NotLeader { leader: None },
                false => intake::unknown_outcome(),
            });
        }
        let part = |i: usize| order.part(i, id);
        for (i, g) in groups.iter().enumerate().filter(|_| new) {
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
            true => *start,
            false => Instant::now(),
        };
        first = false;
        let mut again = sent_at + AGAIN;
        let mut asked = by;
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
                    let moved = now != asked && now.iter().all(|(leader, _)| *leader != 0);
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
            for (group, body) in groups.iter().zip(bodies) {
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
        return Ok((coord::merge(&**shares, said), ts));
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
        Records::By(..) | Records::All(_) => reads.read_at(wall, None),
    }?;
    gate.held(ticket, now()).then_some(ts)
}

/// Wait until a strong read of `group` may read these records. Returns as of
/// which timestamp, which is `at` if there is one: an earlier read's, that this
/// one goes on with.
pub(crate) async fn read_ts(
    ctx: &Ctx,
    db: &zeta_core::Db,
    group: u32,
    records: Records<'_>,
    at: Option<u64>,
    deadline: Instant,
) -> Result<u64, Error> {
    // If the group is only about to get the shard, the timestamp could be from
    // before the last writes that it had in its former group (R-PART-8).
    let (Records::Of(ks, _) | Records::By(ks, ..) | Records::All(ks)) = records;
    if let Err(missing) = db.catalog().get(ks) {
        // A node without a replica never gets it: whoever asked has to go elsewhere.
        return Err(match ctx.leads(group) {
            true => missing,
            false => Error::NotLeader {
                leader: ctx.leader_addr(group),
            },
        });
    }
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
    use prost::Message as _;
    use std::collections::BTreeMap;
    use tokio::io::AsyncWriteExt as _;
    use zeta_client::raw::Client;
    use zeta_core::{Txn, WriteOp, tuple};

    fn answer(id: Id, from: u32) -> Message {
        Message::Answer {
            id,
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
        let me = clients.register(1, 2);
        clients.tell_from_outside(vec![answer(me.id, 1), answer(me.id, 0)]);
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
        let me = clients.register(1, 2);
        let id = me.id;
        assert!(now(&me).is_none());
        clients.tell(vec![answer(me.id, 0)]);
        assert!(now(&me).is_none());
        assert_eq!(me.said(), [0]);
        clients.tell((0..40).map(|_| Message::NotYet { id, from: 0 }).collect());
        // Again, as if it had been asked twice.
        clients.tell(vec![answer(me.id, 0), answer(me.id, 1)]);
        assert!(matches!(now(&me), Some(News::All(all)) if all.len() == 2));
        for _ in 0..MAX_OTHER {
            assert!(matches!(now(&me), Some(News::Other(_))));
        }
        assert!(now(&me).is_none());
        me.waiting.look();
        assert!(matches!(now(&me), Some(News::Look)));
        assert!(now(&me).is_none());
    }

    /// Nonces begin again when a node restarts, and what a group says of one from
    /// before the restart comes late.
    // spec: R-API-5, R-TXN-6
    #[test]
    fn an_answer_from_before_a_restart_is_for_nobody() {
        let before = Clients::new(1);
        let old = before.register(1, 1);
        let clients = Clients::new(1);
        let me = clients.register(2, 1);
        assert_eq!(old.id.nonce, me.id.nonce);
        clients.tell(vec![answer(old.id, 0)]);
        assert!(now(&me).is_none());
        clients.tell(vec![answer(me.id, 0)]);
        assert!(matches!(now(&me), Some(News::All(_))));
    }

    /// The first group knows the reply, and both refuse the copy, before the
    /// request gets to look.
    // spec: R-API-5, R-API-6
    #[test]
    fn a_reply_goes_before_what_the_groups_say_of_a_copy() {
        let clients = Clients::new(1);
        let me = clients.register(1, 2);
        let id = me.id;
        clients.tell(vec![answer(me.id, 0), answer(me.id, 1)]);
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
        // A shard can move just after a request seemed to be of one group.
        let here = |op| {
            let a = ctx.locate("a").unwrap();
            crate::direct::prepare_here(&ctx, a, op).unwrap().is_some()
        };
        assert!(!here(zeta_proto::pb::request::Op::Txn(
            zeta_proto::txn_to_pb(&txn())
        )));
        assert!(here(zeta_proto::write_op_to_pb(&txn().ops[0])));
        assert!(!here(zeta_proto::write_op_to_pb(&txn().ops[1])));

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
        let p = Prepared {
            parts: coord::split(txn, |ks| if ks == "a" { 1 } else { 2 }),
            encoded: None,
            bytes: 64,
            txn: true,
            longest_key: 0,
            longest_value: 0,
        };
        let waits = tokio::spawn({
            let ctx = ctx.clone();
            async move { run(&ctx, p, None, Instant::now() + Duration::from_secs(2)).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waits.is_finished());
        assert_eq!(ctx.coordinating.available_permits(), MAX_COORDINATED);
        let r = waits.await.unwrap();
        assert!(matches!(r, Err(Error::DeadlineExceeded)), "{r:?}");
        drop(server);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Several requests on one connection, each sent once: a client would send
    /// them again.
    struct Raw(tokio::net::TcpStream);

    impl Raw {
        /// Add 1 to a counter in each of these requests.
        async fn add(
            &mut self,
            ids: std::ops::Range<u64>,
            session: Option<u128>,
            timeout: Duration,
        ) {
            let mut buf = bytes::BytesMut::new();
            for id in ids {
                let op = WriteOp::Add {
                    keyspace: "k".into(),
                    pk: tuple![1u64],
                    delta: 1,
                    min: None,
                    max: None,
                    cond: None,
                    ttl_ms: None,
                };
                let req = zeta_proto::pb::Request {
                    timeout_ms: timeout.as_millis() as u32,
                    origin: session.map(|s| zeta_proto::pb::Origin {
                        session: zeta_proto::session_to_pb(s),
                        seq: id,
                    }),
                    op: Some(zeta_proto::write_op_to_pb(&op)),
                    ..Default::default()
                };
                zeta_proto::request_frame(&mut buf, id, true, req);
            }
            self.0.write_all(&buf).await.unwrap();
        }

        async fn register(&mut self, session: u128) {
            use zeta_proto::pb::{RegisterSessionRequest, Request, request::Op};
            let op = Op::RegisterSession(RegisterSessionRequest {
                session: zeta_proto::session_to_pb(session),
                keyspace: "k".into(),
            });
            let req = Request {
                timeout_ms: 5_000,
                op: Some(op),
                ..Default::default()
            };
            let mut buf = bytes::BytesMut::new();
            zeta_proto::request_frame(&mut buf, 0, true, req);
            self.0.write_all(&buf).await.unwrap();
            assert_eq!(self.answers(1).await[&0], None);
        }

        /// The errors that `n` answers have.
        async fn answers(&mut self, n: usize) -> BTreeMap<u64, Option<Error>> {
            use zeta_proto::pb::{Frame, frame::Body, response::Result as R};
            let mut all = BTreeMap::new();
            while all.len() < n {
                let next = crate::net::read_frame(&mut self.0, |_| 1 << 20);
                let next = tokio::time::timeout(Duration::from_secs(20), next).await;
                let next = Frame::decode(next.expect("no answer").unwrap()).unwrap();
                let Some(Body::Response(r)) = next.body else {
                    panic!("not a response: {next:?}");
                };
                let e = match r.result {
                    Some(R::Error(e)) => Some(zeta_proto::error_from_pb(e)),
                    _ => None,
                };
                assert!(all.insert(r.id, e).is_none(), "answered twice");
            }
            all
        }
    }

    /// How many requests tasks wait for, and how many connections hold.
    fn waiting(ctx: &Ctx) -> (usize, usize) {
        let (mut tasks, mut held) = (0, 0);
        for shard in &ctx.order.waiting {
            for w in shard.lock().unwrap().values() {
                match w {
                    Waiter::Task(_) => tasks += 1,
                    Waiter::Connection(_) => held += 1,
                }
            }
        }
        (tasks, held)
    }

    async fn until(what: &str, is: impl Fn() -> bool) {
        for _ in 0..2_000 {
            if is() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("{what}");
    }

    /// Writes that no task runs ([`crate::direct`]), of a group that loses its
    /// quorum: a task takes over from the connection. Each is answered once, by
    /// its deadline, and runs at most once, and nothing of it stays behind.
    // spec: R-API-3, R-API-5, R-HA-3
    #[tokio::test(flavor = "multi_thread")]
    async fn a_task_takes_over_when_a_connections_writes_get_stuck() {
        let dir = std::env::temp_dir().join(format!("zeta-direct-{}", std::process::id()));
        let addrs = [(); 3]
            .map(|()| std::net::SocketAddr::from(([127, 0, 0, 1], crate::ports::free_port())));
        let start = |id: u64| {
            tokio::spawn(crate::Server::start(crate::Config {
                id,
                listen: addrs[id as usize - 1],
                peers: (1..).zip(addrs.map(|a| a.to_string())).collect(),
                data: dir.join(id.to_string()),
                // Long enough to send some before it stops leading.
                tick: Duration::from_millis(100),
                groups: 1,
                ..crate::Config::default()
            }))
        };
        let mut nodes = BTreeMap::new();
        for (id, node) in [1, 2, 3].map(|id| (id, start(id))) {
            nodes.insert(id, node.await.unwrap().unwrap());
        }
        let seeds = addrs.map(|a| a.to_string());
        let c = Client::connect_cluster(&seeds).await.unwrap();
        c.create_keyspace("k", &[]).await.unwrap();
        c.put("k", tuple![2u64], [1]).await.unwrap();
        // The group prefers this one, so it stays.
        until("no settled leader", || {
            nodes.values().all(|n| n.leader_of(1) == 2)
        })
        .await;
        let leader = nodes.remove(&2).unwrap();
        let ctx = leader.ctx.clone();
        let mut raw = Raw(tokio::net::TcpStream::connect(leader.addr).await.unwrap());

        let session = 7;
        raw.register(session).await;
        nodes.into_values().for_each(|n| n.kill());
        // The others take a moment to end, and answer until then.
        let long = Duration::from_secs(20);
        let mut ran = 0;
        loop {
            raw.add(1000 + ran..1001 + ran, None, long).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            if waiting(&ctx) != (0, 0) {
                break;
            }
            assert!(raw.answers(1).await.values().all(Option::is_none));
            ran += 1;
        }

        // The node ends: nobody knows what comes of these.
        raw.add(0..7, None, long).await;
        until("not sent", || {
            let (tasks, held) = waiting(&ctx);
            tasks + held == 8 && held >= 7
        })
        .await;
        ctx.order.stop();
        let unknown = raw.answers(8).await;
        let is_unknown = |e: &Option<Error>| matches!(e, Some(Error::Unavailable(_)));
        assert!(unknown.values().all(is_unknown), "{unknown:?}");
        ctx.order.stopped.store(false, Ordering::SeqCst);

        // There is a quorum again after the deadline of some.
        let sent = Instant::now();
        raw.add(10..18, None, Duration::from_millis(300)).await;
        raw.add(20..28, None, long).await;
        raw.add(30..38, Some(session), long).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let other = start(1).await.unwrap().unwrap();
        let all = raw.answers(24).await;
        // None waits for its deadline once its group is led again.
        assert!(sent.elapsed() < long / 2, "{all:?}");
        assert!(all.range(10..18).all(|(_, e)| e.is_some()), "{all:?}");
        // The session tells what came of its writes.
        assert!(all.range(30..38).all(|(_, e)| e.is_none()), "{all:?}");
        let ran = ran + all.values().filter(|e| e.is_none()).count() as u64;
        let unsure = 8 + all.values().filter(|e| e.is_some()).count() as u64;
        let read = c.get("k", &tuple![1u64]).await.unwrap().unwrap();
        let count = zeta_core::decode_number(&read.value).unwrap() as u64;
        assert!((ran..=ran + unsure).contains(&count), "{count}: {all:?}");

        until("something stayed behind", || {
            waiting(&ctx) == (0, 0) && ctx.requests.load(Ordering::SeqCst) == 0
        })
        .await;
        assert_eq!(ctx.admission.bytes(), 0);

        // A write that this node sent to the leader, which goes away: it may
        // have run there.
        let (gone, left) = match leader.ctx.leads(1) {
            true => (leader, other),
            false => (other, leader),
        };
        let ctx = left.ctx.clone();
        until("no leader is known", || ctx.leader(1) == gone.ctx.cfg.id).await;
        let put = zeta_proto::write_op_to_pb(&WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![3u64],
            value: vec![1],
            keys: None,
            cond: None,
            ttl_ms: None,
        });
        let mut gone = Some(gone);
        let mut errors = Vec::new();
        for _ in 0..500 {
            let p = crate::request::prepare(&ctx, 1, put.clone()).unwrap();
            let now = Instant::now();
            let order = Order::new(p, None, now + Duration::from_millis(500), now);
            match order.run(&ctx, None, None).await {
                // It takes a moment to end, and answers until then.
                Ok(_) => gone.take().into_iter().for_each(crate::Server::kill),
                Err(e) if gone.is_none() => errors.push(Some(e)),
                Err(_) => {}
            }
            if errors.iter().any(is_unknown) || errors.len() == 5 {
                break;
            }
        }
        assert!(errors.iter().any(is_unknown), "{errors:?}");
        left.stop().await;
        let _ = std::fs::remove_dir_all(dir);
    }
}
