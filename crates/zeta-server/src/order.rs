//! Transactions, writes and strong reads: this node's side of the ordered
//! groups that run them (`zeta_replica::order`, R-TXN-6). It sends each group
//! its part, waits for all of their answers, and puts them together.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use tokio::sync::{SemaphorePermit, mpsc, oneshot};
use zeta_core::{Error, Origin, TxnOutcome, coord};
use zeta_replica::intake;
use zeta_replica::order::{Answer, Body, Id, Limits, Message, Names, Sent};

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

type Shard = Mutex<HashMap<u64, Arc<Waiting>>>;

/// A request that waits for its groups.
struct Waiting {
    /// How many there are.
    groups: usize,
    /// What they said.
    said: Mutex<BTreeMap<u32, Answer>>,
    /// When it has something to do unless they have, in milliseconds since
    /// [`Clients::start`].
    look_at: AtomicU64,
    /// Woken once all of them have, or by anything else it is told.
    wake: mpsc::Sender<Told>,
}

/// What wakes a request.
enum Told {
    /// What its groups said, of all of them.
    All(BTreeMap<u32, Answer>),
    /// Its time has come, or a group has another leader ([`watch`]).
    Look,
    Other(Message),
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
        self.find(all).for_each(deliver);
    }

    /// The same from a replica's thread. Who waits is looked up at once, so
    /// that [`Clients::stop`] right after it takes no answer away.
    pub(crate) fn tell_from_outside(&self, all: Vec<Message>) {
        answer_all(self.find(all).collect(), deliver);
    }

    /// Those that still wait for one of these.
    fn find(&self, all: Vec<Message>) -> impl Iterator<Item = (Arc<Waiting>, Message)> {
        all.into_iter().filter_map(|m| {
            let nonce = id_of(&m)?.nonce;
            // Invariant: no code panics while holding this lock.
            let shard = self.shard(nonce).lock().expect("order lock poisoned");
            Some((shard.get(&nonce)?.clone(), m))
        })
    }

    /// Nobody here is told anything any more: a thread of the node has ended.
    pub(crate) fn stop(&self) {
        // First, for those who register meanwhile.
        self.stopped.store(true, Ordering::SeqCst);
        for shard in &self.waiting {
            shard.lock().expect("order lock poisoned").clear();
        }
    }

    fn register(&self, groups: usize) -> (Registered<'_>, mpsc::Receiver<Told>) {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let nonce = n << NODE_BITS | self.node;
        let (wake, rx) = mpsc::channel(32);
        let waiting = Arc::new(Waiting {
            groups,
            said: Mutex::default(),
            look_at: AtomicU64::new(u64::MAX),
            wake,
        });
        let mut shard = self.shard(nonce).lock().expect("order lock poisoned");
        shard.insert(nonce, waiting.clone());
        let me = Registered {
            clients: self,
            nonce,
            waiting: Arc::downgrade(&waiting),
        };
        (me, rx)
    }
}

fn deliver((w, m): (Arc<Waiting>, Message)) {
    match m {
        Message::Answer { from, answer, .. } => {
            // Invariant: no code panics while holding this lock.
            let mut said = w.said.lock().expect("answers lock poisoned");
            said.insert(from, answer);
            if said.len() < w.groups {
                return;
            }
            // It takes them along, as the node may stop before the request looks.
            let all = Told::All(std::mem::take(&mut said));
            if let Err(e) = w.wake.try_send(all)
                && let Told::All(all) = e.into_inner()
            {
                // Too much to tell it: it finds them when it looks.
                *said = all;
            }
        }
        // A full one has more than it needs, or is sent it again.
        m => {
            let _ = w.wake.try_send(Told::Other(m));
        }
    }
}

struct Registered<'a> {
    clients: &'a Clients,
    nonce: u64,
    /// Not held on to, so that it wakes once the node stops.
    waiting: Weak<Waiting>,
}

impl Registered<'_> {
    /// Be told to look at `t`, a little late.
    fn look_at(&self, t: Instant) {
        let ms = t.saturating_duration_since(self.clients.start).as_millis() as u64 + 1;
        if let Some(w) = self.waiting.upgrade() {
            w.look_at.store(ms, Ordering::Relaxed);
        }
    }

    /// The groups that have answered so far.
    fn said(&self) -> Vec<u32> {
        let w = self.waiting.upgrade();
        // Invariant: as in `deliver`.
        let keys = |w: Arc<Waiting>| {
            let said = w.said.lock().expect("answers lock poisoned");
            said.keys().copied().collect()
        };
        w.map(keys).unwrap_or_default()
    }

    /// What all of its groups said, if they have and it was not told.
    fn all(&self) -> Option<BTreeMap<u32, Answer>> {
        let w = self.waiting.upgrade()?;
        // Invariant: as in `deliver`.
        let mut said = w.said.lock().expect("answers lock poisoned");
        (said.len() == w.groups).then(|| std::mem::take(&mut *said))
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
    let leaders = || (0..ctx.cfg.all_groups()).map(|r| ctx.leader(r)).collect();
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
            for w in shard.values().filter(due) {
                // One that is full has been told enough.
                let _ = w.wake.try_send(Told::Look);
            }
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
    let Some(p) = ctx.peers.get(&node) else {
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

pub(crate) fn name(keyspace: &str, index: Option<&str>, key: &zeta_core::Tuple) -> Names {
    let name = zeta_replica::order::Name {
        keyspace: keyspace.into(),
        index: index.map(Into::into),
        key: key.clone(),
    };
    [name].into()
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
    parts: &[coord::Part],
    deadline: Instant,
) -> Result<SemaphorePermit<'a>, Error> {
    let led = || parts.iter().all(|p| ctx.leader(p.group) != 0);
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
    parts: &[coord::Part],
    origin: Option<Origin>,
    bytes: usize,
    deadline: Instant,
) -> Result<(TxnOutcome, u64), Error> {
    let first = parts.iter().map(|p| p.group).find(|r| ctx.leads(*r));
    let first = first.unwrap_or(parts[0].group);
    let _held = intake::admit(ctx, first, bytes, ctx.since_epoch(deadline)).await?;
    // With more at once, the groups have so many that they refuse some, which
    // costs as much as running them.
    let place = match parts.len() {
        1 => None,
        _ => Some(take_turn(ctx, parts, deadline).await?),
    };
    let start = Instant::now();
    let turn = Turn::new(deadline);
    let r = attempts(ctx, parts, origin, &turn, place).await;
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

/// Encoded here, not on the group's thread.
fn body(txn: &zeta_core::Txn) -> Arc<Body> {
    let body = Body::from(txn.clone());
    body.encoded();
    Arc::new(body)
}

async fn attempts(
    ctx: &Ctx,
    parts: &[coord::Part],
    origin: Option<Origin>,
    turn: &Arc<Turn>,
    mut place: Option<SemaphorePermit<'_>>,
) -> Result<(TxnOutcome, u64), Error> {
    let deadline = turn.deadline();
    // The first one keeps the reply.
    let groups: Vec<u32> = parts.iter().map(|p| p.group).collect();
    let sent = origin.map(|origin| Sent {
        origin,
        shares: parts.iter().map(|p| p.share.clone()).collect(),
    });
    let bodies: BTreeMap<u32, _> = parts.iter().map(|p| (p.group, body(&p.txn))).collect();
    let single = groups.len() == 1;
    let mut first = true;
    // Whether a copy that nobody has answered for may be in the log.
    let mut unsure = false;
    let mut pause = MIN_PAUSE;
    'attempt: loop {
        if !single && place.is_none() {
            place = Some(take_turn(ctx, parts, deadline).await?);
        }
        let (me, mut rx) = ctx.order.register(groups.len());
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
        let part = |g: u32| Message::Part {
            id,
            groups: groups.clone(),
            part: bodies[&g].clone(),
            origin: sent.clone().filter(|_| g == groups[0]),
        };
        for g in &groups {
            // One of several is sent again.
            if let Err(e) = send(ctx, *g, part(*g), turn)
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
        first = false;
        let mut again = Instant::now() + AGAIN;
        let leaders = || groups.iter().map(|g| ctx.leader(*g)).collect::<Vec<_>>();
        let mut asked = leaders();
        let mut said = loop {
            me.look_at(again.min(deadline));
            let mut told = rx.recv().await;
            if matches!(told, Some(Told::Look))
                && let Some(all) = me.all()
            {
                told = Some(Told::All(all));
            }
            match told {
                Some(Told::Look) if Instant::now() >= deadline => {
                    let said = me.said();
                    if let Some(g) = groups.iter().find(|g| !said.contains(g)) {
                        trace::unanswered(*g);
                    }
                    return Err(match single && turn.give_up() {
                        true => Error::DeadlineExceeded,
                        false => intake::unknown_outcome(),
                    });
                }
                Some(Told::Look) => {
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
                        for g in groups.iter().filter(|g| !said.contains(g)) {
                            let _ = send(ctx, *g, part(*g), turn);
                        }
                    } else if origin.is_some() {
                        // The session keeps it from running twice.
                        continue 'attempt;
                    }
                }
                Some(Told::All(all)) => break all,
                Some(Told::Other(Message::Replied { reply, ts, .. })) => {
                    return match reply {
                        // An earlier copy may have run before the session
                        // went. Who hears that it did not would send it again.
                        Err(Error::SessionExpired) if unsure => Err(intake::unknown_outcome()),
                        reply => reply.map(|o| (o, ts)),
                    };
                }
                Some(Told::Other(Message::Overloaded { .. })) => {
                    return Err(ctx.gauges.refuse(Refused::Transactions, None));
                }
                Some(Told::Other(Message::NotYet { from, .. })) => {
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
                    let _ = send(ctx, from, part(from), turn);
                }
                // The node is stopping.
                None => return Err(intake::unknown_outcome()),
                Some(Told::Other(_)) => {}
            }
        };
        // One place, if it has one in every group.
        let mut places = said.values().map(|a| match a {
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
            for p in parts {
                let there = |k: &&str| ctx.locate(k).is_some_and(|g| g != p.group);
                if let Some(k) = p.txn.keyspaces().find(there) {
                    return Err(Error::KeyspaceNotFound(k.to_string()));
                }
            }
            ctx.gauges.cross_retries.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(MAX_PAUSE);
            continue;
        };
        let failed = said.values().any(|a| matches!(a, Answer::No { .. }));
        let said = parts.iter().map(|p| match said.remove(&p.group) {
            Some(Answer::Yes { outcomes, .. }) => Ok(outcomes),
            Some(Answer::No { failed, .. }) => Err(failed),
            _ => Err(Vec::new()),
        });
        let outcome = coord::merge(parts.iter().map(|p| &p.share), said);
        return Ok((outcome, if failed { 0 } else { at.ts }));
    }
}

/// The same without asking the group's thread, if that is not needed.
fn read_aside(ctx: &Ctx, group: u32, names: &Names) -> Option<u64> {
    let reads = ctx.status[group as usize].order_reads.get()?;
    let gate = &ctx.gates[group as usize];
    let now = || Instant::now().duration_since(ctx.epoch).as_nanos() as u64;
    // It leads for all of this, so nobody else has answered a client.
    let ticket = gate.open(now())?;
    let ts = reads.read_at(zeta_core::hlc::millis(ctx.hlc.wall()), names)?;
    gate.held(ticket, now()).then_some(ts)
}

/// Wait until a strong read of `group` may read these records, or all
/// of them. Returns as of which timestamp, which is `at` if there is one: an
/// earlier read's, that this one goes on with.
pub(crate) async fn read_ts(
    ctx: &Ctx,
    group: u32,
    names: Option<Names>,
    at: Option<u64>,
    deadline: Instant,
) -> Result<u64, Error> {
    if at.is_none()
        && let Some(names) = &names
        && let Some(ts) = read_aside(ctx, group, names)
    {
        return Ok(ts);
    }
    let (tx, rx) = oneshot::channel();
    let start = Instant::now();
    submit(ctx, Input::OrderRead(group, names, at, tx))?;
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

    // spec: R-API-5
    #[test]
    fn a_node_that_stops_takes_no_answer_away() {
        let clients = Clients::new(1);
        let (me, mut rx) = clients.register(2);
        clients.tell(vec![answer(me.nonce, 0), answer(me.nonce, 1)]);
        clients.stop();
        let Ok(Told::All(all)) = rx.try_recv() else {
            panic!("the answers are gone");
        };
        assert_eq!(all.into_keys().collect::<Vec<_>>(), [0, 1]);
        assert!(rx.try_recv().is_err());
    }

    // spec: R-API-5
    #[test]
    fn answers_that_do_not_fit_are_found_by_looking() {
        let clients = Clients::new(1);
        let (me, mut rx) = clients.register(1);
        let id = Id {
            birth: 1,
            nonce: me.nonce,
        };
        clients.tell((0..40).map(|_| Message::NotYet { id, from: 0 }).collect());
        clients.tell(vec![answer(me.nonce, 0)]);
        while let Ok(told) = rx.try_recv() {
            assert!(matches!(told, Told::Other(_)));
        }
        assert_eq!(me.all().map(|all| all.len()), Some(1));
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
        let ports = [(); 3].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let addrs = ports.map(|l| l.local_addr().unwrap());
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
        let parts = coord::split(&txn, |ks| if ks == "a" { 1 } else { 2 });
        let waits = tokio::spawn({
            let ctx = ctx.clone();
            async move {
                run(
                    &ctx,
                    &parts,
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
