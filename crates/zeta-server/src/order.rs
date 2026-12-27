//! Transactions, writes and strong reads of ordered groups
//! (proposals/ordered-groups.md), which are to replace locks. Until they do,
//! `ZETA_ORDER=1` makes a range one once a transaction across ranges reaches
//! it, and `ZETA_ORDER=2` every range from its first write.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::TrySendError;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};
use zeta_core::{Error, Origin, TxnOutcome, coord, layout};
use zeta_replica::intake;
use zeta_replica::order::{Answer, Body, Id, Limits, Message, Names};

use crate::ctx::Ctx;
use crate::metrics::Refused;
use crate::net::PeerMsg;
use crate::queue::{Input, answer_all, submit};
use crate::trace::{self, Stage};

pub(crate) fn on() -> bool {
    level() > 0
}

/// Whether every range is ordered from its first write, and not only once a
/// transaction across ranges reaches it: `ZETA_ORDER=2`.
pub(crate) fn always(range: u32) -> bool {
    level() > 1 && range != layout::META_RANGE
}

fn level() -> u8 {
    static LEVEL: LazyLock<u8> = LazyLock::new(|| {
        let v = std::env::var("ZETA_ORDER");
        v.ok().and_then(|v| v.parse().ok()).unwrap_or(0)
    });
    *LEVEL
}

/// A tick is 100 ms here, so outcomes are logged ten times a second.
/// `close_ms` is what `ADVANCE_AFTER_MS` is for a range without order.
pub(crate) const LIMITS: Limits = Limits {
    waiting: 4096,
    early: 4096,
    remembered: 1 << 20,
    batch: 1 << 14,
    kept: 16 << 20,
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

type Shard = Mutex<HashMap<u64, mpsc::Sender<Message>>>;

/// This node's requests that wait for ordered groups, by nonce.
pub(crate) struct Clients {
    pub(crate) node: u64,
    next: AtomicU64,
    waiting: Vec<Shard>,
    /// One of the node's threads has ended.
    stopped: AtomicBool,
}

impl Clients {
    pub(crate) fn new(node: u64) -> Clients {
        Clients {
            node,
            next: AtomicU64::new(0),
            waiting: (0..SHARDS).map(|_| Default::default()).collect(),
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
    fn find(&self, all: Vec<Message>) -> impl Iterator<Item = (mpsc::Sender<Message>, Message)> {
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

    fn register(&self) -> (Registered<'_>, mpsc::Receiver<Message>) {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let nonce = n << NODE_BITS | self.node;
        let (tx, rx) = mpsc::channel(32);
        let mut shard = self.shard(nonce).lock().expect("order lock poisoned");
        shard.insert(nonce, tx);
        (Registered(self, nonce), rx)
    }
}

fn deliver((tx, m): (mpsc::Sender<Message>, Message)) {
    // A full one has more than it needs, or is sent it again.
    let _ = tx.try_send(m);
}

struct Registered<'a>(&'a Clients, u64);

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        let mut shard = self.0.shard(self.1).lock().expect("order lock poisoned");
        shard.remove(&self.1);
    }
}

/// When this node's thread took the first part of a transaction.
type Taken = Arc<OnceLock<Instant>>;

/// Send it to whoever leads the group. It may get lost on its way. An error
/// says that it is not even that far.
fn send(ctx: &Ctx, range: u32, m: Message, taken: Option<&Taken>) -> Result<(), Error> {
    let node = ctx.leader(range);
    if node == ctx.cfg.id {
        let sent = ctx
            .input
            .try_send(Input::Order(range, vec![m], taken.cloned()));
        return sent.map_err(|e| match e {
            TrySendError::Full(_) => ctx.gauges.refuse(Refused::Queue, None),
            TrySendError::Disconnected(_) => Error::NotLeader { leader: None },
        });
    }
    let Some(p) = ctx.peers.get(&node) else {
        return Err(Error::NotLeader { leader: None });
    };
    p.send(PeerMsg::Order(Some(range), vec![m]));
    Ok(())
}

/// How long before a part is sent again.
const AGAIN: Duration = Duration::from_millis(500);
/// How long to wait for a group to begin, or for its new leader.
const NOT_YET: Duration = Duration::from_millis(20);
/// How often one that waits looks whether another node leads now. The one
/// before tells nobody what it dropped.
const LOOK: Duration = Duration::from_millis(20);

pub(crate) fn name(keyspace: &str, index: Option<&str>, key: &zeta_core::Tuple) -> Names {
    let name = zeta_replica::order::Name {
        keyspace: keyspace.into(),
        index: index.map(Into::into),
        key: key.clone(),
    };
    [name].into()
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
    let first = parts.iter().map(|p| p.range).find(|r| ctx.leads(*r));
    let first = first.unwrap_or(parts[0].range);
    let _held = intake::admit(ctx, first, bytes, ctx.since_epoch(deadline)).await?;
    let start = Instant::now();
    let taken = Taken::default();
    let r = attempts(ctx, parts, origin, deadline, &taken).await;
    let end = Instant::now();
    // Running it is no stage of its own: the groups do that while they wait
    // for each other.
    let taken = taken.get().map_or(start, |t| (*t).clamp(start, end));
    if ctx.leads(first) {
        trace::spent(Stage::Queue, start, taken - start);
    }
    trace::spent(Stage::Commit, taken, end - taken);
    r
}

/// Encoded here, not on the range's thread.
fn body(txn: &zeta_core::Txn) -> Arc<Body> {
    let body = Body::from(txn.clone());
    body.encoded();
    Arc::new(body)
}

async fn attempts(
    ctx: &Ctx,
    parts: &[coord::Part],
    origin: Option<Origin>,
    deadline: Instant,
    taken: &Taken,
) -> Result<(TxnOutcome, u64), Error> {
    let mut groups: Vec<u32> = parts.iter().map(|p| p.range).collect();
    groups.sort_unstable();
    let bodies: BTreeMap<u32, _> = parts.iter().map(|p| (p.range, body(&p.txn))).collect();
    let single = groups.len() == 1;
    let mut first = true;
    // Whether a copy that nobody has answered for may be in the log.
    let mut unsure = false;
    'attempt: loop {
        let (me, mut rx) = ctx.order.register();
        if ctx.order.stopped.load(Ordering::SeqCst) {
            return Err(match first {
                true => Error::NotLeader { leader: None },
                false => intake::unknown_outcome(),
            });
        }
        let id = Id {
            birth: ctx.hlc.now(),
            nonce: me.1,
        };
        let part = |g: u32| Message::Part {
            id,
            groups: groups.clone(),
            part: bodies[&g].clone(),
            origin,
        };
        for g in &groups {
            let sent = send(ctx, *g, part(*g), Some(taken));
            // One of several is sent again.
            if single && first {
                sent?;
            }
        }
        first = false;
        let mut said: BTreeMap<u32, Answer> = BTreeMap::new();
        let mut again = Instant::now() + AGAIN;
        let leaders = || groups.iter().map(|g| ctx.leader(*g)).collect::<Vec<_>>();
        let mut asked = leaders();
        while said.len() < groups.len() {
            let until = again.min(deadline).min(Instant::now() + LOOK);
            let m = match tokio::time::timeout_at(until.into(), rx.recv()).await {
                Ok(m) => m,
                Err(_) if Instant::now() >= deadline => {
                    return Err(intake::unknown_outcome());
                }
                Err(_) => {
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
                        for g in groups.iter().filter(|g| !said.contains_key(g)) {
                            let _ = send(ctx, *g, part(*g), None);
                        }
                    } else if origin.is_some() {
                        // The session keeps it from running twice.
                        continue 'attempt;
                    }
                    continue;
                }
            };
            match m {
                Some(Message::Answer { from, answer, .. }) => {
                    said.insert(from, answer);
                }
                Some(Message::Replied { reply, ts, .. }) => return reply.map(|o| (o, ts)),
                Some(Message::Overloaded { .. }) => {
                    return Err(ctx.gauges.refuse(Refused::Transactions, None));
                }
                Some(Message::NotYet { from, .. }) => {
                    if Instant::now() + NOT_YET >= deadline {
                        return Err(match unsure || !said.is_empty() {
                            true => intake::unknown_outcome(),
                            false => Error::DeadlineExceeded,
                        });
                    }
                    tokio::time::sleep(NOT_YET).await;
                    if single {
                        continue 'attempt;
                    }
                    let _ = send(ctx, from, part(from), None);
                }
                // The node is stopping.
                None => return Err(intake::unknown_outcome()),
                _ => {}
            }
        }
        // One place, if it has one in every group.
        let mut places = said.values().map(|a| match a {
            Answer::Yes { place, .. } | Answer::No { place, .. } => Some(*place),
            Answer::Never => None,
        });
        let place = places.next().flatten();
        let Some(place) = place.filter(|_| places.all(|p| p == place)) else {
            // It did nothing, and not for its own conditions.
            ctx.gauges.cross_retries.fetch_add(1, Ordering::Relaxed);
            continue;
        };
        let failed = said.values().any(|a| matches!(a, Answer::No { .. }));
        let said = parts.iter().map(|p| match said.remove(&p.range) {
            Some(Answer::Yes { outcomes, .. }) => Ok(outcomes),
            Some(Answer::No { failed, .. }) => Err(failed),
            _ => Err(Vec::new()),
        });
        let said = said.collect();
        let outcome = coord::merge(parts, said);
        return Ok((outcome, if failed { 0 } else { place.ts }));
    }
}

/// The same without asking the range's thread, if that is not needed.
fn read_aside(ctx: &Ctx, range: u32, names: &Names) -> Option<u64> {
    let reads = ctx.status[range as usize].order_reads.get()?;
    let gate = &ctx.gates[range as usize];
    let now = || Instant::now().duration_since(ctx.epoch).as_nanos() as u64;
    // It leads for all of this, so nobody else has answered a client.
    let ticket = gate.open(now())?;
    let ts = reads.read_at(zeta_core::hlc::millis(ctx.hlc.wall()), names)?;
    gate.held(ticket, now()).then_some(ts)
}

/// Whether the range is an ordered group.
pub(crate) fn is(ctx: &Ctx, range: u32) -> bool {
    ctx.status[range as usize].ordered.load(Ordering::Acquire)
}

/// Wait until a strong read of ordered `range` may read these records, or all
/// of them. Returns as of which timestamp, which is `at` if there is one: an
/// earlier read's, that this one goes on with.
pub(crate) async fn read_ts(
    ctx: &Ctx,
    range: u32,
    names: Option<Names>,
    at: Option<u64>,
    deadline: Instant,
) -> Result<u64, Error> {
    if at.is_none()
        && let Some(names) = &names
        && let Some(ts) = read_aside(ctx, range, names)
    {
        return Ok(ts);
    }
    let (tx, rx) = oneshot::channel();
    submit(ctx, Input::OrderRead(range, names, at, tx))?;
    match tokio::time::timeout_at(deadline.into(), rx).await {
        Ok(Ok(r)) => r,
        Ok(Err(_)) => Err(crate::unavailable("replica dropped the request")),
        Err(_) => Err(Error::DeadlineExceeded),
    }
}
