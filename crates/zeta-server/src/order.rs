//! An experiment (proposals/ordered-groups.md, step 5): with `ZETA_ORDER=1`,
//! a range that a transaction across ranges reaches becomes an ordered group,
//! and all its transactions, writes and strong reads go this way. Never for
//! use: keyspaces and indexes created after that, range deletes and snapshot
//! installs do not work in such a range.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};
use zeta_core::{Error, Origin, TxnOutcome, coord, layout};
use zeta_replica::order::{Answer, Body, Id, Limits, Message, Names};

use crate::ctx::Ctx;
use crate::metrics::Refused;
use crate::net::PeerMsg;
use crate::queue::{Input, submit};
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
pub(crate) const LIMITS: Limits = Limits {
    waiting: 4096,
    early: 4096,
    remembered: 1 << 20,
    batch: 1 << 14,
    ask_ms: 100,
    refuse_ms: 1_000,
    close_ms: 100,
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
}

impl Clients {
    pub(crate) fn new(node: u64) -> Clients {
        Clients {
            node,
            next: AtomicU64::new(0),
            waiting: (0..SHARDS).map(|_| Default::default()).collect(),
        }
    }

    fn shard(&self, nonce: u64) -> &Shard {
        &self.waiting[(nonce >> NODE_BITS) as usize % SHARDS]
    }

    /// Hand each message to the request it is for, if that still waits.
    pub(crate) fn tell(&self, all: Vec<Message>) {
        for m in all {
            let Some(id) = id_of(&m) else { continue };
            // Invariant: no code panics while holding this lock.
            let shard = self.shard(id.nonce).lock().expect("order lock poisoned");
            if let Some(tx) = shard.get(&id.nonce) {
                // A full one has more than it needs, or is sent it again.
                let _ = tx.try_send(m);
            }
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

struct Registered<'a>(&'a Clients, u64);

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        let mut shard = self.0.shard(self.1).lock().expect("order lock poisoned");
        shard.remove(&self.1);
    }
}

fn send(ctx: &Ctx, range: u32, m: Message) {
    let node = ctx.leader(range);
    if node == ctx.cfg.id {
        let _ = ctx.input.try_send(Input::Order(range, vec![m]));
    } else if let Some(p) = ctx.peers.get(&node) {
        p.send(PeerMsg::Order(Some(range), vec![m]));
    }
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

/// Whether [`run`] can run these.
pub(crate) fn takes(parts: &[coord::Part]) -> bool {
    on() && parts.iter().all(|p| p.range != layout::META_RANGE)
}

/// Run a transaction of these parts, and return its commit timestamp too.
pub(crate) async fn run(
    ctx: &Ctx,
    parts: &[coord::Part],
    origin: Option<Origin>,
    deadline: Instant,
) -> Result<(TxnOutcome, u64), Error> {
    let start = Instant::now();
    let r = attempts(ctx, parts, origin, deadline).await;
    trace::spent(Stage::Commit, start, start.elapsed());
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
) -> Result<(TxnOutcome, u64), Error> {
    let mut groups: Vec<u32> = parts.iter().map(|p| p.range).collect();
    groups.sort_unstable();
    let bodies: BTreeMap<u32, _> = parts.iter().map(|p| (p.range, body(&p.txn))).collect();
    let single = groups.len() == 1;
    'attempt: loop {
        let (me, mut rx) = ctx.order.register();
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
            send(ctx, *g, part(*g));
        }
        let mut said: BTreeMap<u32, Answer> = BTreeMap::new();
        let mut again = Instant::now() + AGAIN;
        let leaders = || groups.iter().map(|g| ctx.leader(*g)).collect::<Vec<_>>();
        let mut asked = leaders();
        while said.len() < groups.len() {
            let until = again.min(deadline).min(Instant::now() + LOOK);
            let m = match tokio::time::timeout_at(until.into(), rx.recv()).await {
                Ok(m) => m,
                Err(_) if Instant::now() >= deadline => {
                    return Err(zeta_replica::intake::unknown_outcome());
                }
                Err(_) => {
                    let now = leaders();
                    let moved = now != asked && !now.contains(&0);
                    if !moved && Instant::now() < again {
                        continue;
                    }
                    asked = now;
                    again = Instant::now() + AGAIN;
                    if !single {
                        for g in groups.iter().filter(|g| !said.contains_key(g)) {
                            send(ctx, *g, part(*g));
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
                        return Err(Error::DeadlineExceeded);
                    }
                    tokio::time::sleep(NOT_YET).await;
                    if single {
                        continue 'attempt;
                    }
                    send(ctx, from, part(from));
                }
                _ => {}
            }
        }
        let failed = said.values().any(|a| matches!(a, Answer::No { .. }));
        if !failed && said.values().any(|a| matches!(a, Answer::Never)) {
            // It did nothing, and not for its own conditions.
            ctx.gauges.cross_retries.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        let mut ts = 0;
        let said = parts.iter().map(|p| match said.remove(&p.range) {
            Some(Answer::Yes { place, outcomes }) => {
                assert!(failed || ts == 0 || ts == place.ts, "one place");
                ts = place.ts;
                Ok(outcomes)
            }
            Some(Answer::No { failed, .. }) => Err(failed),
            _ => Err(Vec::new()),
        });
        let said = said.collect();
        let outcome = coord::merge(parts, said);
        return Ok((outcome, if failed { 0 } else { ts }));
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

/// Wait until a strong read of ordered `range` may read these records, or all
/// of them. Returns as of which timestamp.
pub(crate) async fn read_ts(
    ctx: &Ctx,
    range: u32,
    names: Option<Names>,
    deadline: Instant,
) -> Result<u64, Error> {
    if let Some(names) = &names
        && let Some(ts) = read_aside(ctx, range, names)
    {
        return Ok(ts);
    }
    let (tx, rx) = oneshot::channel();
    submit(ctx, Input::OrderRead(range, names, tx))?;
    match tokio::time::timeout_at(deadline.into(), rx).await {
        Ok(Ok(r)) => r,
        Ok(Err(_)) => Err(crate::unavailable("replica dropped the request")),
        Err(_) => Err(Error::DeadlineExceeded),
    }
}
