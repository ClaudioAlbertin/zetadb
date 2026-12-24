//! Where a request's time goes: how long it spent in each stage, for the
//! metrics (R-OBS-4), and one log line that explains a slow one, on
//! whichever nodes it ran (R-OBS-5).
//!
//! A request's timeline belongs to its task (it is a task-local value), so
//! that what runs the request adds to it without being handed it. Work that
//! runs side by side, such as the writes of a batch, has a timeline for each
//! part, and the request keeps the slowest part's: that is the one its
//! answer waited for. Outside a request, as in the background steps of a
//! transaction, there is no timeline, and nothing is recorded.
//!
//! None of it allocates or locks, but for a request sent on to another node
//! (R-EXEC-2).

use std::cell::{Cell, RefCell};
use std::fmt::Write as _;
use std::hash::{BuildHasher, Hasher};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use zeta_proto::ipb::node_frame::Body;
use zeta_proto::{self as wire, pb};

use crate::ctx::Ctx;
use crate::metrics::{self, Metrics};
use crate::net::decode_node_frame;

/// What a request can spend its time on. A stage is named for what the
/// request waits for, so that its name says where to look.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Held back, or tried again, until storage or a queue keeps up
    /// (R-LAT-4).
    Pacing,
    /// Until a replica thread takes it.
    Queue,
    /// Until a majority of nodes has it on disk, this one's log included.
    Commit,
    /// Until it is applied here, after the entries before it.
    Apply,
    /// Reading from memory and disk.
    Read,
    /// Until this node is sure that it still leads, for a strong read
    /// without a lease (R-HA-2).
    Lease,
    /// Until a cross-range transaction lets go of a key (R-TXN-6).
    Lock,
    /// Until the timestamp asked for is resolved (R-CONS-5): the reader
    /// asked for that.
    Resolve,
    /// Until a new keyspace is known to its range (R-PART-6).
    Install,
    /// The way to another node and back, without what that node spent.
    Network,
}

/// The `stage` label of each [`Stage`], in its order.
pub(crate) const STAGES: [&str; 10] = [
    "pacing", "queue", "commit", "apply", "read", "lease", "lock", "resolve", "install", "network",
];

/// Nanoseconds spent in each stage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Spent([u64; STAGES.len()]);

impl Spent {
    /// The stages it went through.
    pub(crate) fn stages(&self) -> impl Iterator<Item = (usize, Duration)> {
        let some = self.0.into_iter().enumerate().filter(|(_, ns)| *ns > 0);
        some.map(|(i, ns)| (i, Duration::from_nanos(ns)))
    }

    fn add(&mut self, stage: Stage, took: Duration) {
        self.0[stage as usize] += u64::try_from(took.as_nanos()).unwrap_or(u64::MAX >> 8);
    }

    fn of(&self, stage: Stage) -> Duration {
        Duration::from_nanos(self.0[stage as usize])
    }

    fn with(mut self, other: &Spent) -> Spent {
        for (a, b) in self.0.iter_mut().zip(other.0) {
            *a += b;
        }
        self
    }

    /// As one node tells another, in microseconds.
    fn to_wire(self, took: Duration) -> pb::Timing {
        let [
            pacing_us,
            queue_us,
            commit_us,
            apply_us,
            read_us,
            lease_us,
            lock_us,
            resolve_us,
            install_us,
            network_us,
        ] = self.0.map(|ns| ns / 1_000);
        pb::Timing {
            total_us: took.as_micros() as u64,
            pacing_us,
            queue_us,
            commit_us,
            apply_us,
            read_us,
            lease_us,
            lock_us,
            resolve_us,
            install_us,
            network_us,
        }
    }

    fn from_wire(t: &pb::Timing) -> Spent {
        let us = [
            t.pacing_us,
            t.queue_us,
            t.commit_us,
            t.apply_us,
            t.read_us,
            t.lease_us,
            t.lock_us,
            t.resolve_us,
            t.install_us,
            t.network_us,
        ];
        Spent(us.map(|us| us.saturating_mul(1_000)))
    }

    /// For the log: the stages that took a tenth of a millisecond or more,
    /// the longest first, and what of `took` none of them explains.
    fn describe(&self, took: Duration) -> String {
        const LEAST: Duration = Duration::from_micros(100);
        let known: Duration = self.stages().map(|(_, d)| d).sum();
        let other = took.saturating_sub(known);
        let mut all: Vec<(&str, Duration)> = self.stages().map(|(i, d)| (STAGES[i], d)).collect();
        all.push(("other", other));
        all.retain(|(_, d)| *d >= LEAST);
        all.sort_by_key(|(_, d)| std::cmp::Reverse(*d));
        let mut out = String::new();
        for (i, (name, d)) in all.iter().enumerate() {
            let comma = if i == 0 { "" } else { ", " };
            let _ = write!(out, "{comma}{name} {:.1} ms", d.as_secs_f64() * 1e3);
        }
        out
    }
}

/// What another node said of a request it was sent.
#[derive(Clone, Debug, PartialEq)]
struct There {
    addr: String,
    took: Duration,
    spent: Spent,
}

/// A request, or part of one, that has ended.
#[derive(Debug)]
pub(crate) struct Finished {
    id: u128,
    took: Duration,
    /// Its own stages.
    pub(crate) spent: Spent,
    /// Those and its slowest part's.
    path: Spent,
    there: Option<There>,
}

impl Finished {
    /// For the node that sent it here.
    pub(crate) fn timing(&self) -> pb::Timing {
        self.path.to_wire(self.took)
    }

    pub(crate) fn took(&self) -> Duration {
        self.took
    }
}

struct Timeline {
    /// The request's trace id; 0 if it has none.
    id: Cell<u128>,
    spent: Cell<Spent>,
    slowest: RefCell<Option<Finished>>,
    there: RefCell<Option<There>>,
}

impl Timeline {
    fn finish(&self, took: Duration) -> Finished {
        let spent = self.spent.get();
        let there = self.there.take();
        let (path, there) = match self.slowest.take() {
            Some(part) => (spent.with(&part.path), there.or(part.there)),
            None => (spent, there),
        };
        Finished {
            id: self.id.get(),
            took,
            spent,
            path,
            there,
        }
    }
}

tokio::task_local! {
    static TIMELINE: Timeline;
}

/// Run a request, or a part of one that runs beside others, with a timeline
/// of its own, and count its stages.
pub(crate) async fn follow<T>(
    metrics: &Metrics,
    id: u128,
    f: impl Future<Output = T>,
) -> (T, Finished) {
    let start = Instant::now();
    let timeline = Timeline {
        id: Cell::new(id),
        spent: Cell::default(),
        slowest: RefCell::default(),
        there: RefCell::default(),
    };
    let run = async {
        let r = f.await;
        (r, TIMELINE.with(|t| t.finish(start.elapsed())))
    };
    let (r, done) = TIMELINE.scope(timeline, run).await;
    metrics.record_stages(&done.spent);
    (r, done)
}

/// A part of the request at hand has ended: keep it if it is the slowest.
pub(crate) fn part_done(part: Finished) {
    let _ = TIMELINE.try_with(|t| {
        let mut slowest = t.slowest.borrow_mut();
        if slowest.as_ref().is_none_or(|s| s.took < part.took) {
            *slowest = Some(part);
        }
    });
}

/// The request at hand spent `took` in `stage`.
pub(crate) fn spent(stage: Stage, took: Duration) {
    let _ = TIMELINE.try_with(|t| {
        let mut s = t.spent.get();
        s.add(stage, took);
        t.spent.set(s);
    });
}

/// Run `f` as `stage` of the request at hand.
pub(crate) fn time<T>(stage: Stage, f: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let r = f();
    spent(stage, start.elapsed());
    r
}

/// Wait for `f` as `stage` of the request at hand.
pub(crate) async fn wait<T>(stage: Stage, f: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let r = f.await;
    spent(stage, start.elapsed());
    r
}

/// The node at `addr` answered the request at hand, sent to it `took` ago,
/// and said how it spent its time, if it did.
pub(crate) fn answered_by(addr: &str, took: Duration, timing: Option<&pb::Timing>) {
    let there = There {
        addr: addr.to_string(),
        took: timing.map_or(Duration::ZERO, |t| Duration::from_micros(t.total_us)),
        spent: timing.map_or_else(Spent::default, Spent::from_wire),
    };
    spent(Stage::Network, took.saturating_sub(there.took));
    let _ = TIMELINE.try_with(|t| t.there.replace(Some(there)));
}

/// The trace id of the request at hand, which is given one if it has none;
/// 0 outside a request.
pub(crate) fn id() -> u128 {
    let given = TIMELINE.try_with(|t| {
        if t.id.get() == 0 {
            t.id.set(new_id());
        }
        t.id.get()
    });
    given.unwrap_or(0)
}

/// A random id, from the random keys that std gives each hasher.
fn new_id() -> u128 {
    let random = || {
        let h = std::hash::RandomState::new().build_hasher().finish();
        u128::from(h)
    };
    (random() << 64 | random()).max(1)
}

/// The id in a request's `trace` field; 0 if it has none, or none that is
/// 16 bytes long. A request is never refused for it.
pub(crate) fn id_from_wire(trace: &[u8]) -> u128 {
    trace.try_into().map_or(0, u128::from_be_bytes)
}

/// The `trace` field for `id`.
pub(crate) fn id_to_wire(id: u128) -> Bytes {
    match id {
        0 => Bytes::new(),
        id => Bytes::copy_from_slice(&id.to_be_bytes()),
    }
}

/// A request that takes this long is slow (R-OBS-5): well above what a
/// write takes across zones, and about when people notice.
const SLOW: Duration = Duration::from_millis(100);

/// Log a request that was slow, though not one that only waited for the
/// timestamp it asked for. `raw` is the frame it came in, `code` the error it
/// was answered with. At most one a second is logged, with how many were not:
/// when all are slow, one explains the rest.
pub(crate) fn log_if_slow(
    ctx: &Ctx,
    from: SocketAddr,
    op: usize,
    raw: &Bytes,
    code: Option<i32>,
    r: &Finished,
) {
    if r.took.saturating_sub(r.path.of(Stage::Resolve)) < SLOW {
        return;
    }
    let Some(skipped) = ctx.slow_log.allow() else {
        return;
    };
    let keyspace = RefCell::new(None);
    let range = match decode_node_frame(raw.clone()) {
        Some(Body::Request(req)) => req.op.as_ref().and_then(|op| {
            let locate = |k: &str| {
                keyspace.replace(Some(k.to_string()));
                ctx.locate(k)
            };
            wire::request_range(op, ctx.cfg.ranges, locate).ok()
        }),
        _ => None,
    };
    let trace = (r.id != 0).then(|| format!("{:032x}", r.id));
    let there = r.there.as_ref();
    // What the other node took is explained by its own stages.
    let here = r
        .took
        .saturating_sub(there.map_or(Duration::ZERO, |t| t.took));
    let ms = |d: Duration| (d.as_secs_f64() * 1e4).round() / 10.0;
    tracing::info!(
        op = metrics::OPS[op.min(metrics::INVALID)],
        keyspace = keyspace.take(),
        range,
        ms = ms(r.took),
        stages = r.path.describe(here),
        sent_to = there.map(|t| t.addr.as_str()),
        there_ms = there.map(|t| ms(t.took)),
        there = there.map(|t| t.spent.describe(t.took)),
        error = code.map(metrics::code_name),
        trace,
        from = %from,
        skipped = (skipped > 0).then_some(skipped),
        "slow request"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    // spec: R-OBS-4
    #[tokio::test]
    async fn a_request_keeps_its_stages_and_its_slowest_part() {
        let m = Metrics::default();
        let part = |n: u32| {
            follow(&m, 7, async move {
                spent(Stage::Commit, n * 10 * MS);
                if n == 2 {
                    answered_by(
                        "b:1",
                        9 * MS,
                        Some(&pb::Timing {
                            total_us: 6_000,
                            queue_us: 5_000,
                            ..Default::default()
                        }),
                    );
                    tokio::time::sleep(30 * MS).await;
                }
                assert_eq!(id(), 7);
            })
        };
        let (_, r) = follow(&m, 7, async {
            spent(Stage::Pacing, MS);
            spent(Stage::Pacing, MS);
            for n in 1..=3 {
                part_done(part(n).await.1);
            }
        })
        .await;
        let stages: Vec<_> = r.spent.stages().collect();
        assert_eq!(stages, [(Stage::Pacing as usize, 2 * MS)]);
        // The second part took longest, whatever it says it spent.
        assert_eq!(r.path.of(Stage::Commit), 20 * MS);
        assert_eq!(r.path.of(Stage::Network), 3 * MS);
        let there = r.there.as_ref().unwrap();
        assert_eq!((there.addr.as_str(), there.took), ("b:1", 6 * MS));
        assert_eq!(
            there.spent.describe(there.took),
            "queue 5.0 ms, other 1.0 ms"
        );
        assert_eq!(
            r.path.describe(25 * MS),
            "commit 20.0 ms, network 3.0 ms, pacing 2.0 ms"
        );
        assert_eq!(Spent::from_wire(&r.timing()), r.path);
        assert_eq!(id(), 0, "outside a request there is none");
        spent(Stage::Read, MS);
    }

    // spec: R-OBS-5
    #[tokio::test]
    async fn a_request_without_a_trace_id_gets_one_when_it_is_needed() {
        let m = Metrics::default();
        let (ids, r) = follow(&m, 0, async { (id(), id()) }).await;
        assert!(ids.0 != 0 && ids.0 == ids.1 && r.id == ids.0);
        assert_eq!(follow(&m, 0, async {}).await.1.id, 0);
        assert_eq!(id_from_wire(&id_to_wire(ids.0)), ids.0);
        assert_eq!(id_from_wire(&[1; 5]), 0);
        assert!(id_to_wire(0).is_empty());
        assert_ne!(new_id(), new_id());
    }
}
