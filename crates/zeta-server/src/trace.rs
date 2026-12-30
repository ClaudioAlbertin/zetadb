//! Where a request's time goes: how long it spent in each stage, for the
//! metrics (R-OBS-4), and one log line that explains a slow one, on
//! whichever nodes it ran (R-OBS-5).
//!
//! A request's timeline belongs to its task (it is a task-local value), so
//! that what runs the request adds to it without being handed it. Work that
//! runs side by side, such as the writes of a batch, has a timeline for each
//! part. The request keeps those its answer waited for: the slowest of the
//! parts that overlap, and what came after it. Outside a request, as in the
//! background steps of a transaction, there is no timeline, and nothing is
//! recorded.
//!
//! None of it allocates or locks, but for a request sent on to another node
//! (R-EXEC-2). With a collector for traces (R-OBS-6), a request also keeps
//! what it did when, as [`Span`]s, for [`crate::export`]: that allocates.

use std::borrow::Cow;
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
    /// (R-LAT-4), or enough transactions across groups are done (R-TXN-6).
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
    /// Until the transactions that come before a strong read, and concern
    /// what it reads, are decided (R-TXN-6).
    Order,
    /// Until the timestamp asked for is resolved (R-CONS-5), or a change
    /// feed has something (R-CDC-6): the reader asked for that.
    Resolve,
    /// Until a new keyspace is known to its group (R-PART-6).
    Install,
    /// The way to another node and back, without what that node spent.
    Network,
}

/// The `stage` label of each [`Stage`], in its order.
pub(crate) const STAGES: [&str; 10] = [
    "pacing", "queue", "commit", "apply", "read", "lease", "order", "resolve", "install", "network",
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
            order_us,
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
            order_us,
            resolve_us,
            install_us,
            network_us,
            ..Default::default()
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
            t.order_us,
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

/// What a request is part of, and what to keep of it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Trace {
    /// Its trace id; 0 if it has none.
    pub(crate) id: u128,
    /// The client's span that it was sent in; 0 if none.
    pub(crate) parent: u64,
    /// Whether the client records the trace, if it said.
    pub(crate) sampled: Option<bool>,
    /// Whether to keep its spans.
    keep: bool,
}

impl Trace {
    /// What `req` says of itself, if it came from a client whose requests
    /// this node exports (`export`), or from another node (`peer`). A malformed
    /// field counts as none: a request is never refused for it.
    pub(crate) fn of(req: &pb::Request, export: bool, peer: bool) -> Trace {
        let mut t = Trace::default();
        if let Some((id, rest)) = req.trace.split_first_chunk::<16>()
            && let Some((parent, &[flags])) = rest.split_first_chunk::<8>()
            && *id != [0; 16]
        {
            t.id = u128::from_be_bytes(*id);
            t.parent = u64::from_be_bytes(*parent);
            t.sampled = Some(flags & 1 == 1);
        }
        t.keep = if peer {
            req.want_spans
        } else {
            export && t.sampled != Some(false)
        };
        if t.keep && t.id == 0 {
            t.id = new_id();
        }
        t
    }

    /// Have the node that `req` is sent on to log it with the same id, and
    /// say what it did if this one keeps that.
    pub(crate) fn pass_on(self, req: &mut pb::Request) {
        req.want_spans = self.keep;
        req.trace = Bytes::new();
        if self.id != 0 {
            let mut field = [0; 25];
            field[..16].copy_from_slice(&self.id.to_be_bytes());
            field[16..24].copy_from_slice(&self.parent.to_be_bytes());
            field[24] = u8::from(self.sampled == Some(true));
            req.trace = Bytes::copy_from_slice(&field);
        }
    }
}

/// Something done for a request, and what it consisted of (R-OBS-6).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Span {
    pub(crate) name: Cow<'static, str>,
    pub(crate) start: Instant,
    pub(crate) took: Duration,
    pub(crate) group: Option<u32>,
    /// Where the request was sent, if it was.
    pub(crate) sent_to: Option<String>,
    /// The node that ran it, if that is another one.
    pub(crate) node: Option<u64>,
    pub(crate) within: Vec<Span>,
}

impl Span {
    fn new(name: &'static str, start: Instant, took: Duration) -> Span {
        Span {
            name: name.into(),
            start,
            took,
            group: None,
            sent_to: None,
            node: None,
            within: Vec::new(),
        }
    }

    /// How many it is, with those within it.
    fn count(&self) -> usize {
        1 + self.within.iter().map(Span::count).sum::<usize>()
    }

    fn to_wire(&self, began: Instant) -> pb::Span {
        pb::Span {
            name: self.name.to_string(),
            start_us: self.start.saturating_duration_since(began).as_micros() as u64,
            took_us: self.took.as_micros() as u64,
            group: self.group,
            sent_to: self.sent_to.clone().unwrap_or_default(),
            node: self.node.unwrap_or(0),
            within: self.within.iter().map(|s| s.to_wire(began)).collect(),
        }
    }

    /// `began` is when the node that sent it took the request, by this one's
    /// clock.
    fn from_wire(s: &pb::Span, began: Instant) -> Span {
        Span {
            name: s.name.clone().into(),
            start: began + Duration::from_micros(s.start_us),
            took: Duration::from_micros(s.took_us),
            group: s.group,
            sent_to: (!s.sent_to.is_empty()).then(|| s.sent_to.clone()),
            node: (s.node != 0).then_some(s.node),
            within: s.within.iter().map(|s| Span::from_wire(s, began)).collect(),
        }
    }
}

/// The spans kept of a request, the oldest first, and how many were not.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Spans {
    pub(crate) list: Vec<Span>,
    count: usize,
    pub(crate) left_out: usize,
}

impl Spans {
    /// The most a request keeps: a batch may have a thousand parts, and a
    /// wait may be tried over and over.
    const MOST: usize = 128;

    /// How many it is, with those within them.
    pub(crate) fn count(&self) -> usize {
        self.count
    }

    /// Leaves out the oldest when there are too many. What a request waited
    /// for longest ends last, so that is kept.
    fn push(&mut self, span: Span) {
        self.count += span.count();
        self.list.push(span);
        while self.count > Self::MOST && self.list.len() > 1 {
            let n = self.list.remove(0).count();
            self.count -= n;
            self.left_out += n;
        }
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
    pub(crate) trace: Trace,
    took: Duration,
    /// Its own stages.
    pub(crate) spent: Spent,
    /// Those and its slowest part's.
    path: Spent,
    there: Option<There>,
    /// The group that gave no answer in time, if one did not.
    pub(crate) unanswered: Option<u32>,
    pub(crate) began: Instant,
    ended: Instant,
    pub(crate) spans: Spans,
}

impl Finished {
    /// One that no task ran, so that it has no timeline: it spent its time in
    /// these stages.
    pub(crate) fn of(
        trace: Trace,
        began: Instant,
        ended: Instant,
        stages: impl IntoIterator<Item = (Stage, Instant, Duration)>,
    ) -> Finished {
        let (mut spent, mut spans) = (Spent::default(), Spans::default());
        for (stage, start, took) in stages {
            spent.add(stage, took);
            if trace.keep && !took.is_zero() {
                spans.push(Span::new(STAGES[stage as usize], start, took));
            }
        }
        Finished {
            trace,
            took: ended.saturating_duration_since(began),
            spent,
            path: spent,
            there: None,
            unanswered: None,
            began,
            ended,
            spans,
        }
    }

    /// How long it took, but for what it asked to wait for, here or where it was
    /// sent on to.
    pub(crate) fn busy(&self) -> Duration {
        let there = self.there.as_ref();
        let asked = there.map_or(Duration::ZERO, |t| t.spent.of(Stage::Resolve));
        let here = self.path.of(Stage::Resolve);
        self.took.saturating_sub(here + asked)
    }

    /// This part, then `next`, which began once it had ended.
    fn then(self, next: Finished) -> Finished {
        let took = |t: &Option<There>| t.as_ref().map(|t| t.took);
        let there = if took(&next.there) > took(&self.there) {
            next.there
        } else {
            self.there
        };
        Finished {
            took: self.took + next.took,
            spent: self.spent.with(&next.spent),
            path: self.path.with(&next.path),
            there,
            unanswered: next.unanswered.or(self.unanswered),
            ended: next.ended,
            ..self
        }
    }

    /// For the node that sent it here, from node `id`.
    pub(crate) fn timing(&self, id: u64) -> pb::Timing {
        let mut t = self.path.to_wire(self.took);
        if self.trace.keep {
            t.node = id;
            t.spans = (self.spans.list.iter())
                .map(|s| s.to_wire(self.began))
                .collect();
            t.left_out = self.spans.left_out as u32;
        }
        t
    }

    /// Whether it took long enough to explain (R-OBS-5).
    pub(crate) fn slow(&self) -> bool {
        self.busy() >= SLOW
    }

    pub(crate) fn took(&self) -> Duration {
        self.took
    }
}

struct Timeline {
    trace: Cell<Trace>,
    spent: Cell<Spent>,
    slowest: RefCell<Option<Finished>>,
    there: RefCell<Option<There>>,
    unanswered: Cell<Option<u32>>,
    spans: RefCell<Spans>,
}

impl Timeline {
    /// Keep what `span` returns, if the request keeps spans.
    fn keep(&self, span: impl FnOnce() -> Span) {
        if self.trace.get().keep {
            self.spans.borrow_mut().push(span());
        }
    }

    fn finish(&self, began: Instant) -> Finished {
        let ended = Instant::now();
        let spent = self.spent.get();
        let there = self.there.take();
        let unanswered = self.unanswered.get();
        let (path, there, unanswered) = match self.slowest.take() {
            Some(part) => (
                spent.with(&part.path),
                there.or(part.there),
                unanswered.or(part.unanswered),
            ),
            None => (spent, there, unanswered),
        };
        Finished {
            trace: self.trace.get(),
            took: ended - began,
            spent,
            path,
            there,
            unanswered,
            began,
            ended,
            spans: self.spans.take(),
        }
    }
}

tokio::task_local! {
    static TIMELINE: Timeline;
}

/// Run a part of a request that runs beside others, with a timeline of its
/// own, and count its stages.
pub(crate) async fn follow<T>(
    metrics: &Metrics,
    trace: Trace,
    f: impl Future<Output = T>,
) -> (T, Finished) {
    follow_from(Instant::now(), metrics, trace, f).await
}

/// The same of a whole request, which began at `start`. This holds `f` more
/// than once, so a large one is pinned elsewhere.
pub(crate) async fn follow_from<T>(
    start: Instant,
    metrics: &Metrics,
    trace: Trace,
    f: impl Future<Output = T>,
) -> (T, Finished) {
    let timeline = Timeline {
        trace: Cell::new(trace),
        spent: Cell::default(),
        slowest: RefCell::default(),
        there: RefCell::default(),
        unanswered: Cell::default(),
        spans: RefCell::default(),
    };
    let run = async {
        let r = f.await;
        (r, TIMELINE.with(|t| t.finish(start)))
    };
    let (r, done) = TIMELINE.scope(timeline, run).await;
    metrics.record_stages(&done.spent);
    (r, done)
}

/// A part of the request at hand has ended: keep it if the request waited
/// for it, as the slowest so far or as one that came after the slowest. It
/// did `what`, in `group` if that is known.
pub(crate) fn part_done(what: &'static str, group: Option<u32>, mut part: Finished) {
    let _ = TIMELINE.try_with(|t| {
        let spans = std::mem::take(&mut part.spans);
        t.spans.borrow_mut().left_out += spans.left_out;
        t.keep(|| Span {
            group,
            within: spans.list,
            ..Span::new(what, part.began, part.took)
        });
        let mut slowest = t.slowest.borrow_mut();
        *slowest = Some(match slowest.take() {
            Some(s) if s.ended <= part.began => s.then(part),
            Some(s) if s.took >= part.took => s,
            _ => part,
        });
    });
}

/// The request at hand spent `took` in `stage`, from `start`.
pub(crate) fn spent(stage: Stage, start: Instant, took: Duration) {
    let _ = TIMELINE.try_with(|t| {
        let mut s = t.spent.get();
        s.add(stage, took);
        t.spent.set(s);
        if !took.is_zero() {
            t.keep(|| Span::new(STAGES[stage as usize], start, took));
        }
    });
}

/// Run `f` as `stage` of the request at hand.
pub(crate) fn time<T>(stage: Stage, f: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let r = f();
    spent(stage, start, start.elapsed());
    r
}

/// Wait for `f` as `stage` of the request at hand.
pub(crate) async fn wait<T>(stage: Stage, f: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let r = f.await;
    spent(stage, start, start.elapsed());
    r
}

/// The node at `addr` answered the request at hand, sent to it at `start`,
/// and said how it spent its time, if it did.
pub(crate) fn answered_by(addr: &str, start: Instant, timing: Option<&pb::Timing>) {
    let took = start.elapsed();
    let there = There {
        addr: addr.to_string(),
        took: timing.map_or(Duration::ZERO, |t| Duration::from_micros(t.total_us)),
        spent: timing.map_or_else(Spent::default, Spent::from_wire),
    };
    let network = took.saturating_sub(there.took);
    let _ = TIMELINE.try_with(|t| {
        let mut s = t.spent.get();
        s.add(Stage::Network, network);
        t.spent.set(s);
        t.keep(|| {
            // The clocks of two nodes differ, so its time there is put in the
            // middle of the trip.
            let began = start + network / 2;
            let ran = timing.map(|t| Span {
                node: (t.node != 0).then_some(t.node),
                within: t.spans.iter().map(|s| Span::from_wire(s, began)).collect(),
                ..Span::new("run", began, there.took)
            });
            Span {
                sent_to: Some(addr.to_string()),
                within: ran.into_iter().collect(),
                ..Span::new("forward", start, took)
            }
        });
        if let Some(timing) = timing {
            t.spans.borrow_mut().left_out += timing.left_out as usize;
        }
        t.there.replace(Some(there));
    });
}

/// The deadline of the request at hand passed while it waited for `group`.
pub(crate) fn unanswered(group: u32) {
    let _ = TIMELINE.try_with(|t| t.unanswered.set(Some(group)));
}

/// What the request at hand is part of; it is given an id if it has none.
/// Outside a request, nothing.
pub(crate) fn current() -> Trace {
    let given = TIMELINE.try_with(|t| {
        let mut trace = t.trace.get();
        if trace.id == 0 {
            trace.id = new_id();
            t.trace.set(trace);
        }
        trace
    });
    given.unwrap_or_default()
}

/// A random number but 0, from the random keys that std gives each hasher.
pub(crate) fn random() -> u64 {
    let h = std::hash::RandomState::new().build_hasher();
    h.finish().max(1)
}

fn new_id() -> u128 {
    u128::from(random()) << 64 | u128::from(random())
}

/// A request that takes this long is slow (R-OBS-5): well above what a
/// write takes across zones, and about when people notice.
const SLOW: Duration = Duration::from_millis(100);

/// The keyspace and the group of the request that came in the frame `raw`,
/// as far as it has them. A name that is too long to be one is cut short, as
/// a client may send any.
pub(crate) fn target(ctx: &Ctx, raw: &Bytes) -> (Option<String>, Option<u32>) {
    let keyspace = RefCell::new(None);
    let group = match decode_node_frame(raw.clone()) {
        Some(Body::Request(req)) => req.op.as_ref().map(|op| {
            let locate = |k: &str| {
                keyspace.replace(Some(k.chars().take(256).collect()));
                ctx.locate(k)
            };
            wire::request_group(op, ctx.dbs.count(), locate)
        }),
        _ => None,
    };
    (keyspace.take(), group)
}

/// Log, at DEBUG, a request that was slow, though not one that only waited for what
/// it asked to: a timestamp, or news of a change feed. `raw` is the frame it came in, `code` the error it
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
    if !tracing::enabled!(tracing::Level::DEBUG) || !r.slow() {
        return;
    }
    let Some(skipped) = ctx.slow_log.allow() else {
        return;
    };
    let (keyspace, group) = target(ctx, raw);
    let trace = (r.trace.id != 0).then(|| format!("{:032x}", r.trace.id));
    let there = r.there.as_ref();
    // What the other node took is explained by its own stages.
    let here = r
        .took
        .saturating_sub(there.map_or(Duration::ZERO, |t| t.took));
    let ms = |d: Duration| (d.as_secs_f64() * 1e4).round() / 10.0;
    tracing::debug!(
        op = metrics::OPS[op.min(metrics::INVALID)],
        keyspace,
        group,
        ms = ms(r.took),
        stages = r.path.describe(here),
        sent_to = there.map(|t| t.addr.as_str()),
        there_ms = there.map(|t| ms(t.took)),
        there = there.map(|t| t.spent.describe(t.took)),
        no_answer_from_group = r.unanswered,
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
            follow(&m, seven(), async move {
                spent(Stage::Commit, Instant::now(), n * 10 * MS);
                if n == 2 {
                    answered_by(
                        "b:1",
                        Instant::now() - 9 * MS,
                        Some(&pb::Timing {
                            total_us: 6_000,
                            queue_us: 5_000,
                            ..Default::default()
                        }),
                    );
                }
                tokio::time::sleep(if n == 2 { 30 * MS } else { 5 * MS }).await;
                assert_eq!(current().id, 7);
            })
        };
        let (_, r) = follow(&m, seven(), async {
            spent(Stage::Pacing, Instant::now(), MS);
            spent(Stage::Pacing, Instant::now(), MS);
            let (a, b, c) = tokio::join!(part(1), part(2), part(3));
            for (_, p) in [a, b, c] {
                part_done("put", None, p);
            }
        })
        .await;
        let stages: Vec<_> = r.spent.stages().collect();
        assert_eq!(stages, [(Stage::Pacing as usize, 2 * MS)]);
        // The second part took longest, whatever it says it spent.
        assert_eq!(r.path.of(Stage::Commit), 20 * MS);
        let network = r.path.of(Stage::Network);
        assert!(network >= 3 * MS && network < 4 * MS, "{network:?}");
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
        let sent = Spent::from_wire(&r.timing(1));
        assert_eq!(sent.of(Stage::Commit), 20 * MS);
        assert!(r.spans.list.is_empty() && r.timing(1).spans.is_empty());
        assert_eq!(current().id, 0, "outside a request there is none");
        spent(Stage::Read, Instant::now(), MS);
    }

    /// Of a transaction's steps, those that its answer waited for are
    /// followed: the slowest of the first, then the one it led to.
    // spec: R-OBS-5
    #[tokio::test]
    async fn parts_that_follow_each_other_add_up() {
        let m = Metrics::default();
        let part = |stage: Stage, ms: u32| {
            follow(&m, seven(), async move {
                spent(stage, Instant::now(), ms * MS);
                tokio::time::sleep(ms * MS).await;
            })
        };
        let (_, r) = follow(&m, seven(), async {
            let ((_, a), (_, b)) = tokio::join!(part(Stage::Queue, 5), part(Stage::Commit, 30));
            part_done("prepare", Some(1), a);
            part_done("prepare", Some(2), b);
            part_done("forget", Some(2), part(Stage::Order, 10).await.1);
            unanswered(3);
        })
        .await;
        let all: Vec<_> = r.path.stages().map(|(i, d)| (STAGES[i], d)).collect();
        assert_eq!(all, [("commit", 30 * MS), ("order", 10 * MS)]);
        assert_eq!(r.unanswered, Some(3));
    }

    /// A read that waits for its timestamp is not slow, wherever it waits.
    // spec: R-OBS-5, R-CONS-5
    #[tokio::test]
    async fn waiting_for_a_timestamp_is_not_slow_on_any_node() {
        let m = Metrics::default();
        let timing = pb::Timing {
            total_us: 40_000,
            resolve_us: 39_000,
            ..Default::default()
        };
        let (_, r) = follow(&m, seven(), async {
            tokio::time::sleep(41 * MS).await;
            answered_by("b:1", Instant::now() - 41 * MS, Some(&timing));
        })
        .await;
        assert!(r.took >= 41 * MS && r.busy() == r.took - 39 * MS);
        let (_, r) = follow(
            &m,
            seven(),
            wait(Stage::Resolve, tokio::time::sleep(20 * MS)),
        )
        .await;
        assert!(r.busy() < 10 * MS, "{r:?}");
    }

    // spec: R-OBS-5, R-OBS-6
    #[tokio::test]
    async fn a_request_says_what_it_is_part_of() {
        let m = Metrics::default();
        let (ids, r) = follow(&m, Trace::default(), async { (current().id, current().id) }).await;
        assert!(ids.0 != 0 && ids.0 == ids.1 && r.trace.id == ids.0);
        assert_eq!(follow(&m, Trace::default(), async {}).await.1.trace.id, 0);
        assert_ne!(new_id(), new_id());

        let req = |trace: Vec<u8>| pb::Request {
            trace: trace.into(),
            ..Default::default()
        };
        let field = |flags| [vec![7; 16], vec![8; 8], vec![flags]].concat();
        let asked = Trace::of(&req(field(1)), true, false);
        assert_eq!(asked.id.to_be_bytes(), [7; 16]);
        assert_eq!(asked.parent.to_be_bytes(), [8; 8]);
        assert!(asked.sampled == Some(true) && asked.keep);
        // The client does not record it: nor does the server.
        let not = Trace::of(&req(field(0)), true, false);
        assert!(not.sampled == Some(false) && !not.keep && not.id == asked.id);
        // Without a collector there is nothing to keep, but for a node that
        // asks. A client cannot.
        assert!(!Trace::of(&req(field(1)), false, false).keep);
        let mut on = req(vec![]);
        asked.pass_on(&mut on);
        assert_eq!(Trace::of(&on, false, true), asked);
        assert!(!Trace::of(&on, false, false).keep);
        // A malformed one is none.
        for bad in [vec![], vec![1; 5], vec![1; 16], vec![1; 26], vec![0; 25]] {
            assert_eq!(Trace::of(&req(bad), false, false), Trace::default());
        }
        assert_ne!(Trace::of(&req(vec![]), true, false).id, 0);
    }

    fn seven() -> Trace {
        Trace {
            id: 7,
            ..Default::default()
        }
    }

    /// What a request did, also on the node it was sent on to, is kept in
    /// order and with its times.
    // spec: R-OBS-6
    #[tokio::test]
    async fn spans_hold_what_they_consisted_of() {
        let m = Metrics::default();
        let kept = Trace {
            keep: true,
            ..seven()
        };
        let (_, there) = follow(&m, kept, async {
            wait(Stage::Commit, tokio::time::sleep(5 * MS)).await;
        })
        .await;
        let timing = there.timing(2);
        let (_, r) = follow(&m, kept, async {
            let start = Instant::now();
            tokio::time::sleep(10 * MS).await;
            answered_by("b:1", start, Some(&timing));
        })
        .await;
        let [forward] = &r.spans.list[..] else {
            panic!("{r:?}")
        };
        assert_eq!(forward.sent_to.as_deref(), Some("b:1"));
        let run = &forward.within[0];
        assert_eq!((run.node, &*run.name), (Some(2), "run"));
        let commit = &run.within[0];
        assert_eq!(&*commit.name, "commit");
        for (outer, inner) in [(forward, run), (run, commit)] {
            let end = |s: &Span| s.start + s.took;
            assert!(outer.start <= inner.start && end(inner) <= end(outer) + MS);
        }
    }

    /// The most recent are kept, as what took longest ended last.
    // spec: R-OBS-6
    #[tokio::test]
    async fn a_request_keeps_a_limited_number_of_spans() {
        let m = Metrics::default();
        let kept = Trace {
            keep: true,
            ..seven()
        };
        let (_, r) = follow(&m, kept, async {
            for n in 1..=1_000 {
                let part = async { spent(Stage::Read, Instant::now(), n * MS) };
                part_done("put", Some(n), follow(&m, kept, part).await.1);
            }
        })
        .await;
        assert_eq!(r.spans.list.len(), Spans::MOST / 2);
        assert_eq!(r.spans.list.last().unwrap().group, Some(1_000));
        assert_eq!(r.spans.left_out, 2 * (1_000 - Spans::MOST / 2));
    }
}
