//! What a node counts and measures (R-OBS-1): latency by operation, errors
//! by operation and code, and each group's replication state.
//! [`crate::prometheus`] renders it.
//!
//! Recording costs a few relaxed atomic adds and no allocation (R-EXEC-2).
//! Each thread records into its own shard, so threads serving requests do
//! not contend on the same cache lines; rendering sums the shards.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use prometheus_client::metrics::MetricType;
use zeta_core::Error;
use zeta_proto::pb::request::Op;

use crate::logs::Limiter;
use crate::prometheus::{Page, Value};
use crate::trace::{STAGES, Spent};

/// Operation names, the `op` label. The last is a request without a
/// decodable operation.
pub const OPS: [&str; 22] = [
    "create_keyspace",
    "create_index",
    "put",
    "add_keys",
    "remove_keys",
    "delete",
    "get",
    "get_by",
    "scan",
    "txn",
    "register_session",
    "increment",
    "topology",
    "changes",
    "nodes",
    "get_many",
    "batch",
    "delete_range",
    "set_ttl",
    "shards",
    "read_point",
    "invalid",
];

/// The index into [`OPS`] of a request's operation.
pub fn op_index(op: Option<&Op>) -> usize {
    match op {
        Some(Op::CreateKeyspace(_)) => 0,
        Some(Op::CreateIndex(_)) => 1,
        Some(Op::Put(_)) => 2,
        Some(Op::AddKeys(_)) => 3,
        Some(Op::RemoveKeys(_)) => 4,
        Some(Op::Delete(_)) => 5,
        Some(Op::Get(_)) => 6,
        Some(Op::GetBy(_)) => 7,
        Some(Op::Scan(_)) => 8,
        Some(Op::Txn(_)) => 9,
        Some(Op::RegisterSession(_)) => 10,
        Some(Op::Increment(_)) => 11,
        Some(Op::Topology(_)) => 12,
        Some(Op::Changes(_)) => 13,
        Some(Op::Nodes(_)) => 14,
        Some(Op::GetMany(_)) => 15,
        Some(Op::Batch(_)) => 16,
        Some(Op::DeleteRange(_)) => 17,
        Some(Op::SetTtl(_)) => 18,
        Some(Op::Shards(_)) => 19,
        Some(Op::ReadPoint(_)) => 20,
        None => INVALID,
    }
}

/// The index of a request without a decodable operation.
pub const INVALID: usize = OPS.len() - 1;

/// Error codes, the `code` label, indexed by the wire's `ErrorCode`.
const CODES: [&str; 20] = [
    "unspecified",
    "keyspace_not_found",
    "index_not_found",
    "already_exists",
    "not_found",
    "condition_failed",
    "unique_violation",
    "limit_exceeded",
    "invalid_argument",
    "overloaded",
    "deadline_exceeded",
    "unavailable",
    "storage",
    "corruption",
    "not_leader",
    "session_expired",
    "out_of_range",
    "snapshot_expired",
    "not_resolved",
    "cursor_expired",
];

/// An error's name, as the `code` label has it. One that this build does not
/// know is unspecified.
pub fn code_name(code: i32) -> &'static str {
    CODES[code_index(code)]
}

fn code_index(code: i32) -> usize {
    let i = usize::try_from(code).ok().filter(|&i| i < CODES.len());
    i.unwrap_or(0)
}

/// Upper bounds of the buckets of every histogram, in nanoseconds: 10 µs,
/// about what a read from memory takes, to 10 s, in steps of 1, 2.5 and 5.
/// One set for all, so that they can be compared and added up.
pub const BOUNDS_NS: [u64; 19] = [
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
];

/// Durations, counted by bucket.
#[derive(Debug, Default)]
pub struct Histogram {
    /// One count per bucket of [`BOUNDS_NS`], plus one for longer.
    buckets: [AtomicU64; BOUNDS_NS.len() + 1],
    sum_ns: AtomicU64,
}

impl Histogram {
    pub fn observe(&self, took: Duration) {
        let ns = u64::try_from(took.as_nanos()).unwrap_or(u64::MAX);
        let b = BOUNDS_NS.partition_point(|&bound| bound < ns);
        self.buckets[b].fetch_add(1, Ordering::Relaxed);
        self.sum_ns.fetch_add(ns, Ordering::Relaxed);
    }
}

/// What one or more histograms held when read.
#[derive(Default, Debug)]
pub struct Totals {
    pub buckets: [u64; BOUNDS_NS.len() + 1],
    pub sum_ns: u64,
}

impl Totals {
    pub fn add(&mut self, h: &Histogram) {
        for (b, n) in self.buckets.iter_mut().zip(&h.buckets) {
            *b += n.load(Ordering::Relaxed);
        }
        self.sum_ns += h.sum_ns.load(Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }
}

/// Shards: threads beyond this many share them, which costs contention,
/// not correctness.
const SHARDS: usize = 16;

/// One `T` for each thread that records, on cache lines of its own.
#[derive(Debug)]
pub struct Sharded<T>(Box<[Padded<T>]>);

#[repr(align(128))]
#[derive(Debug, Default)]
struct Padded<T>(T);

impl<T: Default> Default for Sharded<T> {
    fn default() -> Self {
        Sharded((0..SHARDS).map(|_| Padded::default()).collect())
    }
}

impl<T> Sharded<T> {
    /// This thread's.
    pub fn here(&self) -> &T {
        &self.0[shard_index()].0
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.0.iter().map(|p| &p.0)
    }
}

impl Sharded<Histogram> {
    pub fn totals(&self) -> Totals {
        let mut t = Totals::default();
        self.iter().for_each(|h| t.add(h));
        t
    }
}

#[derive(Default)]
struct OpCounts {
    took: Histogram,
    errors: [AtomicU64; CODES.len()],
}

/// Request metrics, shared by every thread that serves requests.
#[derive(Default)]
pub struct Metrics {
    ops: Sharded<[OpCounts; OPS.len()]>,
    stages: Sharded<[Histogram; STAGES.len()]>,
}

/// The shard this thread records into, assigned on first use.
fn shard_index() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static INDEX: Cell<usize> = const { Cell::new(usize::MAX) };
    }
    INDEX.with(|i| {
        if i.get() == usize::MAX {
            i.set(NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS);
        }
        i.get()
    })
}

impl Metrics {
    /// Count one request of operation `op` that took `took`, and failed
    /// with error code `code` (the wire's `ErrorCode`) if `Some`.
    pub fn record(&self, op: usize, took: Duration, code: Option<i32>) {
        let c = &self.ops.here()[op.min(INVALID)];
        c.took.observe(took);
        if let Some(code) = code {
            c.errors[code_index(code)].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Count the stages a request, or a part of one, went through.
    pub(crate) fn record_stages(&self, spent: &Spent) {
        let stages = self.stages.here();
        for (i, took) in spent.stages() {
            stages[i].observe(took);
        }
    }

    /// Append the request metrics. Operations never seen are left out.
    pub fn render(&self, page: &mut Page) {
        page.family(
            "zeta_request_duration_seconds",
            MetricType::Histogram,
            "Time from reading a request off its connection to its reply, by operation, \
             without what it asked to wait for: a timestamp, or news of a change feed. \
             One that another node forwarded counts at both.",
        );
        let mut errors = [[0u64; CODES.len()]; OPS.len()];
        let mut used = [false; OPS.len()];
        for (op, name) in OPS.iter().enumerate() {
            let mut took = Totals::default();
            for ops in self.ops.iter() {
                let c = &ops[op];
                took.add(&c.took);
                for (sum, n) in errors[op].iter_mut().zip(&c.errors) {
                    *sum += n.load(Ordering::Relaxed);
                }
            }
            used[op] = took.count() > 0;
            if used[op] {
                page.sample(&[("op", name)], Value::Histogram(took));
            }
        }
        let name = "zeta_request_stage_duration_seconds";
        page.family(
            name,
            MetricType::Histogram,
            "How long requests spent in each stage, each counted in those it went through \
             (R-OBS-4). The writes of a batch and the steps of a transaction count one by one.",
        );
        for (i, stage) in STAGES.iter().enumerate() {
            let mut took = Totals::default();
            self.stages.iter().for_each(|s| took.add(&s[i]));
            if took.count() > 0 {
                page.sample(&[("stage", stage)], Value::Histogram(took));
            }
        }
        page.family(
            "zeta_request_errors_total",
            MetricType::Counter,
            "Requests answered with an error, by operation and code.",
        );
        // Those that have not happened too, for an operation in use: Prometheus
        // sees no increase in a series that starts at the first error.
        for (op, name) in OPS.iter().enumerate().filter(|(op, _)| used[*op]) {
            for (code, n) in CODES.iter().zip(errors[op]) {
                let labels: [(_, &dyn std::fmt::Display); 2] = [("op", name), ("code", code)];
                page.sample(&labels, n);
            }
        }
    }
}

/// Why a request was refused with `Overloaded` (R-LAT-2), or a write was.
#[derive(Clone, Copy)]
pub enum Refused {
    /// The node has its most client connections.
    Connections,
    /// It has its most requests in hand.
    Requests,
    /// The replica threads' queues are full.
    Queue,
    /// Writes waiting take their most memory.
    WaitingBytes,
    /// Storage is so far behind that the write would wait too long.
    Pacing,
    /// Its most change feed pages are being read.
    FeedReads,
    /// Too much waits to be sent to the group's leader.
    Forwarding,
    /// Too much is in the log that a majority does not hold yet.
    Replication,
    /// Its most transactions across groups are under way.
    Transactions,
    /// A connection has too many bytes of answers waiting to be sent.
    Unsent,
}

/// The `reason` label of each [`Refused`], in its order.
pub const REFUSED: [&str; 10] = [
    "connections",
    "requests",
    "queue",
    "waiting_bytes",
    "pacing",
    "feed_reads",
    "forwarding",
    "replication",
    "transactions",
    "unsent",
];

/// Why a Raft message to or from another node was dropped. Raft sends
/// again what it still needs.
#[derive(Clone, Copy)]
pub enum Dropped {
    /// The node it was for could not be reached.
    Unreachable,
    /// Too much waits to be sent to that node.
    SendQueue,
    /// Too much waits for this node's replica thread.
    ReceiveQueue,
    /// The sender's clock is too far ahead (R-TXN-7).
    ClockAhead,
}

/// The `reason` label of each [`Dropped`], in its order.
pub const DROPPED: [&str; 4] = ["unreachable", "send_queue", "receive_queue", "clock_ahead"];

/// Whom bytes are exchanged with, the `link` label.
#[derive(Clone, Copy)]
pub enum Link {
    Clients,
    Nodes,
}

/// The `link` label of each [`Link`], in its order.
pub const LINKS: [&str; 2] = ["clients", "nodes"];

/// Bytes read from and written to connections, by [`Link`].
#[derive(Debug, Default)]
pub struct Traffic {
    pub received: [AtomicU64; LINKS.len()],
    pub sent: [AtomicU64; LINKS.len()],
}

/// Records that scans read, and those of them that they returned.
#[derive(Debug, Default)]
pub struct Scans {
    pub visited: AtomicU64,
    pub returned: AtomicU64,
}

impl Sharded<Scans> {
    pub fn count(&self, visited: usize, returned: usize) {
        let here = self.here();
        here.visited.fetch_add(visited as u64, Ordering::Relaxed);
        here.returned.fetch_add(returned as u64, Ordering::Relaxed);
    }
}

impl Sharded<Traffic> {
    pub fn received(&self, link: Link, bytes: usize) {
        self.here().received[link as usize].fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn sent(&self, link: Link, bytes: usize) {
        self.here().sent[link as usize].fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

/// Node-wide gauges and counters that the replica, storage and network
/// threads update with relaxed atomic stores (R-OBS-1).
pub struct Gauges {
    /// Nanoseconds each replica thread spent on its passes, rather than
    /// waiting for input.
    pub replica_busy_ns: Vec<AtomicU64>,
    /// Nanoseconds the storage workers spent on flushes, and on
    /// compactions, summed over the workers.
    pub flush_ns: AtomicU64,
    pub compaction_ns: AtomicU64,
    refused: [AtomicU64; REFUSED.len()],
    refusing: [Limiter; REFUSED.len()],
    dropped: [AtomicU64; DROPPED.len()],
    pub traffic: Sharded<Traffic>,
    pub scans: Sharded<Scans>,
    /// Requests sent on to the leader of their group.
    pub forwarded: AtomicU64,
    /// Strong scans that this node served without leading their group.
    pub followed: AtomicU64,
    /// Times a connection was not read further until one of its requests
    /// was answered.
    pub conn_waits: AtomicU64,
    /// Attempts at transactions across groups started again.
    pub cross_retries: AtomicU64,
}

impl Gauges {
    pub fn new(threads: usize) -> Gauges {
        Gauges {
            replica_busy_ns: (0..threads).map(|_| AtomicU64::new(0)).collect(),
            flush_ns: AtomicU64::new(0),
            compaction_ns: AtomicU64::new(0),
            refused: Default::default(),
            refusing: std::array::from_fn(|_| Limiter::every(10)),
            dropped: Default::default(),
            traffic: Sharded::default(),
            scans: Sharded::default(),
            forwarded: AtomicU64::new(0),
            followed: AtomicU64::new(0),
            conn_waits: AtomicU64::new(0),
            cross_retries: AtomicU64::new(0),
        }
    }

    /// Refuse a request: counted, logged now and then, and the error to
    /// answer it with.
    pub fn refuse(&self, why: Refused, retry_after_ms: Option<u32>) -> Error {
        self.refused[why as usize].fetch_add(1, Ordering::Relaxed);
        if let Some(skipped) = self.refusing[why as usize].allow() {
            tracing::warn!(
                reason = REFUSED[why as usize],
                refused = skipped + 1,
                "refusing requests: a limit is reached"
            );
        }
        Error::Overloaded { retry_after_ms }
    }

    pub fn dropped(&self, why: Dropped) {
        self.dropped[why as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// How many were refused, by reason.
    pub fn refusals(&self) -> impl Iterator<Item = (&'static str, u64)> {
        let counts = self.refused.iter().map(|n| n.load(Ordering::Relaxed));
        REFUSED.into_iter().zip(counts)
    }

    /// How many messages were dropped, by reason.
    pub fn drops(&self) -> impl Iterator<Item = (&'static str, u64)> {
        let counts = self.dropped.iter().map(|n| n.load(Ordering::Relaxed));
        DROPPED.into_iter().zip(counts)
    }
}

/// A group's replication state as its replica thread last published it,
/// for the admin endpoint.
#[derive(Default)]
pub struct GroupStatus {
    /// When this node, as leader, last served a `session` or `bounded`
    /// read as a strong one because the group was not resolved far
    /// enough, in milliseconds of wall time; 0 if never (E-0154).
    pub stale_reads_at: AtomicU64,
    /// The log index that a scan here last waited for in vain (R-HA-7).
    pub missed: AtomicU64,
    /// Woken after the group wrote anything, for change feeds that wait for
    /// something new. `write_mark` is the database's when it last was.
    pub written: tokio::sync::Notify,
    pub write_mark: AtomicU64,
    /// For strong reads of the group, once it is ordered, that do not go through its thread.
    pub order_reads: std::sync::OnceLock<std::sync::Arc<zeta_replica::order::Reads>>,
    pub term: AtomicU64,
    pub commit: AtomicU64,
    pub applied: AtomicU64,
    pub last_index: AtomicU64,
    pub lease: AtomicU64,
    /// The directory version whose keyspaces the replica has installed
    /// (R-PART-6).
    pub catalog: AtomicU64,
    /// Bytes of its entries this node's log holds, and snapshots of the
    /// group it installed since it started. Updated once a tick.
    pub log_bytes: AtomicU64,
    pub snapshots_installed: AtomicU64,
    /// The highest commit index a leader's append or heartbeat carried.
    pub leader_commit: AtomicU64,
    /// When the first append or heartbeat arrived, in nanoseconds on the
    /// server's clock, plus one; 0 if none has.
    pub contact_since: AtomicU64,
    /// 1 once this node's replica is a voter of the group, or a learner of
    /// the meta group, and the only one of its slot (E-0114).
    pub member: AtomicU64,
    /// The version of its placement that the group has carried out, as this
    /// node last knew as its leader, 0 if it has not (R-PART-7).
    pub placed: AtomicU64,
    /// The group's voters and learners as this node knows them, updated
    /// when they change.
    pub members: std::sync::Mutex<(Vec<u64>, Vec<u64>)>,
    /// While this node leads the group: the members it heard from
    /// recently, itself included. Updated once a tick.
    pub live: std::sync::Mutex<Vec<u64>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rendered(m: &Metrics) -> String {
        let mut page = Page::default();
        m.render(&mut page);
        page.finish()
    }

    // spec: R-OBS-1
    #[test]
    fn renders_cumulative_buckets_and_errors() {
        let m = Metrics::default();
        m.record(6, Duration::from_micros(80), None);
        m.record(6, Duration::from_micros(300), None);
        m.record(6, Duration::from_secs(20), Some(9));
        // From another thread, so another shard: the counts add up.
        std::thread::scope(|s| {
            s.spawn(|| m.record(6, Duration::from_micros(300), Some(9)));
        });
        let out = rendered(&m);
        assert!(out.contains("zeta_request_duration_seconds_bucket{op=\"get\",le=\"0.0001\"} 1\n"));
        assert!(
            out.contains("zeta_request_duration_seconds_bucket{op=\"get\",le=\"0.00025\"} 1\n")
        );
        assert!(out.contains("zeta_request_duration_seconds_bucket{op=\"get\",le=\"0.0005\"} 3\n"));
        assert!(out.contains("zeta_request_duration_seconds_bucket{op=\"get\",le=\"10\"} 3\n"));
        assert!(out.contains("zeta_request_duration_seconds_bucket{op=\"get\",le=\"+Inf\"} 4\n"));
        assert!(out.contains("zeta_request_duration_seconds_sum{op=\"get\"} 20.00068\n"));
        assert!(out.contains("zeta_request_duration_seconds_count{op=\"get\"} 4\n"));
        assert!(out.contains("zeta_request_errors_total{op=\"get\",code=\"overloaded\"} 2\n"));
        // Operations never seen are left out.
        assert!(!out.contains("op=\"put\""));
    }

    #[test]
    fn labels_match_the_wire() {
        use zeta_proto::pb::ErrorCode;
        for (i, name) in CODES.iter().enumerate() {
            let code = ErrorCode::try_from(i as i32).unwrap();
            let wire = code.as_str_name().to_lowercase();
            assert_eq!(wire.trim_start_matches("error_code_"), *name);
        }
        assert!(ErrorCode::try_from(CODES.len() as i32).is_err());
        // An unknown code counts as unspecified.
        let m = Metrics::default();
        m.record(0, Duration::ZERO, Some(99));
        let out = rendered(&m);
        assert!(out.contains("code=\"unspecified\"} 1"), "{out}");
    }
}
