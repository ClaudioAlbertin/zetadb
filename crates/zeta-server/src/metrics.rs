//! Prometheus metrics (R-OBS-1): a latency histogram per operation, errors
//! by operation and code, and each range's replication state, rendered in
//! Prometheus's text format by the admin endpoint (R-WIRE-3).
//!
//! Recording costs a few relaxed atomic adds and no allocation (R-EXEC-2).
//! Each thread records into its own shard, so threads serving requests do
//! not contend on the same cache lines; rendering sums the shards.

use std::cell::Cell;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use zeta_proto::pb::request::Op;

/// Operation names, the `op` label. The last is a request without a
/// decodable operation.
pub const OPS: [&str; 21] = [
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
    "add",
    "topology",
    "cross",
    "changes",
    "nodes",
    "get_many",
    "write_many",
    "delete_range",
    "set_ttl",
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
        Some(Op::Add(_)) => 11,
        Some(Op::Topology(_)) => 12,
        Some(Op::Cross(_)) => 13,
        Some(Op::Changes(_)) => 14,
        Some(Op::Nodes(_)) => 15,
        Some(Op::GetMany(_)) => 16,
        Some(Op::WriteMany(_)) => 17,
        Some(Op::DeleteRange(_)) => 18,
        Some(Op::SetTtl(_)) => 19,
        None => INVALID,
    }
}

/// The index of a request without a decodable operation.
pub const INVALID: usize = OPS.len() - 1;

/// Error codes, the `code` label, indexed by the wire's `ErrorCode`.
const CODES: [&str; 22] = [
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
    "conflict",
    "locked",
    "snapshot_expired",
    "not_resolved",
    "cursor_expired",
];

/// Upper bounds of the latency buckets, in microseconds: 100 µs to 10 s,
/// in steps of 1, 2.5 and 5.
const BOUNDS_US: [u64; 16] = [
    100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000,
    1_000_000, 2_500_000, 5_000_000, 10_000_000,
];

/// Shards: threads beyond this many share them, which costs contention,
/// not correctness.
const SHARDS: usize = 16;

#[derive(Default)]
struct OpCounts {
    /// One count per bucket of [`BOUNDS_US`], plus one for slower.
    buckets: [AtomicU64; BOUNDS_US.len() + 1],
    sum_us: AtomicU64,
    errors: [AtomicU64; CODES.len()],
}

/// One thread's counts, on cache lines of its own.
#[repr(align(128))]
#[derive(Default)]
struct Shard {
    ops: [OpCounts; OPS.len()],
}

/// Request metrics, shared by every thread that serves requests.
pub struct Metrics {
    shards: Box<[Shard]>,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            shards: (0..SHARDS).map(|_| Shard::default()).collect(),
        }
    }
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
        let c = &self.shards[shard_index()].ops[op.min(INVALID)];
        let us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        let b = BOUNDS_US.partition_point(|&bound| bound < us);
        c.buckets[b].fetch_add(1, Ordering::Relaxed);
        c.sum_us.fetch_add(us, Ordering::Relaxed);
        if let Some(code) = code {
            // A code this build does not know counts as unspecified.
            let i = usize::try_from(code)
                .ok()
                .filter(|&i| i < CODES.len())
                .unwrap_or(0);
            c.errors[i].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Append the request metrics in Prometheus's text format. Operations
    /// never seen are left out.
    pub fn render(&self, out: &mut String) {
        out.push_str(
            "# HELP zeta_request_duration_seconds Time from reading a request off its connection to its reply, by operation.\n\
             # TYPE zeta_request_duration_seconds histogram\n",
        );
        let mut errors = Vec::new();
        for (op, name) in OPS.iter().enumerate() {
            let mut buckets = [0u64; BOUNDS_US.len() + 1];
            let mut sum_us = 0u64;
            for s in self.shards.iter() {
                let c = &s.ops[op];
                for (b, n) in buckets.iter_mut().zip(&c.buckets) {
                    *b += n.load(Ordering::Relaxed);
                }
                sum_us += c.sum_us.load(Ordering::Relaxed);
                for (code, n) in c.errors.iter().enumerate() {
                    let n = n.load(Ordering::Relaxed);
                    if n > 0 {
                        errors.push((op, code, n));
                    }
                }
            }
            let count: u64 = buckets.iter().sum();
            if count == 0 {
                continue;
            }
            let mut cumulative = 0;
            for (b, n) in buckets.iter().enumerate() {
                cumulative += n;
                let le = match BOUNDS_US.get(b) {
                    Some(&us) => format_seconds(us),
                    None => "+Inf".to_string(),
                };
                let _ = writeln!(
                    out,
                    "zeta_request_duration_seconds_bucket{{op=\"{name}\",le=\"{le}\"}} {cumulative}"
                );
            }
            let _ = writeln!(
                out,
                "zeta_request_duration_seconds_sum{{op=\"{name}\"}} {}",
                format_seconds(sum_us)
            );
            let _ = writeln!(
                out,
                "zeta_request_duration_seconds_count{{op=\"{name}\"}} {count}"
            );
        }
        out.push_str(
            "# HELP zeta_request_errors_total Requests answered with an error, by operation and code.\n\
             # TYPE zeta_request_errors_total counter\n",
        );
        // Several shards saw the same pair: add them up.
        errors.sort_unstable();
        let mut i = 0;
        while i < errors.len() {
            let (op, code, mut n) = errors[i];
            i += 1;
            while i < errors.len() && errors[i].0 == op && errors[i].1 == code {
                n += errors[i].2;
                i += 1;
            }
            let _ = writeln!(
                out,
                "zeta_request_errors_total{{op=\"{}\",code=\"{}\"}} {n}",
                OPS[op], CODES[code]
            );
        }
    }
}

/// Microseconds as seconds, exactly, without trailing zeros.
pub fn format_seconds(us: u64) -> String {
    let (s, frac) = (us / 1_000_000, us % 1_000_000);
    if frac == 0 {
        return s.to_string();
    }
    let f = format!("{frac:06}");
    format!("{s}.{}", f.trim_end_matches('0'))
}

/// Node-wide gauges and counters that the replica, storage and network
/// threads update with relaxed atomic stores (R-OBS-1).
pub struct Gauges {
    /// Each replica thread's input queue as it last drained it: how many
    /// inputs were waiting.
    pub queue_depth: Vec<AtomicU64>,
    /// Nanoseconds the storage workers spent on background work (flushes
    /// and merges), summed over the workers.
    pub storage_busy_ns: AtomicU64,
    /// Writes that write pacing delayed (R-LAT-4), and how long in all.
    pub paced: AtomicU64,
    pub paced_ns: AtomicU64,
}

impl Gauges {
    pub fn new(threads: usize) -> Gauges {
        Gauges {
            queue_depth: (0..threads).map(|_| AtomicU64::new(0)).collect(),
            storage_busy_ns: AtomicU64::new(0),
            paced: AtomicU64::new(0),
            paced_ns: AtomicU64::new(0),
        }
    }
}

/// A range's replication state as its replica thread last published it,
/// for the admin endpoint.
#[derive(Default)]
pub struct RangeStatus {
    /// When this node, as leader, last served a `session` or `bounded`
    /// read as a strong one because the range was not resolved far
    /// enough, in milliseconds of wall time; 0 if never (E-0154).
    pub stale_reads_at: AtomicU64,
    pub term: AtomicU64,
    pub commit: AtomicU64,
    pub applied: AtomicU64,
    pub last_index: AtomicU64,
    pub lease: AtomicU64,
    /// The highest commit index a leader's append or heartbeat carried.
    pub leader_commit: AtomicU64,
    /// When the first append or heartbeat arrived, in nanoseconds on the
    /// server's clock, plus one; 0 if none has.
    pub contact_since: AtomicU64,
    /// 1 once this node's replica is a voter of the range, and the only
    /// one of its slot (E-0114).
    pub member: AtomicU64,
    /// The range's voters and learners as this node knows them, updated
    /// when they change.
    pub members: std::sync::Mutex<(Vec<u64>, Vec<u64>)>,
    /// While this node leads the range: the members it heard from
    /// recently, itself included. Updated once a tick.
    pub live: std::sync::Mutex<Vec<u64>>,
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let mut out = String::new();
        m.render(&mut out);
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
        let mut out = String::new();
        m.render(&mut out);
        assert!(out.contains("code=\"unspecified\"} 1"), "{out}");
    }

    #[test]
    fn formats_seconds_exactly() {
        assert_eq!(format_seconds(100), "0.0001");
        assert_eq!(format_seconds(2_500_000), "2.5");
        assert_eq!(format_seconds(10_000_000), "10");
        assert_eq!(format_seconds(0), "0");
    }
}
