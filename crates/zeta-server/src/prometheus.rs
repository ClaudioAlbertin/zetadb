//! The metrics page (R-OBS-1), in Prometheus's text format.
//!
//! Names follow its conventions: a `zeta_` prefix, base units (seconds,
//! bytes), `_total` for what only grows, and nothing an average or a
//! quantile was already taken of, so that nodes can be added up. A label
//! has few values, known in advance: an operation, a reason, a range. Keys,
//! keyspaces, sessions and clients are never one, as there is no limit to
//! how many there are.

use std::fmt::{Display, Write as _};
use std::sync::atomic::{AtomicU64, Ordering};

use zeta_core::{hlc, layout};

use crate::admin::readiness;
use crate::ctx::Ctx;
use crate::export;
use crate::metrics::{BOUNDS_NS, LINKS, RangeStatus, Totals, Traffic};
use crate::process;
use crate::vfs::Disk;

/// Builds the page.
pub struct Page {
    out: String,
}

type Labels<'a> = [(&'a str, &'a dyn Display)];

impl Page {
    pub fn new() -> Page {
        Page {
            out: String::with_capacity(32 << 10),
        }
    }

    pub fn finish(self) -> String {
        self.out
    }

    /// Start a metric: all its samples follow.
    pub fn family(&mut self, name: &str, kind: &str, help: &str) {
        let _ = writeln!(self.out, "# HELP {name} {help}\n# TYPE {name} {kind}");
    }

    pub fn sample(&mut self, name: &str, labels: &Labels<'_>, value: impl Display) {
        self.out.push_str(name);
        for (i, (label, v)) in labels.iter().enumerate() {
            let _ = write!(self.out, "{}{label}=\"", if i == 0 { '{' } else { ',' });
            for c in v.to_string().chars() {
                match c {
                    '\\' => self.out.push_str("\\\\"),
                    '"' => self.out.push_str("\\\""),
                    '\n' => self.out.push_str("\\n"),
                    c => self.out.push(c),
                }
            }
            self.out.push('"');
        }
        let end = if labels.is_empty() { "" } else { "}" };
        let _ = writeln!(self.out, "{end} {value}");
    }

    pub fn gauge(&mut self, name: &str, help: &str, value: impl Display) {
        self.family(name, "gauge", help);
        self.sample(name, &[], value);
    }

    pub fn counter(&mut self, name: &str, help: &str, value: impl Display) {
        self.family(name, "counter", help);
        self.sample(name, &[], value);
    }

    /// One series of a histogram.
    pub fn histogram(&mut self, name: &str, labels: &Labels<'_>, t: &Totals) {
        let bucket = format!("{name}_bucket");
        let mut below = 0;
        for (i, n) in t.buckets.iter().enumerate() {
            below += n;
            let le = match BOUNDS_NS.get(i) {
                Some(&ns) => format_seconds(ns),
                None => "+Inf".to_string(),
            };
            let mut labels = labels.to_vec();
            labels.push(("le", &le));
            self.sample(&bucket, &labels, below);
        }
        let sum = format_seconds(t.sum_ns);
        self.sample(&format!("{name}_sum"), labels, sum);
        self.sample(&format!("{name}_count"), labels, below);
    }
}

/// Nanoseconds as seconds, exactly, without trailing zeros.
pub fn format_seconds(ns: u64) -> String {
    let (s, frac) = (ns / 1_000_000_000, ns % 1_000_000_000);
    if frac == 0 {
        return s.to_string();
    }
    let f = format!("{frac:09}");
    format!("{s}.{}", f.trim_end_matches('0'))
}

fn millis(ms: u64) -> String {
    format_seconds(ms.saturating_mul(1_000_000))
}

/// The page for this node.
pub(crate) fn render(ctx: &Ctx) -> String {
    let mut page = Page::new();
    node(ctx, &mut page);
    ctx.metrics.render(&mut page);
    limits(ctx, &mut page);
    work(ctx, &mut page);
    network(ctx, &mut page);
    ranges(ctx, &mut page);
    disks(ctx, &mut page);
    storage(ctx, &mut page);
    page.finish()
}

/// What this node is, and whether it is well.
fn node(ctx: &Ctx, page: &mut Page) {
    page.family("zeta_build_info", "gauge", "The server's version.");
    let version = env!("CARGO_PKG_VERSION");
    page.sample("zeta_build_info", &[("version", &version)], 1);
    page.family(
        "zeta_node_info",
        "gauge",
        "This node's id, and the zone it runs in, empty if unknown (R-K8S-3).",
    );
    let zone = ctx.cfg.zone.as_deref().unwrap_or_default();
    let labels: [(_, &dyn Display); 2] = [("node", &ctx.cfg.id), ("zone", &zone)];
    page.sample("zeta_node_info", &labels, 1);
    page.gauge(
        "zeta_ready",
        "Whether the node is ready to serve, as /readyz says (R-K8S-5).",
        u8::from(readiness(ctx).is_ok()),
    );
    page.gauge(
        "zeta_recovering_ranges",
        "With --ack memory, this node's ranges still recovering from an unclean stop; \
         the node is not ready until it is 0 (R-STOR-3).",
        ctx.recovering_ranges(),
    );
    page.gauge(
        "process_start_time_seconds",
        "When the server started, in seconds since the Unix epoch.",
        millis(ctx.started_ms),
    );
    let cpu = process::cpu_time().as_nanos() as u64;
    page.counter(
        "process_cpu_seconds_total",
        "Processor time the server has used, on all cores.",
        format_seconds(cpu),
    );
    page.gauge(
        "zeta_cpus",
        "Cores the server may use: its CPU limit, in a container.",
        std::thread::available_parallelism().map_or(1, |n| n.get()),
    );
    if let Some(bytes) = process::resident_bytes() {
        let help = "Memory the server holds, its caches included.";
        page.gauge("process_resident_memory_bytes", help, bytes);
    }
    if let Some(n) = process::open_files() {
        let help = "Files and connections the server has open.";
        page.gauge("process_open_fds", help, n);
    }
    if let Some(n) = process::max_open_files() {
        let help = "Files and connections it may have open.";
        page.gauge("process_max_fds", help, n);
    }
}

/// What the node refuses, and how close it is to refusing (R-LAT-2).
fn limits(ctx: &Ctx, page: &mut Page) {
    let g = &ctx.gauges;
    let name = "zeta_refused_total";
    page.family(
        name,
        "counter",
        "Requests this node refused as overloaded, and steps of larger ones, by which limit \
         it had reached.",
    );
    for (reason, n) in g.refusals() {
        page.sample(name, &[("reason", &reason)], n);
    }
    let conns = ctx.cfg.max_client_conns;
    page.gauge(
        "zeta_client_connections",
        "Connections from clients.",
        conns.saturating_sub(ctx.client_conns.available_permits()),
    );
    page.gauge(
        "zeta_client_max_connections",
        "How many there may be (--max-connections).",
        conns,
    );
    page.gauge(
        "zeta_requests",
        "Requests being worked on, those that other nodes forwarded included.",
        ctx.requests.load(Ordering::Relaxed),
    );
    page.gauge(
        "zeta_max_requests",
        "How many there may be (--max-requests).",
        ctx.cfg.input_queue,
    );
    page.gauge(
        "zeta_waiting_bytes",
        "Bytes of requests waiting for a replica thread, and of writes held back until \
         storage keeps up.",
        ctx.admission.bytes.load(Ordering::Relaxed),
    );
    page.gauge(
        "zeta_waiting_max_bytes",
        "How many there may be (--max-waiting-size).",
        ctx.admission.max_bytes,
    );
    page.gauge(
        "zeta_feed_reads",
        "Change feed pages being read.",
        ctx.feed_reads.load(Ordering::Relaxed),
    );
    page.gauge(
        "zeta_feed_max_reads",
        "How many there may be (--max-feed-reads).",
        ctx.cfg.max_feed_reads,
    );
    page.counter(
        "zeta_connection_waits_total",
        "Times a connection had its most requests in hand (--max-requests-per-connection), \
         and was not read further until one was answered.",
        g.conn_waits.load(Ordering::Relaxed),
    );
}

/// The links to clients and to the other nodes.
fn network(ctx: &Ctx, page: &mut Page) {
    let g = &ctx.gauges;
    let relaxed = Ordering::Relaxed;
    let sum = |get: fn(&Traffic) -> &[AtomicU64; 2]| {
        let mut n = [0; 2];
        for t in g.traffic.iter() {
            for (n, x) in n.iter_mut().zip(get(t)) {
                *n += x.load(relaxed);
            }
        }
        LINKS.into_iter().zip(n)
    };
    let name = "zeta_network_received_bytes_total";
    page.family(
        name,
        "counter",
        "Bytes received from clients and from nodes.",
    );
    for (link, n) in sum(|t| &t.received) {
        page.sample(name, &[("link", &link)], n);
    }
    let name = "zeta_network_sent_bytes_total";
    page.family(name, "counter", "Bytes sent to clients and to nodes.");
    for (link, n) in sum(|t| &t.sent) {
        page.sample(name, &[("link", &link)], n);
    }
    page.counter(
        "zeta_forwarded_requests_total",
        "Requests, and steps of cross-range transactions, that this node sent on to the \
         leader of their range.",
        g.forwarded.load(relaxed),
    );
    let mut links = ctx.links.clone();
    let learned = ctx.book.snapshot();
    links.extend(learned.into_iter().map(|(slot, (_, p))| (slot, p.up)));
    // A node taken out for good is not missing.
    let removed = ctx.dbs[layout::META_RANGE as usize].removed_nodes();
    links.retain(|slot, _| !removed.contains(slot));
    let name = "zeta_peer_connected";
    page.family(
        name,
        "gauge",
        "Whether this node is connected to each of the others.",
    );
    for (slot, up) in links {
        page.sample(name, &[("peer", &slot)], u8::from(up.load(relaxed)));
    }
    let name = "zeta_peer_messages_dropped_total";
    page.family(
        name,
        "counter",
        "Replication messages to and from other nodes that were dropped. What is still \
         needed is sent again.",
    );
    for (reason, n) in g.drops() {
        page.sample(name, &[("reason", &reason)], n);
    }
}

/// What the node is working on.
fn work(ctx: &Ctx, page: &mut Page) {
    page.gauge(
        "zeta_queued_requests",
        "Requests waiting for a replica thread to take them.",
        ctx.admission.count.load(Ordering::Relaxed),
    );
    let g = &ctx.gauges;
    page.family(
        "zeta_replica_thread_busy_seconds_total",
        "counter",
        "Time each replica thread spent working: at one second per second, it is what \
         holds up the writes of its ranges.",
    );
    for (t, busy) in g.replica_busy_ns.iter().enumerate() {
        let busy = format_seconds(busy.load(Ordering::Relaxed));
        let name = "zeta_replica_thread_busy_seconds_total";
        page.sample(name, &[("thread", &t)], busy);
    }
    page.counter(
        "zeta_cross_retries_total",
        "Cross-range transactions started again, as each gave way to an older one that \
         wanted the same keys (R-TXN-6).",
        g.cross_retries.load(Ordering::Relaxed),
    );
    page.counter(
        "zeta_cross_recoveries_total",
        "Recoveries of cross-range transactions this node started: for a step whose \
         outcome was unknown, a transaction one gave way to, or a lock whose holder \
         seemed gone (R-TXN-6).",
        ctx.cross_recoveries.load(Ordering::Relaxed),
    );
    let exporter = ctx.exporter.as_ref();
    page.counter(
        "zeta_trace_spans_exported_total",
        "Spans of traces sent to the collector (R-OBS-6).",
        exporter.map_or(0, |e| e.exported()),
    );
    let name = "zeta_trace_spans_dropped_total";
    page.family(
        name,
        "counter",
        "Spans of traces dropped, as too many waited to be sent or the collector did not \
         take them.",
    );
    let dropped = exporter.map_or([0; 2], |e| e.dropped());
    for (reason, n) in export::DROPPED.iter().zip(dropped) {
        page.sample(name, &[("reason", reason)], n);
    }
}

/// A metric of each range: its name, its kind, what it says and how to read
/// it, where there is something to read.
type RangeMetric<'a> = (
    &'static str,
    &'static str,
    &'static str,
    &'a dyn Fn(usize) -> Option<String>,
);

/// Each range's state on this node. The number of ranges is fixed when the
/// cluster is created, one unless asked otherwise, so a series for each is
/// affordable.
fn ranges(ctx: &Ctx, page: &mut Page) {
    let wall_ms = crate::cross::now_ms();
    let leader = |r: usize| ctx.leaders[r].load(Ordering::Relaxed);
    let status = |r: usize, get: fn(&RangeStatus) -> &AtomicU64| {
        Some(get(&ctx.status[r]).load(Ordering::Relaxed).to_string())
    };
    let lag = |at_ms: u64| Some(millis(wall_ms.saturating_sub(at_ms)));
    let flag = |b: bool| Some(u8::from(b).to_string());
    // Its voters, and those heard from, if this node leads it and knows.
    let led = |r: usize| {
        if leader(r) != ctx.id {
            return None;
        }
        let s = &ctx.status[r];
        // Invariant: no code panics while holding these locks.
        let voters = s.members.lock().expect("members lock poisoned").0.clone();
        let live = s.live.lock().expect("live lock poisoned");
        let heard = voters.iter().filter(|v| live.contains(v)).count();
        match (voters.len(), heard) {
            // The only replica hears from nobody.
            (1, _) => Some((1, 1)),
            // It has just begun to lead.
            (_, 0) => None,
            known => Some(known),
        }
    };
    let metrics: [RangeMetric<'_>; 14] = [
        (
            "zeta_range_has_leader",
            "gauge",
            "Whether this node knows a leader of the range. Without one it takes no writes.",
            &|r| flag(leader(r) != 0),
        ),
        (
            "zeta_range_is_leader",
            "gauge",
            "Whether this node leads the range.",
            &|r| flag(leader(r) == ctx.id),
        ),
        (
            "zeta_range_term",
            "gauge",
            "The range's Raft term: each election raises it.",
            &|r| status(r, |s| &s.term),
        ),
        (
            "zeta_range_last_index",
            "gauge",
            "The last entry in this node's log of the range.",
            &|r| status(r, |s| &s.last_index),
        ),
        (
            "zeta_range_commit_index",
            "gauge",
            "The last entry of the range this node knows a majority holds.",
            &|r| status(r, |s| &s.commit),
        ),
        (
            "zeta_range_applied_index",
            "gauge",
            "The last entry of the range this node has applied.",
            &|r| status(r, |s| &s.applied),
        ),
        (
            "zeta_range_voters",
            "gauge",
            "On the node that leads the range, how many replicas vote.",
            &|r| Some(led(r)?.0.to_string()),
        ),
        (
            "zeta_range_live_voters",
            "gauge",
            "How many of those the leader has heard from lately, itself included. Without a \
             majority the range takes no writes.",
            &|r| Some(led(r)?.1.to_string()),
        ),
        (
            "zeta_range_log_bytes",
            "gauge",
            "Entries of the range that this node's log holds, for replicas that are behind \
             and for a restart.",
            &|r| status(r, |s| &s.log_bytes),
        ),
        (
            "zeta_range_snapshots_installed_total",
            "counter",
            "Times this node was so far behind, or so new, that it was sent the whole range \
             instead of the entries it lacked.",
            &|r| status(r, |s| &s.snapshots_installed),
        ),
        (
            "zeta_range_expired_records_total",
            "counter",
            "Expired records this node has deleted (R-API-9). Every replica deletes the same.",
            &|r| Some(ctx.dbs[r].expired_records().to_string()),
        ),
        (
            "zeta_range_resolved_lag_seconds",
            "gauge",
            "How far the range's resolved timestamp trails this node's clock: how stale a \
             change feed or a read of it here can be (R-CDC-3).",
            &|r| {
                let ts = ctx.dbs[r].resolved_ts().ok()?;
                lag(hlc::millis(ts))
            },
        ),
        (
            "zeta_range_expiry_lag_seconds",
            "gauge",
            "How long the range's earliest expired record has waited to be deleted; 0 if \
             none does (R-API-9).",
            &|r| lag(ctx.dbs[r].next_expiry_ms()),
        ),
        (
            "zeta_range_cross_locks",
            "gauge",
            "Keys locked for cross-range transactions not yet resolved (R-TXN-6). A count \
             that stays up means abandoned transactions.",
            &|r| Some(ctx.dbs[r].lock_count().to_string()),
        ),
    ];
    for (name, kind, help, get) in metrics {
        page.family(name, kind, help);
        for r in 0..ctx.dbs.len() {
            if let Some(v) = get(r) {
                page.sample(name, &[("range", &r)], v);
            }
        }
    }
}

/// The disks under the data and the log.
fn disks(ctx: &Ctx, page: &mut Page) {
    let name = "zeta_disk_operation_duration_seconds";
    page.family(
        name,
        "histogram",
        "Time each access to the files of the data and of the log took. A sync makes writes \
         durable; reads and writes mostly meet the system's cache.",
    );
    for (dir, d) in &ctx.disks {
        for (op, h) in [("read", &d.reads), ("write", &d.writes), ("sync", &d.syncs)] {
            page.histogram(name, &[("dir", dir), ("op", &op)], &h.totals());
        }
    }
    let mut each = |name: &str, kind: &str, help: &str, get: &dyn Fn(&Disk) -> Option<u64>| {
        page.family(name, kind, help);
        for (dir, d) in &ctx.disks {
            if let Some(v) = get(d) {
                page.sample(name, &[("dir", dir)], v);
            }
        }
    };
    each(
        "zeta_disk_read_bytes_total",
        "counter",
        "Bytes read from those files.",
        &|d| Some(d.read_bytes.load(Ordering::Relaxed)),
    );
    each(
        "zeta_disk_written_bytes_total",
        "counter",
        "Bytes written to those files.",
        &|d| Some(d.written_bytes.load(Ordering::Relaxed)),
    );
    each(
        "zeta_disk_free_bytes",
        "gauge",
        "Space left on the disk that holds them.",
        &|d| Some(d.space().ok()?.0),
    );
    each(
        "zeta_disk_size_bytes",
        "gauge",
        "Size of that disk.",
        &|d| Some(d.space().ok()?.1),
    );
}

/// The log and the storage engine.
fn storage(ctx: &Ctx, page: &mut Page) {
    page.gauge(
        "zeta_log_unsynced_bytes",
        "What the log has acknowledged but not yet made durable: what an unclean stop \
         can take from this node (R-STOR-3). 0 unless --ack memory.",
        ctx.log.unsynced_bytes(),
    );
    // One engine holds every range.
    let Some(db) = ctx.dbs.first() else { return };
    let engine = db.engine();
    let debt = ctx.storage_debt();
    page.gauge(
        "zeta_storage_debt_pressure",
        "How far storage is behind, as write pacing sees it: from 1 on, writes are held \
         back (R-LAT-4).",
        debt.pressure(),
    );
    page.gauge(
        "zeta_storage_memtable_bytes",
        "Writes collected in memory, not yet being written out.",
        engine.active_bytes(),
    );
    page.gauge(
        "zeta_storage_frozen_memtables",
        "Full write buffers waiting to be written out.",
        debt.frozen,
    );
    let levels = engine.levels();
    page.family(
        "zeta_storage_level_runs",
        "gauge",
        "Sorted files in each level.",
    );
    for (l, (runs, _)) in levels.iter().enumerate() {
        page.sample("zeta_storage_level_runs", &[("level", &l)], runs);
    }
    page.family(
        "zeta_storage_level_bytes",
        "gauge",
        "Size of the sorted files in each level.",
    );
    for (l, (_, bytes)) in levels.iter().enumerate() {
        page.sample("zeta_storage_level_bytes", &[("level", &l)], bytes);
    }
    page.gauge(
        "zeta_storage_background_workers",
        "Threads that flush and compact: the background budget, in seconds per second.",
        crate::driver::STORAGE_WORKERS,
    );
    let name = "zeta_storage_background_seconds_total";
    page.family(
        name,
        "counter",
        "Time those threads spent on each kind of work, added up.",
    );
    let (g, relaxed) = (&ctx.gauges, Ordering::Relaxed);
    let spent = [("flush", &g.flush_ns), ("compaction", &g.compaction_ns)];
    for (work, ns) in spent {
        page.sample(name, &[("work", &work)], format_seconds(ns.load(relaxed)));
    }
    let stats = engine.stats();
    page.counter(
        "zeta_storage_flushed_bytes_total",
        "Bytes written out of memory for the first time.",
        stats.flushed_bytes,
    );
    page.counter(
        "zeta_storage_compacted_bytes_total",
        "Bytes compaction wrote again, to drop what was overwritten and keep reads fast.",
        stats.compacted_bytes,
    );
    page.counter(
        "zeta_storage_write_stalls_total",
        "Log entries that had to wait for a flush or a compaction before they were applied. \
         Write pacing (R-LAT-4) should keep it at 0.",
        stats.write_stalls,
    );
    let (_, blob_bytes, blob_live) = engine.blob_stats();
    page.gauge(
        "zeta_storage_blob_bytes",
        "Size of the files that hold large values.",
        blob_bytes,
    );
    page.gauge(
        "zeta_storage_blob_live_bytes",
        "How much of that is still in use. Compaction reclaims the rest.",
        blob_live,
    );
    page.counter(
        "zeta_storage_cache_hits_total",
        "Blocks and large values that reads found in the cache.",
        stats.cache.hits,
    );
    page.counter(
        "zeta_storage_cache_misses_total",
        "Those they had to read from files.",
        stats.cache.misses,
    );
    page.gauge(
        "zeta_storage_cache_bytes",
        "What the cache holds.",
        stats.cache.bytes,
    );
    page.gauge(
        "zeta_storage_cache_max_bytes",
        "What it may hold.",
        engine.cache_max_bytes(),
    );
    page.gauge(
        "zeta_storage_held_snapshots",
        "Snapshots that running scans hold, whose history the engine keeps (R-CONS-2).",
        engine.pins(),
    );
    page.gauge(
        "zeta_change_feed_deletion_bytes",
        "About what the deletions kept for change feeds take, before compression (R-CDC-5).",
        ctx.deletion_bytes.load(Ordering::Relaxed),
    );
    if let Some(max) = ctx.cfg.cdc_retention_bytes {
        page.gauge(
            "zeta_change_feed_deletion_max_bytes",
            "What they may take, where --cdc-retention-size limits it.",
            max,
        );
    }
    page.gauge(
        "zeta_change_feed_oldest_deletion_seconds",
        "Age of the oldest of those deletions, to a minute.",
        ctx.deletion_age.load(Ordering::Relaxed),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seconds_are_exact() {
        assert_eq!(format_seconds(100_000), "0.0001");
        assert_eq!(format_seconds(2_500_000_000), "2.5");
        assert_eq!(format_seconds(10_000_000_000), "10");
        assert_eq!(format_seconds(1), "0.000000001");
        assert_eq!(format_seconds(0), "0");
    }

    // spec: R-OBS-1
    #[test]
    fn label_values_are_escaped() {
        let mut page = Page::new();
        page.sample("m", &[("a", &"x\"y\\z\n"), ("b", &1)], 2.5);
        page.gauge("n", "Help.", 3);
        assert_eq!(
            page.finish(),
            "m{a=\"x\\\"y\\\\z\\n\",b=\"1\"} 2.5\n# HELP n Help.\n# TYPE n gauge\nn 3\n"
        );
    }
}
