//! The metrics page (R-OBS-1), in Prometheus's text format.
//!
//! Names follow its conventions: a `zeta_` prefix, base units (seconds,
//! bytes), `_total` for what only grows, and nothing an average or a
//! quantile was already taken of, so that nodes can be added up. A label
//! has few values, known in advance: an operation, a reason, a group. Keys,
//! keyspaces, sessions and clients are never one, as there is no limit to
//! how many there are.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, NoLabelSet, prometheus_text};
use prometheus_client::metrics::MetricType::{self, Counter, Gauge};
use prometheus_client::registry::Registry;
use zeta_core::{hlc, layout};
use zeta_replica::membership::slot_of;
use zeta_replica::sites::Sites;

use crate::admin::readiness;
use crate::ctx::Ctx;
use crate::export;
use crate::metrics::{BOUNDS_NS, GroupStatus, LINKS, Scans, Totals, Traffic};
use crate::process;
use crate::vfs::Disk;

/// The page, collected and then written by `prometheus-client`.
///
/// Only its writer is used. Its own counters are shared by all threads, and
/// its histograms take a lock for each request; those of `metrics.rs` do
/// neither (E-0245).
#[derive(Debug, Default)]
pub struct Page {
    families: Vec<Family>,
}

#[derive(Debug)]
struct Family {
    name: &'static str,
    kind: MetricType,
    help: &'static str,
    samples: Vec<(Vec<(&'static str, String)>, Value)>,
}

#[derive(Debug)]
pub enum Value {
    Whole(u64),
    Real(f64),
    Histogram(Totals),
}

impl From<u64> for Value {
    fn from(n: u64) -> Value {
        Value::Whole(n)
    }
}

impl From<usize> for Value {
    fn from(n: usize) -> Value {
        Value::Whole(n as u64)
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Value {
        Value::Whole(b.into())
    }
}

impl From<f64> for Value {
    fn from(n: f64) -> Value {
        Value::Real(n)
    }
}

type Labels<'a> = [(&'static str, &'a dyn Display)];

impl Page {
    /// Start a metric: all its samples follow.
    pub fn family(&mut self, name: &'static str, kind: MetricType, help: &'static str) {
        self.families.push(Family {
            name,
            kind,
            help,
            samples: Vec::new(),
        });
    }

    /// Add one to the metric last started.
    pub fn sample(&mut self, labels: &Labels<'_>, value: impl Into<Value>) {
        // Invariant: every caller starts a family first.
        let family = self.families.last_mut().expect("a sample has its metric");
        let labels = labels.iter().map(|(k, v)| (*k, v.to_string())).collect();
        family.samples.push((labels, value.into()));
    }

    pub fn gauge(&mut self, name: &'static str, help: &'static str, value: impl Into<Value>) {
        self.family(name, Gauge, help);
        self.sample(&[], value);
    }

    pub fn counter(&mut self, name: &'static str, help: &'static str, value: impl Into<Value>) {
        self.family(name, Counter, help);
        self.sample(&[], value);
    }

    pub fn finish(self) -> String {
        let mut registry = Registry::default();
        registry.register_collector(Box::new(self));
        let mut out = String::with_capacity(32 << 10);
        // Invariant: writing to a string does not fail, nor does `encode`.
        prometheus_text::encode(&mut out, &registry).expect("a string takes what is written");
        out
    }
}

impl Collector for Page {
    fn encode(&self, mut encoder: DescriptorEncoder<'_>) -> Result<(), std::fmt::Error> {
        for f in &self.families {
            // The library adds this itself.
            let name = f.name.strip_suffix("_total").unwrap_or(f.name);
            let mut metric = encoder.encode_descriptor(name, f.help, None, f.kind)?;
            for (labels, value) in &f.samples {
                let mut m = metric.encode_family(labels)?;
                match (value, f.kind) {
                    (Value::Whole(n), Counter) => {
                        m.encode_counter::<NoLabelSet, _, u64>(n, None)?
                    }
                    (Value::Real(n), Counter) => m.encode_counter::<NoLabelSet, _, u64>(n, None)?,
                    (Value::Whole(n), _) => m.encode_gauge(n)?,
                    (Value::Real(n), _) => m.encode_gauge(n)?,
                    (Value::Histogram(t), _) => {
                        let bounds = BOUNDS_NS.iter().map(|&ns| seconds(ns));
                        let buckets: Vec<_> =
                            bounds.chain([f64::INFINITY]).zip(t.buckets).collect();
                        m.encode_histogram::<NoLabelSet>(
                            seconds(t.sum_ns),
                            t.count(),
                            &buckets,
                            None,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Nanoseconds as seconds.
pub fn seconds(ns: u64) -> f64 {
    ns as f64 / 1e9
}

fn millis(ms: u64) -> f64 {
    ms as f64 / 1e3
}

/// Seconds from timestamp `ts` to `wall_ms`. None for 0, which a group has
/// until its first commit: not a lag, let alone one since 1970.
fn since(wall_ms: u64, ts: u64) -> Option<f64> {
    (ts > 0).then(|| millis(wall_ms.saturating_sub(hlc::millis(ts))))
}

/// The page for this node.
pub(crate) fn render(ctx: &Ctx) -> String {
    let mut page = Page::default();
    node(ctx, &mut page);
    ctx.metrics.render(&mut page);
    limits(ctx, &mut page);
    work(ctx, &mut page);
    network(ctx, &mut page);
    groups(ctx, &mut page);
    disks(ctx, &mut page);
    storage(ctx, &mut page);
    page.finish()
}

/// What this node is, and whether it is well.
fn node(ctx: &Ctx, page: &mut Page) {
    page.family("zeta_build_info", Gauge, "The server's version.");
    let version = env!("CARGO_PKG_VERSION");
    page.sample(&[("version", &version)], true);
    page.family(
        "zeta_node_info",
        Gauge,
        "This node's id, and the zone and region it runs in, empty if unknown (R-K8S-3).",
    );
    let zone = ctx.cfg.zone.as_deref().unwrap_or_default();
    let region = ctx.cfg.region.as_deref().unwrap_or_default();
    let labels: [(_, &dyn Display); 3] =
        [("node", &ctx.cfg.id), ("zone", &zone), ("region", &region)];
    page.sample(&labels, true);
    page.gauge(
        "zeta_ready",
        "Whether the node is ready to serve, as /readyz says (R-K8S-5).",
        readiness(ctx).is_ok(),
    );
    page.gauge(
        "zeta_recovering_groups",
        "With --ack memory, this node's groups still recovering from an unclean stop; \
         the node is not ready until it is 0 (R-STOR-3).",
        ctx.recovering_groups(),
    );
    let meta = &ctx.dbs[layout::META_GROUP as usize];
    page.gauge(
        "zeta_moving_groups",
        "Groups with a replica on its way to another node, as this node last heard (R-PART-7).",
        meta.placement().moving(),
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
        seconds(cpu),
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
        Counter,
        "Requests this node refused as overloaded, and steps of larger ones, by which limit \
         it had reached.",
    );
    for (reason, n) in g.refusals() {
        page.sample(&[("reason", &reason)], n);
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
        ctx.admission.bytes(),
    );
    page.gauge(
        "zeta_waiting_max_bytes",
        "How many there may be (--max-waiting-size).",
        ctx.admission.max_bytes(),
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
    let max_waits = ctx.cfg.max_feed_waits();
    page.gauge(
        "zeta_feed_waits",
        "Requests waiting for a change feed to have something new.",
        max_waits - ctx.feed_waits.available_permits(),
    );
    page.gauge(
        "zeta_feed_max_waits",
        "How many there may be: half of --max-requests-per-connection or of --max-requests, \
         whichever is less. A client that finds no place asks again every 200 ms.",
        max_waits,
    );
    page.counter(
        "zeta_connection_waits_total",
        "Times a connection had its most requests in hand or answers to be sent \
         (--max-requests-per-connection), and was not read further until one was sent.",
        g.conn_waits.load(Ordering::Relaxed),
    );
    let scanned = |get: fn(&Scans) -> &AtomicU64| -> u64 {
        let counts = g.scans.iter().map(get);
        counts.map(|n| n.load(Ordering::Relaxed)).sum()
    };
    page.counter(
        "zeta_scan_records_visited_total",
        "Records that scans read, those that a filter left out and expired ones included.",
        scanned(|s| &s.visited),
    );
    page.counter(
        "zeta_scan_records_returned_total",
        "Records that scans returned. Far fewer than they visited means that an index is \
         missing for what they filter on (R-API-12).",
        scanned(|s| &s.returned),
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
    page.family(name, Counter, "Bytes received from clients and from nodes.");
    for (link, n) in sum(|t| &t.received) {
        page.sample(&[("link", &link)], n);
    }
    let name = "zeta_network_sent_bytes_total";
    page.family(name, Counter, "Bytes sent to clients and to nodes.");
    for (link, n) in sum(|t| &t.sent) {
        page.sample(&[("link", &link)], n);
    }
    page.counter(
        "zeta_follower_scans_total",
        "Pages of strong scans that this node served without leading their group.",
        g.followed.load(relaxed),
    );
    page.counter(
        "zeta_forwarded_requests_total",
        "Requests that this node sent on to the leader of their group.",
        g.forwarded.load(relaxed),
    );
    let mut links: BTreeMap<u64, _> = (ctx.peers.iter())
        .map(|(slot, p)| (*slot, p.up.clone()))
        .collect();
    let learned = ctx.book.snapshot();
    links.extend(learned.into_iter().map(|(slot, (_, p))| (slot, p.up)));
    // A node taken out for good is not missing.
    let removed = ctx.dbs[layout::META_GROUP as usize].removed_nodes();
    links.retain(|slot, _| !removed.contains(slot));
    let name = "zeta_peer_connected";
    page.family(
        name,
        Gauge,
        "Whether this node is connected to each of the others.",
    );
    for (slot, up) in links {
        page.sample(&[("peer", &slot)], up.load(relaxed));
    }
    let name = "zeta_peer_messages_dropped_total";
    page.family(
        name,
        Counter,
        "Replication messages to and from other nodes that were dropped. What is still \
         needed is sent again.",
    );
    for (reason, n) in g.drops() {
        page.sample(&[("reason", &reason)], n);
    }
}

/// What the node is working on.
fn work(ctx: &Ctx, page: &mut Page) {
    page.gauge(
        "zeta_queued_requests",
        "Requests waiting for a replica thread to take them.",
        ctx.admission.count(),
    );
    let g = &ctx.gauges;
    page.family(
        "zeta_replica_thread_busy_seconds_total",
        Counter,
        "Time each replica thread spent working: at one second per second, it is what \
         holds up the writes of its groups.",
    );
    for (t, busy) in g.replica_busy_ns.iter().enumerate() {
        let busy = seconds(busy.load(Ordering::Relaxed));
        page.sample(&[("thread", &t)], busy);
    }
    page.counter(
        "zeta_cross_retries_total",
        "Transactions across groups started again, as one of the groups had no place for \
         them in time (R-TXN-6).",
        g.cross_retries.load(Ordering::Relaxed),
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
        Counter,
        "Spans of traces dropped, as too many waited to be sent or the collector did not \
         take them.",
    );
    let dropped = exporter.map_or([0; 2], |e| e.dropped());
    for (reason, n) in export::DROPPED.iter().zip(dropped) {
        page.sample(&[("reason", reason)], n);
    }
}

/// A metric of each group: its name, its kind, what it says and how to read
/// it, where there is something to read.
type GroupMetric<'a> = (
    &'static str,
    MetricType,
    &'static str,
    &'a dyn Fn(usize) -> Option<Value>,
);

/// The state of each group this node holds, and who leads the others. A cluster
/// has few groups, about as many as nodes, so a series for each is affordable.
fn groups(ctx: &Ctx, page: &mut Page) {
    let wall_ms = crate::now_ms();
    let leads = |r: usize| ctx.leads(r as u32);
    let status = |r: usize, get: fn(&GroupStatus) -> &AtomicU64| {
        Some(get(&ctx.status[r]).load(Ordering::Relaxed).into())
    };
    let lag = |at_ms: u64| Some(millis(wall_ms.saturating_sub(at_ms)).into());
    let flag = |b: bool| Some(Value::from(b));
    // Its voters, and those heard from, if this node leads it and knows.
    let led = |r: usize| {
        if !leads(r) {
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
    let known = ctx.dbs[layout::META_GROUP as usize].nodes();
    let survives = |r: usize| {
        let (voters, up) = led(r)?;
        let s = &ctx.status[r];
        // Invariant: as above.
        let on = s.members.lock().expect("members lock poisoned").0.clone();
        let live = s.live.lock().expect("live lock poisoned").clone();
        let sites = Sites::of(&known, on.iter().copied());
        let heard = on
            .iter()
            .filter(|v| live.contains(v) || up == 1 && voters == 1);
        let heard: Vec<u64> = heard.map(|v| slot_of(*v)).collect();
        sites
            .by_region()
            .then(|| Value::from(u64::from(sites.fatal(voters, &heard).is_empty())))
    };
    let table = ctx.dbs[layout::META_GROUP as usize].placement();
    // As the group's leader is placed, by what this node last reported.
    let region = known.get(&ctx.cfg.id).map(|n| &n.region);
    let away = |r: usize| {
        let home = table.home_of(r as u32).first()?;
        let away = region != Some(home);
        leads(r).then(|| Value::from(u64::from(away)))
    };
    let metrics: [GroupMetric<'_>; 15] = [
        (
            "zeta_group_has_leader",
            Gauge,
            "Whether this node knows a leader of the group. Without one it takes no writes.",
            &|r| flag(ctx.leader(r as u32) != 0),
        ),
        (
            "zeta_group_is_leader",
            Gauge,
            "Whether this node leads the group.",
            &|r| flag(leads(r)),
        ),
        (
            "zeta_group_term",
            Gauge,
            "The group's Raft term: each election raises it.",
            &|r| status(r, |s| &s.term),
        ),
        (
            "zeta_group_last_index",
            Gauge,
            "The last entry in this node's log of the group.",
            &|r| status(r, |s| &s.last_index),
        ),
        (
            "zeta_group_commit_index",
            Gauge,
            "The last entry of the group this node knows a majority holds.",
            &|r| status(r, |s| &s.commit),
        ),
        (
            "zeta_group_applied_index",
            Gauge,
            "The last entry of the group this node has applied.",
            &|r| status(r, |s| &s.applied),
        ),
        (
            "zeta_group_voters",
            Gauge,
            "On the node that leads the group, how many replicas vote.",
            &|r| Some(led(r)?.0.into()),
        ),
        (
            "zeta_group_live_voters",
            Gauge,
            "How many of those the leader has heard from lately, itself included. Without a \
             majority the group takes no writes.",
            &|r| Some(led(r)?.1.into()),
        ),
        (
            "zeta_group_survives_region",
            Gauge,
            "On the node that leads the group, in a cluster over several regions: 0 if losing \
             one of them would stop the group, by where its voters are and which are up.",
            &survives,
        ),
        (
            "zeta_group_away",
            Gauge,
            "On the node that leads the group, if the group has a home: 1 if the node is not in \
             the first region of it.",
            &away,
        ),
        (
            "zeta_group_log_bytes",
            Gauge,
            "Entries of the group that this node's log holds, for replicas that are behind \
             and for a restart.",
            &|r| status(r, |s| &s.log_bytes),
        ),
        (
            "zeta_group_snapshots_installed_total",
            Counter,
            "Times this node was so far behind, or so new, that it was sent the whole group \
             instead of the entries it lacked.",
            &|r| status(r, |s| &s.snapshots_installed),
        ),
        (
            "zeta_group_expired_records_total",
            Counter,
            "Expired records this node has deleted (R-API-9). Every replica deletes the same.",
            &|r| Some(ctx.dbs[r].expired_records().into()),
        ),
        (
            "zeta_group_resolved_lag_seconds",
            Gauge,
            "How far the group's resolved timestamp trails this node's clock: how stale a \
             change feed or a read of it here can be (R-CDC-3).",
            &|r| since(wall_ms, ctx.dbs[r].resolved_ts().ok()?).map(Value::from),
        ),
        (
            "zeta_group_expiry_lag_seconds",
            Gauge,
            "How long the group's earliest expired record has waited to be deleted; 0 if \
             none does (R-API-9).",
            &|r| lag(ctx.dbs[r].next_expiry_ms()),
        ),
    ];
    for (name, kind, help, get) in metrics {
        page.family(name, kind, help);
        for r in 0..ctx.dbs.count() as usize {
            // The rest says nothing of a group that is only on other nodes.
            if name != "zeta_group_has_leader" && !ctx.is_member(r as u32) {
                continue;
            }
            if let Some(v) = get(r) {
                page.sample(&[("group", &r)], v);
            }
        }
    }
}

/// The disks under the data and the log.
fn disks(ctx: &Ctx, page: &mut Page) {
    let name = "zeta_disk_operation_duration_seconds";
    page.family(
        name,
        MetricType::Histogram,
        "Time each access to the files of the data and of the log took. A sync makes writes \
         durable; reads and writes mostly meet the system's cache.",
    );
    for (dir, d) in &ctx.disks {
        for (op, h) in [("read", &d.reads), ("write", &d.writes), ("sync", &d.syncs)] {
            page.sample(&[("dir", dir), ("op", &op)], Value::Histogram(h.totals()));
        }
    }
    let mut each = |name, kind, help, get: &dyn Fn(&Disk) -> Option<u64>| {
        page.family(name, kind, help);
        for (dir, d) in &ctx.disks {
            if let Some(v) = get(d) {
                page.sample(&[("dir", dir)], v);
            }
        }
    };
    each(
        "zeta_disk_read_bytes_total",
        Counter,
        "Bytes read from those files.",
        &|d| Some(d.read_bytes.load(Ordering::Relaxed)),
    );
    each(
        "zeta_disk_written_bytes_total",
        Counter,
        "Bytes written to those files.",
        &|d| Some(d.written_bytes.load(Ordering::Relaxed)),
    );
    each(
        "zeta_disk_free_bytes",
        Gauge,
        "Space left on the disk that holds them.",
        &|d| Some(d.space().ok()?.0),
    );
    each("zeta_disk_size_bytes", Gauge, "Size of that disk.", &|d| {
        Some(d.space().ok()?.1)
    });
}

/// The log and the storage engine.
fn storage(ctx: &Ctx, page: &mut Page) {
    page.gauge(
        "zeta_log_unsynced_bytes",
        "What the log has acknowledged but not yet made durable: what an unclean stop \
         can take from this node (R-STOR-3). 0 unless --ack memory.",
        ctx.log.unsynced_bytes(),
    );
    // One engine holds every group.
    let Some(db) = ctx.dbs.get(0) else { return };
    let engine = db.engine();
    let debt = ctx.storage_debt();
    page.gauge(
        "zeta_storage_debt_pressure",
        "How far storage is behind, from 0 while it keeps up to 1 where writes stop. The \
         nearer to 1, the more they are held back (R-LAT-4).",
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
        Gauge,
        "Sorted files in each level.",
    );
    for (l, (runs, _)) in levels.iter().enumerate() {
        page.sample(&[("level", &l)], *runs);
    }
    page.family(
        "zeta_storage_level_bytes",
        Gauge,
        "Size of the sorted files in each level.",
    );
    for (l, (_, bytes)) in levels.iter().enumerate() {
        page.sample(&[("level", &l)], *bytes);
    }
    page.gauge(
        "zeta_storage_background_workers",
        "Threads that flush and compact: the background budget, in seconds per second.",
        crate::driver::STORAGE_WORKERS,
    );
    let name = "zeta_storage_background_seconds_total";
    page.family(
        name,
        Counter,
        "Time those threads spent on each kind of work, added up.",
    );
    let (g, relaxed) = (&ctx.gauges, Ordering::Relaxed);
    let spent = [("flush", &g.flush_ns), ("compaction", &g.compaction_ns)];
    for (work, ns) in spent {
        page.sample(&[("work", &work)], seconds(ns.load(relaxed)));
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
         Write pacing (R-LAT-4) should keep it at or near 0.",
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
    use crate::metrics::Histogram;
    use std::time::Duration;

    // spec: R-OBS-1
    #[test]
    fn a_group_without_a_commit_has_no_lag() {
        let wall_ms = 1_800_000_000_000;
        let ts = hlc::from_millis(wall_ms - 1_500);
        assert_eq!(since(wall_ms, ts), Some(1.5));
        assert_eq!(since(wall_ms, 0), None);
    }

    // spec: R-OBS-1
    #[test]
    fn the_page_is_in_prometheus_text_format() {
        let mut page = Page::default();
        page.family("m_total", Counter, "Help.");
        page.sample(&[("a", &"x\"y\\z\n"), ("b", &1)], 7u64);
        page.gauge("n", "More help.", 2.5);
        let h = Histogram::default();
        h.observe(Duration::from_micros(10));
        h.observe(Duration::from_secs(1000));
        let mut t = Totals::default();
        t.add(&h);
        page.family("t_seconds", MetricType::Histogram, "Time.");
        page.sample(&[("op", &"get")], Value::Histogram(t));
        let text = page.finish();
        assert!(
            text.starts_with(
                "# HELP m_total Help.\n# TYPE m_total counter\nm_total{a=\"x\\\"y\\\\z\\n\",b=\"1\"} 7\n\
                 # HELP n More help.\n# TYPE n gauge\nn 2.5\n"
            ),
            "{text}"
        );
        for line in [
            "t_seconds_bucket{op=\"get\",le=\"1e-05\"} 1\n",
            "t_seconds_bucket{op=\"get\",le=\"0.0001\"} 1\n",
            "t_seconds_bucket{op=\"get\",le=\"+Inf\"} 2\n",
            "t_seconds_sum{op=\"get\"} 1000.00001\n",
            "t_seconds_count{op=\"get\"} 2\n",
        ] {
            assert!(text.contains(line), "{line}{text}");
        }
    }
}
