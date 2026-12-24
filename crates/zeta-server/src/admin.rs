//! The admin endpoint (R-WIRE-3): a small HTTP/1.1 server, never on the
//! data path, for health and readiness probes (R-K8S-5), Prometheus
//! metrics (R-OBS-1) and a status page a person can read (R-OBS-3).
//!
//! It answers `GET` requests one per connection and closes it. That is all
//! probes and Prometheus need, so it is written here rather than taken
//! from an HTTP crate. Connections are bounded in number, size and time.
//!
//! - `/healthz`: 200 while the process serves HTTP. It never looks at
//!   replication, so a slow or partitioned node is not restarted.
//! - `/readyz`: 200 once the node has caught up since it started and knows
//!   every range's leader; 503 with the reason otherwise.
//! - `/metrics`: Prometheus's text format.
//! - `/status`: the node, its ranges and its storage, as plain text.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::ctx::Ctx;
use zeta_core::layout;

/// Connections served at once; more are closed at once.
const MAX_CONNS: usize = 64;
/// The most bytes a request's head may have.
const MAX_HEAD: usize = 8 << 10;
/// How long a connection may take to send its request and take the reply.
const CONN_TIMEOUT: Duration = Duration::from_secs(5);

/// Open the admin endpoint, and return its task and address. It is not on
/// the data path: a node that cannot open it still serves, and says so (its
/// readiness probe fails).
pub(crate) async fn listen(
    addr: SocketAddr,
    ctx: Arc<Ctx>,
) -> Option<(tokio::task::JoinHandle<()>, SocketAddr)> {
    let bound = TcpListener::bind(addr)
        .await
        .and_then(|l| Ok((l.local_addr()?, l)));
    match bound {
        Ok((addr, l)) => Some((spawn(l, ctx), addr)),
        Err(e) => {
            tracing::error!(%addr, error = %e, "no admin endpoint: cannot listen");
            None
        }
    }
}

fn spawn(listener: TcpListener, ctx: Arc<Ctx>) -> tokio::task::JoinHandle<()> {
    let permits = Arc::new(Semaphore::new(MAX_CONNS));
    tokio::spawn(async move {
        loop {
            let stream = match listener.accept().await {
                Ok((s, _)) => s,
                Err(e) => {
                    tracing::warn!(error = %e, "accepting an admin connection failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                continue; // dropping the stream closes it
            };
            let ctx = ctx.clone();
            tokio::spawn(async move {
                let _ = tokio::time::timeout(CONN_TIMEOUT, serve(stream, &ctx)).await;
                drop(permit);
            });
        }
    })
}

async fn serve(mut stream: TcpStream, ctx: &Ctx) -> std::io::Result<()> {
    let mut head = Vec::with_capacity(1024);
    let mut buf = [0u8; 1024];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") && !head.windows(2).any(|w| w == b"\n\n") {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        head.extend_from_slice(&buf[..n]);
        if head.len() > MAX_HEAD {
            return respond(&mut stream, 431, "text/plain", "request head too large\n").await;
        }
    }
    let line = head
        .split(|&b| b == b'\r' || b == b'\n')
        .next()
        .unwrap_or_default();
    let line = String::from_utf8_lossy(line);
    let mut parts = line.split(' ');
    let (method, target) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    if method != "GET" {
        return respond(&mut stream, 405, "text/plain", "only GET\n").await;
    }
    let path = target.split('?').next().unwrap_or("");
    match path {
        "/healthz" => respond(&mut stream, 200, "text/plain", "ok\n").await,
        "/readyz" => match readiness(ctx) {
            Ok(()) => respond(&mut stream, 200, "text/plain", "ready\n").await,
            Err(why) => respond(&mut stream, 503, "text/plain", &format!("{why}\n")).await,
        },
        "/metrics" => {
            let body = metrics(ctx);
            respond(&mut stream, 200, "text/plain; version=0.0.4", &body).await
        }
        "/status" | "/" => {
            let body = status(ctx);
            respond(&mut stream, 200, "text/plain; charset=utf-8", &body).await
        }
        _ => respond(&mut stream, 404, "text/plain", "not found\n").await,
    }
}

async fn respond(stream: &mut TcpStream, code: u16, kind: &str, body: &str) -> std::io::Result<()> {
    let reason = match code {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        _ => "",
    };
    let head = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await
}

/// Ready means caught up and able to serve (R-K8S-5): every range has a
/// leader this node knows of, and the node has, at least once since it
/// started, applied every range up to its leader's commit index.
///
/// A follower learns that index from the leader's appends, or a lower
/// bound from a snapshot's index; heartbeats carry only the part of it
/// the follower already holds. So a follower
/// counts as caught up only once it has been in touch with its leader for
/// the longest election timeout: a leader that finds it behind sends an
/// append within a round trip of its first heartbeat reply.
///
/// Once caught up, a node stays caught up: falling behind under load must
/// not take it out of service, which would move its load to the others.
///
/// A node that joined with empty data is ready only once it is a voter of
/// every range and has replaced the replica it succeeds (E-0114): until
/// then that dead replica still counts towards each quorum, and a rolling
/// restart that moved on would stop the cluster.
///
/// With `--ack memory`, a node recovering from an unclean stop is not
/// ready: stopping another node then is the majority failure that can
/// lose writes (E-0189).
fn readiness(ctx: &Ctx) -> Result<(), String> {
    if ctx.removed.load(Ordering::Relaxed)
        || ctx.dbs[layout::META_RANGE as usize]
            .nodes()
            .get(&ctx.cfg.id)
            .is_some_and(|n| n.removed)
    {
        return Err("this node was removed from the cluster".into());
    }
    if ctx.recovering() {
        return Err(
            "recovering from an unclean stop: it may lack writes it acknowledged (E-0189)".into(),
        );
    }
    for (r, l) in ctx.leaders.iter().enumerate() {
        if l.load(Ordering::Acquire) == 0 {
            return Err(format!("range {r} has no leader that this node knows of"));
        }
    }
    if let Some(r) = ctx
        .status
        .iter()
        .position(|s| s.member.load(Ordering::Relaxed) != 1)
    {
        return Err(format!(
            "this node's replica {} is not yet the only voter of its slot in range {r}",
            ctx.id
        ));
    }
    if ctx.caught_up.load(Ordering::Relaxed) {
        return Ok(());
    }
    let now = ctx.started_ns();
    let settle = 2 * ctx.cfg.tuning.election_ticks as u64 * ctx.cfg.tick.as_nanos() as u64;
    for (r, (l, s)) in ctx.leaders.iter().zip(ctx.status.iter()).enumerate() {
        let applied = s.applied.load(Ordering::Relaxed);
        let target = if l.load(Ordering::Acquire) == ctx.id {
            s.commit.load(Ordering::Relaxed)
        } else {
            let since = s.contact_since.load(Ordering::Relaxed);
            if since == 0 {
                return Err(format!("range {r} has not heard from its leader yet"));
            }
            if now.saturating_sub(since - 1) < settle {
                return Err(format!(
                    "range {r} has heard from its leader for less than an election timeout"
                ));
            }
            s.leader_commit
                .load(Ordering::Relaxed)
                .max(s.commit.load(Ordering::Relaxed))
        };
        if applied < target {
            return Err(format!(
                "catching up: range {r} has applied {applied} of {target} committed entries"
            ));
        }
    }
    ctx.caught_up.store(true, Ordering::Relaxed);
    Ok(())
}

/// A per-range gauge: its name, its help text and how to read it.
type RangeGauge = (
    &'static str,
    &'static str,
    fn(&crate::metrics::RangeStatus) -> u64,
);

fn metrics(ctx: &Ctx) -> String {
    let mut out = String::with_capacity(16 << 10);
    let _ = writeln!(
        out,
        "# HELP zeta_build_info The server's version.\n# TYPE zeta_build_info gauge\n\
         zeta_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
    let _ = writeln!(
        out,
        "# HELP zeta_node_id This node's id.\n# TYPE zeta_node_id gauge\nzeta_node_id {}",
        ctx.cfg.id
    );
    if let Some(zone) = &ctx.cfg.zone {
        let _ = writeln!(
            out,
            "# HELP zeta_node_zone The zone this node runs in (R-K8S-3).\n\
             # TYPE zeta_node_zone gauge\nzeta_node_zone{{zone=\"{}\"}} 1",
            zone.replace('\\', "\\\\").replace('"', "\\\"")
        );
    }
    let _ = writeln!(
        out,
        "# HELP zeta_ready Whether the node is ready to serve (R-K8S-5).\n\
         # TYPE zeta_ready gauge\nzeta_ready {}",
        u8::from(readiness(ctx).is_ok())
    );
    let _ = writeln!(
        out,
        "# HELP zeta_uptime_seconds Seconds since the server started.\n\
         # TYPE zeta_uptime_seconds gauge\nzeta_uptime_seconds {}",
        ctx.started.elapsed().as_secs()
    );
    ctx.metrics.render(&mut out);
    let _ = writeln!(
        out,
        "# HELP zeta_admitted_requests Requests queued for the replica threads.\n\
         # TYPE zeta_admitted_requests gauge\nzeta_admitted_requests {}\n\
         # HELP zeta_admitted_bytes Bytes of those requests, and of writes waiting to be paced.\n\
         # TYPE zeta_admitted_bytes gauge\nzeta_admitted_bytes {}",
        ctx.admission.count.load(Ordering::Relaxed),
        ctx.admission.bytes.load(Ordering::Relaxed),
    );
    let g = &ctx.gauges;
    let _ = writeln!(
        out,
        "# HELP zeta_replica_queue_depth Inputs waiting in a replica thread's queue when it last drained it.\n\
         # TYPE zeta_replica_queue_depth gauge"
    );
    for (t, d) in g.queue_depth.iter().enumerate() {
        let _ = writeln!(
            out,
            "zeta_replica_queue_depth{{thread=\"{t}\"}} {}",
            d.load(Ordering::Relaxed)
        );
    }
    let _ = writeln!(
        out,
        "# HELP zeta_storage_background_seconds_total Time the storage workers spent flushing and merging, summed over the {workers} workers.\n\
         # TYPE zeta_storage_background_seconds_total counter\nzeta_storage_background_seconds_total {}\n\
         # HELP zeta_storage_background_workers Storage workers: the background budget, in seconds per second.\n\
         # TYPE zeta_storage_background_workers gauge\nzeta_storage_background_workers {workers}\n\
         # HELP zeta_paced_writes_total Writes delayed by write pacing (R-LAT-4).\n\
         # TYPE zeta_paced_writes_total counter\nzeta_paced_writes_total {}\n\
         # HELP zeta_paced_seconds_total Time writes spent delayed by write pacing.\n\
         # TYPE zeta_paced_seconds_total counter\nzeta_paced_seconds_total {}\n\
         # HELP zeta_log_unsynced_jobs Log writes acknowledged but not yet fsynced: what an unclean stop can take from this node (R-STOR-3; 0 unless --ack memory).\n\
         # TYPE zeta_log_unsynced_jobs gauge\nzeta_log_unsynced_jobs {}",
        crate::metrics::format_seconds(g.storage_busy_ns.load(Ordering::Relaxed) / 1000),
        g.paced.load(Ordering::Relaxed),
        crate::metrics::format_seconds(g.paced_ns.load(Ordering::Relaxed) / 1000),
        ctx.log.unsynced(),
        workers = crate::driver::STORAGE_WORKERS,
    );
    let wall_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let _ = writeln!(
        out,
        "# HELP zeta_range_resolved_lag_seconds How far the range's resolved timestamp trails this node's clock: how stale a change feed or follower read of it can be (R-CDC-3).\n\
         # TYPE zeta_range_resolved_lag_seconds gauge"
    );
    for (r, db) in ctx.dbs.iter().enumerate() {
        if let Ok(ts) = db.resolved_ts() {
            let lag_ms = wall_ms.saturating_sub(zeta_core::hlc::millis(ts));
            let _ = writeln!(
                out,
                "zeta_range_resolved_lag_seconds{{range=\"{r}\"}} {}",
                crate::metrics::format_seconds(lag_ms * 1000)
            );
        }
    }
    let _ = writeln!(
        out,
        "# HELP zeta_range_expiry_lag_seconds How long the range's earliest expired record has waited to be deleted; 0 if none does (R-API-9).\n\
         # TYPE zeta_range_expiry_lag_seconds gauge"
    );
    for (r, db) in ctx.dbs.iter().enumerate() {
        let lag_ms = wall_ms.saturating_sub(db.next_expiry_ms());
        let _ = writeln!(
            out,
            "zeta_range_expiry_lag_seconds{{range=\"{r}\"}} {}",
            crate::metrics::format_seconds(lag_ms * 1000)
        );
    }
    let _ = writeln!(
        out,
        "# HELP zeta_range_cross_locks Keys this replica holds locked for cross-range transactions not yet resolved (R-TXN-6); a count that stays up means abandoned transactions.\n\
         # TYPE zeta_range_cross_locks gauge"
    );
    for (r, db) in ctx.dbs.iter().enumerate() {
        let _ = writeln!(
            out,
            "zeta_range_cross_locks{{range=\"{r}\"}} {}",
            db.lock_count()
        );
    }
    let _ = writeln!(
        out,
        "# HELP zeta_cross_recoveries_total Recoveries of cross-range transactions this node started: for a step whose outcome was unknown, a transaction one gave way to, or a lock whose holder seemed gone (R-TXN-6).\n\
         # TYPE zeta_cross_recoveries_total counter\nzeta_cross_recoveries_total {}",
        ctx.cross_recoveries.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        out,
        "# HELP zeta_recovering_ranges With --ack memory, this node's ranges still recovering from an unclean stop; the node is not ready until it is 0 (R-STOR-3, E-0189).\n\
         # TYPE zeta_recovering_ranges gauge\nzeta_recovering_ranges {}",
        ctx.recovering_ranges()
    );
    let ranges: [RangeGauge; 5] = [
        ("term", "The range's Raft term.", |s| {
            s.term.load(Ordering::Relaxed)
        }),
        (
            "commit_index",
            "The highest log index this node knows to be committed.",
            |s| s.commit.load(Ordering::Relaxed),
        ),
        (
            "applied_index",
            "The highest log index this node has applied.",
            |s| s.applied.load(Ordering::Relaxed),
        ),
        (
            "last_index",
            "The index of the last entry in this node's log.",
            |s| s.last_index.load(Ordering::Relaxed),
        ),
        (
            "lease_ticks",
            "Ticks left of this node's lease as leader; 0 without one.",
            |s| s.lease.load(Ordering::Relaxed),
        ),
    ];
    let _ = writeln!(
        out,
        "# HELP zeta_range_leader The range's leader as this node knows it; 0 if none.\n\
         # TYPE zeta_range_leader gauge"
    );
    for (r, l) in ctx.leaders.iter().enumerate() {
        let _ = writeln!(
            out,
            "zeta_range_leader{{range=\"{r}\"}} {}",
            l.load(Ordering::Relaxed)
        );
    }
    for (name, help, get) in ranges {
        let _ = writeln!(
            out,
            "# HELP zeta_range_{name} {help}\n# TYPE zeta_range_{name} gauge"
        );
        for (r, s) in ctx.status.iter().enumerate() {
            let _ = writeln!(out, "zeta_range_{name}{{range=\"{r}\"}} {}", get(s));
        }
    }
    let _ = writeln!(
        out,
        "# HELP zeta_change_feed_deletion_bytes About what the deletions kept for change \
         feeds take on this node, before compression (R-CDC-5).\n\
         # TYPE zeta_change_feed_deletion_bytes gauge\nzeta_change_feed_deletion_bytes {}\n\
         # HELP zeta_change_feed_oldest_deletion_seconds Age of the oldest of them, to a minute.\n\
         # TYPE zeta_change_feed_oldest_deletion_seconds gauge\nzeta_change_feed_oldest_deletion_seconds {}",
        ctx.deletion_bytes.load(Ordering::Relaxed),
        ctx.deletion_age.load(Ordering::Relaxed),
    );
    if let Some(db) = ctx.dbs.first() {
        let engine = db.engine();
        let (lag, max) = zeta_replica::log::LogWriter::lag(&*ctx.log);
        let debt = zeta_core::lsm::pace::Debt {
            log_unsynced: lag as usize,
            max_log_unsynced: max as usize,
            ..engine.debt()
        };
        let _ = writeln!(
            out,
            "# HELP zeta_storage_held_snapshots Snapshots running scans hold, whose \
             history the engine keeps (E-0152).\n\
             # TYPE zeta_storage_held_snapshots gauge\nzeta_storage_held_snapshots {}",
            engine.pins()
        );
        let _ = writeln!(
            out,
            "# HELP zeta_storage_memtable_bytes Bytes in the active memtable.\n\
             # TYPE zeta_storage_memtable_bytes gauge\nzeta_storage_memtable_bytes {}\n\
             # HELP zeta_storage_frozen_memtables Frozen memtables waiting for a flush.\n\
             # TYPE zeta_storage_frozen_memtables gauge\nzeta_storage_frozen_memtables {}\n\
             # HELP zeta_storage_debt_pressure Storage debt as write pacing sees it; pacing starts at 1 (R-LAT-4).\n\
             # TYPE zeta_storage_debt_pressure gauge\nzeta_storage_debt_pressure {}",
            engine.active_bytes(),
            debt.frozen,
            debt.pressure(),
        );
        let _ = writeln!(
            out,
            "# HELP zeta_storage_level_runs Sorted runs in each level.\n\
             # TYPE zeta_storage_level_runs gauge"
        );
        let levels = engine.levels();
        for (l, (runs, _)) in levels.iter().enumerate() {
            let _ = writeln!(out, "zeta_storage_level_runs{{level=\"{l}\"}} {runs}");
        }
        let _ = writeln!(
            out,
            "# HELP zeta_storage_level_bytes Bytes in each level.\n\
             # TYPE zeta_storage_level_bytes gauge"
        );
        for (l, (_, bytes)) in levels.iter().enumerate() {
            let _ = writeln!(out, "zeta_storage_level_bytes{{level=\"{l}\"}} {bytes}");
        }
    }
    out
}

fn status(ctx: &Ctx) -> String {
    let mut out = String::with_capacity(4 << 10);
    let up = ctx.started.elapsed().as_secs();
    let _ = writeln!(
        out,
        "zeta {} · node {} · replica {} · zone {} · up {}h {}m {}s",
        env!("CARGO_PKG_VERSION"),
        ctx.cfg.id,
        ctx.id,
        ctx.cfg.zone.as_deref().unwrap_or("unknown"),
        up / 3600,
        up / 60 % 60,
        up % 60
    );
    let _ = match readiness(ctx) {
        Ok(()) => writeln!(out, "ready"),
        Err(why) => writeln!(out, "not ready: {why}"),
    };
    if ctx.cfg.peers.is_empty() {
        let _ = writeln!(out, "nodes: this one alone");
    } else {
        let _ = writeln!(out, "nodes:");
        for (id, addr) in &ctx.cfg.peers {
            let me = if *id == ctx.cfg.id {
                "  (this node)"
            } else {
                ""
            };
            let _ = writeln!(out, "  {id:>3}  {addr}{me}");
        }
        for (id, (addr, _)) in ctx.book.snapshot() {
            let _ = writeln!(out, "  {id:>3}  {addr}  (joined since this node started)");
        }
    }
    let _ = writeln!(
        out,
        "\n{:>5}  {:>6}  {:>8}  {:>6}  {:>10}  {:>10}  {:>10}",
        "range", "leader", "role", "term", "commit", "applied", "last"
    );
    for (r, (l, s)) in ctx.leaders.iter().zip(ctx.status.iter()).enumerate() {
        let leader = l.load(Ordering::Relaxed);
        let role = if leader == 0 {
            "no leader"
        } else if leader == ctx.id {
            "leader"
        } else {
            "follower"
        };
        let _ = writeln!(
            out,
            "{r:>5}  {leader:>6}  {role:>8}  {:>6}  {:>10}  {:>10}  {:>10}",
            s.term.load(Ordering::Relaxed),
            s.commit.load(Ordering::Relaxed),
            s.applied.load(Ordering::Relaxed),
            s.last_index.load(Ordering::Relaxed),
        );
    }
    let _ = writeln!(out, "\nrange  voters  (learners)");
    for (r, s) in ctx.status.iter().enumerate() {
        // Invariant: no code panics while holding this lock.
        let (voters, learners) = s.members.lock().expect("members lock poisoned").clone();
        let _ = write!(out, "{r:>5} ");
        for v in voters {
            let _ = write!(out, " {v}");
        }
        if !learners.is_empty() {
            let _ = write!(out, "  (");
            for (i, l) in learners.iter().enumerate() {
                let _ = write!(out, "{}{l}", if i == 0 { "" } else { " " });
            }
            let _ = write!(out, ")");
        }
        let _ = writeln!(out);
    }
    if let Some(db) = ctx.dbs.first() {
        let engine = db.engine();
        let (lag, max) = zeta_replica::log::LogWriter::lag(&*ctx.log);
        let debt = zeta_core::lsm::pace::Debt {
            log_unsynced: lag as usize,
            max_log_unsynced: max as usize,
            ..engine.debt()
        };
        let _ = writeln!(
            out,
            "\nstorage: memtable {:.1} MiB, {} of {} frozen memtables, debt pressure {:.2}",
            engine.active_bytes() as f64 / (1 << 20) as f64,
            debt.frozen,
            debt.max_frozen,
            debt.pressure()
        );
        for (l, (runs, bytes)) in engine.levels().iter().enumerate() {
            let _ = writeln!(
                out,
                "  level {l}: {runs} runs, {:.1} MiB",
                *bytes as f64 / (1 << 20) as f64
            );
        }
    }
    let _ = writeln!(
        out,
        "admitted: {} requests, {:.1} MiB",
        ctx.admission.count.load(Ordering::Relaxed),
        ctx.admission.bytes.load(Ordering::Relaxed) as f64 / (1 << 20) as f64
    );
    out
}
