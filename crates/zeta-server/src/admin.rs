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

use prometheus_client::encoding::prometheus_text::CONTENT_TYPE;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::ctx::Ctx;
use crate::logs::Limiter;
use crate::prometheus;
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
                    static LOG: Limiter = Limiter::every(1);
                    if let Some(skipped) = LOG.allow() {
                        tracing::warn!(error = %e, skipped, "accepting an admin connection failed");
                    }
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

async fn serve(mut stream: TcpStream, ctx: &Arc<Ctx>) -> std::io::Result<()> {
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
            // It asks the file system, which may hang with the disk.
            let ctx = ctx.clone();
            let page = tokio::task::spawn_blocking(move || prometheus::render(&ctx));
            let body = page.await.map_err(std::io::Error::other)?;
            respond(&mut stream, 200, CONTENT_TYPE, &body).await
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
/// started, applied every range it holds up to its leader's commit index.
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
/// A node that joined with empty data is ready only once it is settled in
/// every range it is to hold ([`Ctx::unsettled`], E-0114): until then the
/// dead replica it replaces still counts towards each quorum, and a rolling
/// restart that moved on would stop the cluster.
///
/// With `--ack memory`, a node recovering from an unclean stop is not
/// ready: stopping another node then is the majority failure that can
/// lose writes (E-0189).
pub(crate) fn readiness(ctx: &Ctx) -> Result<(), String> {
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
    if let Some(r) = (0..ctx.cfg.all_ranges()).find(|&r| ctx.leader(r) == 0) {
        return Err(format!("range {r} has no leader that this node knows of"));
    }
    if ctx.caught_up.load(Ordering::Relaxed) {
        return Ok(());
    }
    if let Some(r) = ctx.unsettled() {
        return Err(format!(
            "this node's replica {} is not yet the only member of its slot in range {r}",
            ctx.id
        ));
    }
    let now = ctx.started_ns();
    let settle = 2 * ctx.cfg.tuning.election_ticks as u64 * ctx.cfg.tick.as_nanos() as u64;
    for (r, s) in ctx.status.iter().enumerate() {
        if s.member.load(Ordering::Relaxed) != 1 {
            continue; // Not this node's.
        }
        let applied = s.applied.load(Ordering::Relaxed);
        let target = if ctx.leads(r as u32) {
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
            let up = ctx.peers.get(id).map(|p| p.up.load(Ordering::Relaxed));
            let _ = writeln!(out, "  {id:>3}  {addr}{me}{}", link(up));
        }
        for (id, (addr, peer)) in ctx.book.snapshot() {
            let up = link(Some(peer.up.load(Ordering::Relaxed)));
            let _ = writeln!(
                out,
                "  {id:>3}  {addr}  (joined since this node started){up}"
            );
        }
    }
    let _ = writeln!(
        out,
        "\n{:>5}  {:>6}  {:>9}  {:>6}  {:>10}  {:>10}  {:>10}  {:>5}",
        "range", "leader", "role", "term", "commit", "applied", "last", "lease"
    );
    for (r, s) in ctx.status.iter().enumerate() {
        let leader = ctx.leader(r as u32);
        let role = if leader == 0 {
            "no leader"
        } else if ctx.leads(r as u32) {
            "leader"
        } else if !ctx.is_member(r as u32) {
            let _ = writeln!(out, "{r:>5}  {leader:>6}  not here");
            continue;
        } else {
            "follower"
        };
        let _ = writeln!(
            out,
            "{r:>5}  {leader:>6}  {role:>9}  {:>6}  {:>10}  {:>10}  {:>10}  {:>5}",
            s.term.load(Ordering::Relaxed),
            s.commit.load(Ordering::Relaxed),
            s.applied.load(Ordering::Relaxed),
            s.last_index.load(Ordering::Relaxed),
            if s.lease.load(Ordering::Relaxed) > 0 {
                "yes"
            } else {
                "no"
            },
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
        let debt = ctx.storage_debt();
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
    let mib = |bytes: usize| bytes as f64 / (1 << 20) as f64;
    let conns = ctx.cfg.max_client_conns;
    let _ = writeln!(
        out,
        "requests: {} in hand of at most {}, {} queued, {:.1} of {:.1} MiB waiting",
        ctx.requests.load(Ordering::Relaxed),
        ctx.cfg.input_queue,
        ctx.admission.count.load(Ordering::Relaxed),
        mib(ctx.admission.bytes.load(Ordering::Relaxed)),
        mib(ctx.admission.max_bytes),
    );
    let _ = writeln!(
        out,
        "client connections: {} of at most {conns}",
        conns.saturating_sub(ctx.client_conns.available_permits())
    );
    let _ = write!(out, "refused since the start:");
    let mut none = true;
    for (reason, n) in ctx.gauges.refusals().filter(|(_, n)| *n > 0) {
        let _ = write!(out, "{} {n} by {reason}", if none { "" } else { "," });
        none = false;
    }
    let _ = writeln!(out, "{}", if none { " none" } else { "" });
    out
}

/// Whether the link to another node is up; nothing for this one.
fn link(up: Option<bool>) -> &'static str {
    match up {
        Some(true) => "  connected",
        Some(false) => "  not connected",
        None => "",
    }
}
