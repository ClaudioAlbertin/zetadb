//! `zeta-server --listen ADDR --data DIR [--log-dir DIR] [--id N --peers 1=HOST:PORT,2=...]`
//!
//! Without `--peers` the node is a single-node group. In a Kubernetes
//! StatefulSet, `--peer-service SVC --cluster-size N` derive the id and the
//! peers from the pod's name instead (R-K8S-2); the Helm chart sets them.
//! The admin endpoint (R-WIRE-3) listens on the client port plus 1000
//! unless `--admin ADDR` or `--admin off` says otherwise. With `--groups` the
//! cluster is created with that many groups (default: as many as nodes); every
//! node must then be given the same count. `zeta groups` changes it later (R-PART-5).
//! SIGTERM or SIGINT stops it gracefully, handing leadership to a peer
//! first (R-HA-4).

use tracing::level_filters::LevelFilter;
use tracing_subscriber::prelude::*;
use zeta_server::{Config, Server};

/// jemalloc rather than the system allocator: requests are allocated on
/// the network threads and freed on the replica threads, and glibc then
/// serializes those frees on the allocating thread's arena lock (E-0106).
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() {
    let mut cfg = Config {
        listen: "0.0.0.0:7400".parse().expect("valid address"),
        ..Config::default()
    };
    let mut admin: Option<String> = None;
    let mut log_level = LevelFilter::INFO;
    let (mut peer_service, mut cluster_size, mut pod_name) = (None, None, None);
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = || {
            args.next()
                .unwrap_or_else(|| usage(&format!("{a} needs a value")))
        };
        match a.as_str() {
            "--listen" => cfg.listen = val().parse().unwrap_or_else(|_| usage("bad --listen")),
            "--data" => cfg.data = val().into(),
            "--log-dir" => cfg.log_dir = Some(val().into()),
            "--id" => cfg.id = val().parse().unwrap_or_else(|_| usage("bad --id")),
            "--peers" => {
                for p in val().split(',') {
                    let (id, addr) = p.split_once('=').unwrap_or_else(|| usage("bad --peers"));
                    let id = id.parse().unwrap_or_else(|_| usage("bad --peers id"));
                    cfg.peers.insert(id, addr.to_string());
                }
            }
            "--cache-mb" => {
                cfg.db.cache_bytes = val()
                    .parse::<usize>()
                    .unwrap_or_else(|_| usage("bad --cache-mb"))
                    << 20
            }
            "--groups" => {
                let n = val().parse().ok().filter(|n| *n > 0);
                cfg.groups = n.unwrap_or_else(|| usage("bad --groups"));
            }
            "--replication-factor" => cfg.replication_factor = count(&a, &val()),
            "--cdc-retention" => {
                let d = zeta_server::parse_duration(&val())
                    .filter(|d| *d >= std::time::Duration::from_secs(60))
                    .unwrap_or_else(|| {
                        usage("bad --cdc-retention: e.g. 24h, 90m, 7d; at least 1m")
                    });
                cfg.cdc_retention = Some(d);
            }
            "--cdc-retention-size" => {
                cfg.cdc_retention_bytes = Some(size(&a, &val()) as u64);
            }
            "--max-key-size" => {
                cfg.max_key_bytes = zeta_server::parse_size(&val())
                    .filter(|n| (1..=zeta_core::limits::MAX_KEY_BYTES).contains(n))
                    .unwrap_or_else(|| {
                        usage("bad --max-key-size: e.g. 512B, 4KiB; at most 65535B")
                    });
            }
            "--max-value-size" => {
                cfg.max_value_bytes = zeta_server::parse_size(&val())
                    .filter(|n| (1..=zeta_core::limits::MAX_VALUE_BYTES).contains(n))
                    .unwrap_or_else(|| {
                        usage("bad --max-value-size: e.g. 512KiB, 16MiB; at most 1000MiB")
                    });
            }
            "--max-connections" => cfg.max_client_conns = count(&a, &val()),
            "--max-requests" => cfg.input_queue = count(&a, &val()),
            "--max-requests-per-connection" => cfg.max_inflight_per_conn = count(&a, &val()),
            "--max-waiting-size" => cfg.max_queued_bytes = size(&a, &val()),
            "--max-feed-reads" => cfg.max_feed_reads = count(&a, &val()),
            "--write-buffer-size" => cfg.set_write_buffer(size(&a, &val())),
            "--large-value-size" => {
                // A pointer to a value takes as much as a shorter one.
                cfg.db.min_blob_bytes = zeta_server::parse_size(&val())
                    .filter(|n| *n > zeta_core::lsm::BLOB_POINTER)
                    .unwrap_or_else(|| {
                        usage("bad --large-value-size: e.g. 512B, 4KiB; at least 25B")
                    });
            }
            "--follower-log-size" => cfg.tuning.max_log_bytes = size(&a, &val()) as u64,
            "--history" => cfg.db.history_ms = millis(&a, &val()),
            "--scan-idle-timeout" => cfg.db.scan_idle_ms = millis(&a, &val()),
            "--scan-max-age" => cfg.db.scan_max_ms = millis(&a, &val()),
            "--changes" => {
                cfg.changes = match val().as_str() {
                    "on" => true,
                    "off" => false,
                    _ => usage("bad --changes: on or off"),
                }
            }
            "--admin" => admin = Some(val()),
            "--peer-service" => peer_service = Some(val()),
            "--cluster-size" => {
                cluster_size = Some(
                    val()
                        .parse::<u32>()
                        .unwrap_or_else(|_| usage("bad --cluster-size")),
                )
            }
            "--pod-name" => pod_name = Some(val()),
            "--trace-collector" => cfg.trace_collector = Some(val()),
            "--log-level" => {
                log_level = match val().as_str() {
                    "error" => LevelFilter::ERROR,
                    "warn" => LevelFilter::WARN,
                    "info" => LevelFilter::INFO,
                    "debug" => LevelFilter::DEBUG,
                    _ => usage("bad --log-level: error, warn, info or debug"),
                }
            }
            "--ack" => {
                cfg.ack = match val().as_str() {
                    "disk" => zeta_server::Ack::Disk,
                    "memory" => zeta_server::Ack::Memory { forgetful: false },
                    _ => usage("--ack is disk or memory"),
                }
            }
            _ => usage(&format!("unknown argument {a}")),
        }
    }
    cfg.admin = match admin.as_deref() {
        Some("off") => None,
        Some(a) => Some(a.parse().unwrap_or_else(|_| usage("bad --admin"))),
        None => {
            // Port 0 (any free port) stays 0.
            let mut a = cfg.listen;
            if a.port() != 0 {
                a.set_port(a.port().saturating_add(1000));
            }
            Some(a)
        }
    };
    if let Some(service) = peer_service {
        if !cfg.peers.is_empty() {
            usage("--peers and --peer-service exclude each other");
        }
        let size = cluster_size.unwrap_or_else(|| usage("--peer-service needs --cluster-size"));
        // Kubernetes sets HOSTNAME to the pod's name.
        let pod = pod_name
            .or_else(|| std::env::var("HOSTNAME").ok())
            .unwrap_or_else(|| usage("--peer-service needs --pod-name or HOSTNAME"));
        let (id, peers) = zeta_server::stateful_set_peers(&pod, &service, size, cfg.listen.port())
            .unwrap_or_else(|e| usage(&e));
        cfg.id = id;
        cfg.peers = peers;
    }
    let log = init_logs(log_level);
    let (place, warnings) = zeta_server::zone::detect();
    for w in warnings {
        tracing::warn!("{w}");
    }
    (cfg.zone, cfg.region) = (place.zone, place.region);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let started = rt.block_on(async {
        let server = match Server::start(cfg.clone()).await {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "failed to start");
                return false;
            }
        };
        tracing::info!(
            addr = %server.addr,
            admin = server.admin_addr.map(tracing::field::display),
            data = %cfg.data.display(),
            node = cfg.id,
            zone = cfg.zone,
            region = cfg.region,
            groups = server.groups(),
            replication_factor = cfg.replication_factor,
            version = env!("CARGO_PKG_VERSION"),
            "listening"
        );
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        tracing::info!("stopping: handing off leadership");
        server.stop().await;
        tracing::info!("stopped");
        true
    });
    // Dropping the guard writes out the lines still queued.
    drop(log);
    if !started {
        std::process::exit(1);
    }
}

/// The value of `flag`, a number of at least 1.
fn count(flag: &str, v: &str) -> usize {
    match v.parse::<u32>() {
        Ok(n) if n > 0 => n as usize,
        _ => usage(&format!("bad {flag}: a number, at least 1")),
    }
}

/// The value of `flag`, a size of at least 1 KiB.
fn size(flag: &str, v: &str) -> usize {
    zeta_server::parse_size(v)
        .filter(|n| *n >= 1 << 10)
        .unwrap_or_else(|| usage(&format!("bad {flag}: e.g. 512KiB, 64MiB, 2GiB")))
}

/// The value of `flag`, a duration, in milliseconds.
fn millis(flag: &str, v: &str) -> u64 {
    zeta_server::parse_duration(v)
        .and_then(|d| d.as_millis().try_into().ok())
        .unwrap_or_else(|| usage(&format!("bad {flag}: e.g. 30s, 5m, 1h")))
}

/// Structured logs (R-OBS-2): one JSON object per line on stderr, written
/// by a background thread. When it falls behind, lines are dropped rather
/// than block the thread that logs. Of the libraries, nothing below INFO: at
/// DEBUG they log each packet.
fn init_logs(level: LevelFilter) -> tracing_appender::non_blocking::WorkerGuard {
    let (writer, guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .lossy(true)
        .buffered_lines_limit(10_000)
        .finish(std::io::stderr());
    let which = tracing_subscriber::filter::Targets::new()
        .with_default(level.min(LevelFilter::INFO))
        .with_target("zeta", level);
    let lines = tracing_subscriber::fmt::layer()
        .json()
        .flatten_event(true)
        .with_current_span(false)
        .with_span_list(false)
        .with_writer(writer);
    tracing_subscriber::registry()
        .with(lines)
        .with(which)
        .init();
    guard
}

fn usage(msg: &str) -> ! {
    eprintln!(
        "{msg}\nusage: zeta-server --listen ADDR --data DIR [--log-dir DIR] [--id N --peers 1=HOST:PORT,...] [--groups N] [--replication-factor N] [--changes on|off] [--cdc-retention DURATION] [--cdc-retention-size SIZE] [--max-key-size SIZE] [--max-value-size SIZE] [--max-connections N] [--max-requests N] [--max-requests-per-connection N] [--max-waiting-size SIZE] [--max-feed-reads N] [--write-buffer-size SIZE] [--large-value-size SIZE] [--follower-log-size SIZE] [--history DURATION] [--scan-idle-timeout DURATION] [--scan-max-age DURATION] [--cache-mb N] [--admin ADDR|off] [--ack disk|memory] [--trace-collector URL] [--log-level error|warn|info|debug] [--peer-service SVC --cluster-size N [--pod-name NAME]]"
    );
    std::process::exit(2)
}
