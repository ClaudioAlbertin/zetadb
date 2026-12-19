//! `zeta-server --listen ADDR --data DIR [--log-dir DIR] [--id N --peers 1=HOST:PORT,2=...]`
//!
//! Without `--peers` the node is a single-node group. In a Kubernetes
//! StatefulSet, `--peer-service SVC --cluster-size N` derive the id and the
//! peers from the pod's name instead (R-K8S-2); the Helm chart sets them.
//! The admin endpoint (R-WIRE-3) listens on the client port plus 1000
//! unless `--admin ADDR` or `--admin off` says otherwise. With `--ranges` the
//! cluster is created with that many ranges (default 1); every node must
//! be given the same count, and it cannot change afterwards (R-PART-5).
//! SIGTERM or SIGINT stops it gracefully, handing leadership to a peer
//! first (R-HA-4).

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
            "--ranges" => cfg.ranges = val().parse().unwrap_or_else(|_| usage("bad --ranges")),
            "--changes" => {
                cfg.changes = match val().as_str() {
                    "on" => true,
                    "off" => false,
                    _ => usage("bad --changes: on or off"),
                }
            }
            "--max-batch" => {
                cfg.max_batch = val().parse().unwrap_or_else(|_| usage("bad --max-batch"))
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
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    rt.block_on(async {
        let server = Server::start(cfg.clone()).await.unwrap_or_else(|e| {
            eprintln!("failed to start: {e}");
            std::process::exit(1)
        });
        eprintln!(
            "zeta-server listening on {} (data: {})",
            server.addr,
            cfg.data.display()
        );
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        eprintln!("stopping: handing off leadership");
        server.stop().await;
    });
}

fn usage(msg: &str) -> ! {
    eprintln!(
        "{msg}\nusage: zeta-server --listen ADDR --data DIR [--log-dir DIR] [--id N --peers 1=HOST:PORT,...] [--ranges N] [--changes on|off] [--cache-mb N] [--max-batch N] [--admin ADDR|off] [--peer-service SVC --cluster-size N [--pod-name NAME]]"
    );
    std::process::exit(2)
}
