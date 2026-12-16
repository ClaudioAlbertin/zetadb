//! `zeta-server --listen ADDR --data PATH [--cache-mb N] [--no-quick-repair]`

use std::time::Duration;

use zeta_server::{Config, Server};

fn main() {
    let mut cfg = Config {
        listen: "0.0.0.0:7400".parse().expect("valid address"),
        ..Config::default()
    };
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = || {
            args.next()
                .unwrap_or_else(|| usage(&format!("{a} needs a value")))
        };
        match a.as_str() {
            "--listen" => cfg.listen = val().parse().unwrap_or_else(|_| usage("bad --listen")),
            "--data" => cfg.data = val().into(),
            "--cache-mb" => {
                cfg.db.cache_bytes = val()
                    .parse::<usize>()
                    .unwrap_or_else(|_| usage("bad --cache-mb"))
                    << 20
            }
            "--no-quick-repair" => cfg.db.quick_repair = false,
            "--unsafe-no-fsync" => cfg.db.unsafe_no_fsync = true,
            "--max-batch" => {
                cfg.max_batch = val().parse().unwrap_or_else(|_| usage("bad --max-batch"))
            }
            _ => usage(&format!("unknown argument {a}")),
        }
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
        loop {
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
    });
}

fn usage(msg: &str) -> ! {
    eprintln!(
        "{msg}\nusage: zeta-server --listen ADDR --data PATH [--cache-mb N] [--no-quick-repair] [--max-batch N]"
    );
    std::process::exit(2)
}
