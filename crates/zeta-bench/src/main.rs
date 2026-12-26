//! Load generator for the standard workloads (SPEC §4.1), run against
//! Zeta and the databases it is compared with. `zeta-bench --help` lists
//! the targets, modes and options.
//!
//! - [`workload`]: the dataset and the operations of each.
//! - [`target`]: one module per database, behind the `Target` trait.
//! - [`driver`]: how load is offered: the closed loop and the open loop.
//! - [`search`]: rated capacity, the highest rate within a p99 target.
//! - [`report`]: results on stdout, as JSON lines, and as tables.

mod cli;
mod driver;
mod report;
mod search;
mod target;
mod workload;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use serde_json::json;

use cli::{Config, Mode};
use target::Target;
use workload::{OPENING_BALANCE, Workload};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("report") {
        if let Err(e) = report::summarize(&args[1..]) {
            eprintln!("{e}");
            std::process::exit(2);
        }
        return;
    }
    let cfg = match cli::parse(&args) {
        Ok(cfg) => cfg,
        Err(e) if e.is_empty() => {
            print!("{}", cli::HELP);
            return;
        }
        Err(e) => {
            eprintln!("{e}\n\n{}", cli::HELP);
            std::process::exit(2);
        }
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("start the tokio runtime");
    match cfg.target.as_str() {
        "zeta" => rt.block_on(bench::<target::zeta::Zeta>(&cfg)),
        "postgres" => rt.block_on(bench::<target::postgres::Postgres>(&cfg)),
        "mariadb" => rt.block_on(bench::<target::mariadb::MariaDb>(&cfg)),
        "redis" => rt.block_on(bench::<target::redis::Redis>(&cfg)),
        "scylla" => rt.block_on(bench::<target::scylla::Scylla>(&cfg)),
        "sqlite" => rt.block_on(bench::<target::sqlite::Sqlite>(&cfg)),
        "tikv" => rt.block_on(bench::<target::tikv::Tikv>(&cfg)),
        #[cfg(feature = "fdb")]
        "fdb" => rt.block_on(bench::<target::fdb::Fdb>(&cfg)),
        #[cfg(not(feature = "fdb"))]
        "fdb" => {
            eprintln!("zeta-bench was built without the `fdb` feature");
            std::process::exit(2);
        }
        t => unreachable!("cli::parse accepts only known targets, not {t}"),
    }
}

/// Run every workload `cfg` names against target `T`.
async fn bench<T: Target>(cfg: &Config) {
    if let Some(w) = cfg.workloads.iter().find(|w| w.is_ledger() && !T::LEDGER) {
        eprintln!("{} does not run {w}", cfg.target);
        std::process::exit(2);
    }
    let batched = cfg.workloads.iter().find(|w| w.is_batched());
    if let Some(w) = batched.filter(|_| !T::BATCHES) {
        eprintln!("{} does not run {w}", cfg.target);
        std::process::exit(2);
    }
    let ledger = cfg.workloads.iter().any(|w| w.is_ledger());
    let shop = cfg.workloads.contains(&Workload::W8);
    if cfg.load {
        T::setup(cfg).await;
    }
    let t = Arc::new(T::open(cfg).await);
    if cfg.load {
        driver::fill(&t, cfg).await;
        if ledger {
            let t0 = Instant::now();
            t.open_accounts(cfg.records).await;
            eprintln!(
                "opened {} accounts in {:.1}s",
                cfg.records,
                t0.elapsed().as_secs_f64()
            );
        }
        if shop {
            t.open_shop().await;
        }
    }
    // New records, transfers and orders take ids far above the loaded
    // ones, and above an earlier run's on the same data (`--no-load`): a
    // million per millisecond since the epoch, which fits an i64 for
    // centuries.
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is past 1970")
        .as_millis() as u64;
    let next_id = Arc::new(AtomicU64::new(cfg.records + 1_000_000_000 + ms * 1_000_000));
    for &w in &cfg.workloads {
        match cfg.mode {
            Mode::Closed => {
                let s = driver::closed(&t, cfg, w, &next_id).await;
                report::record(cfg, w, "closed", &s, json!({}));
            }
            Mode::Rate(rate) => {
                let s = driver::open(&t, cfg, w, &next_id, rate).await;
                report::record(cfg, w, "rate", &s, json!({}));
            }
            Mode::Slo(p99_ms) => search::rated(&t, cfg, w, &next_id, p99_ms).await,
        }
        if w.is_ledger() {
            check_ledger(&*t, cfg).await;
        }
        if w == Workload::W8 {
            let s = t.shop().await;
            if let Err(e) = s.check() {
                eprintln!("W8: the shop does not add up: {e} ({s:?})");
                std::process::exit(1);
            }
            eprintln!(
                "W8: {} orders add up; {} transactions retried",
                s.orders,
                t.retries()
            );
        }
    }
}

/// W7: no money was made or lost.
async fn check_ledger<T: Target>(t: &T, cfg: &Config) {
    let l = t.ledger().await;
    assert_eq!(l.accounts, cfg.records, "accounts lost or made");
    assert_eq!(
        l.total,
        u128::from(cfg.records) * u128::from(OPENING_BALANCE),
        "money lost or made"
    );
    eprintln!(
        "ledger: {} accounts hold {} as they should; {} transfers recorded",
        l.accounts, l.total, l.transfers
    );
}
