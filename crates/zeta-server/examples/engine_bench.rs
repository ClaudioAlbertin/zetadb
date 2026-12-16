//! In-process comparison of the two storage engines on a real directory:
//! load, point reads and short scans, with no network in the way.
//!
//! cargo run --release -p zeta-server --example engine_bench -- [btree|lsm] [keys]

use std::ops::Bound;
use std::sync::Arc;
use std::time::Instant;

use zeta_core::lsm::LsmOptions;
use zeta_core::rng::SimRng;
use zeta_core::store::btree::BTree;
use zeta_core::store::{Store, StoreOptions};
use zeta_server::vfs::DirVfs;

fn key(i: u64) -> Vec<u8> {
    // Spread keys like hashed primary keys, 24 bytes.
    let h = i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut k = b"\x00\x01\x00\x01".to_vec();
    k.extend_from_slice(&h.to_be_bytes());
    k.extend_from_slice(&i.to_be_bytes());
    k.extend_from_slice(b"\x00\x00\x00\x00");
    k
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let engine = args.get(1).map_or("lsm", |s| s.as_str());
    let keys: u64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(600_000);
    let dir = std::env::temp_dir().join(format!("zeta-engine-bench-{engine}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let vfs = Arc::new(DirVfs::open(&dir).unwrap());
    let store = match engine {
        "btree" => {
            let f = zeta_core::vfs::Vfs::open(&*vfs, "state.redb").unwrap();
            Store::BTree(
                BTree::open_backend(
                    f,
                    &StoreOptions {
                        cache_bytes: 1 << 30,
                        quick_repair: true,
                        sync_commits: false,
                    },
                )
                .unwrap(),
            )
        }
        _ => Store::open_lsm(vfs, "state", LsmOptions::default()).unwrap(),
    };
    let mut rng = SimRng::new(1);
    let t = Instant::now();
    let mut tag = 0;
    for chunk in 0..keys / 100 {
        tag += 1;
        store.make_room().unwrap();
        store
            .write(|w| {
                for i in chunk * 100..chunk * 100 + 100 {
                    let len = 100 + (i % 100) as usize;
                    w.insert(&key(i), &vec![i as u8; len])?;
                }
                Ok(())
            })
            .unwrap();
        store.written(tag);
        while store.background_work().unwrap() {}
    }
    store.checkpoint(tag).unwrap();
    while store.background_work().unwrap() {}
    let runs = std::fs::read_dir(&dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|x| x == "run")
        })
        .count();
    println!(
        "{engine}: load {keys} keys in {:?} ({runs} runs)",
        t.elapsed()
    );

    let n = 1_000_000;
    let t = Instant::now();
    let mut found = 0;
    for _ in 0..n {
        let view = store.read().unwrap();
        if view.get(&key(rng.range(0, keys))).unwrap().is_some() {
            found += 1;
        }
    }
    assert_eq!(found, n);
    let el = t.elapsed();
    println!("{engine}: get {:.0} ns/op", el.as_nanos() as f64 / n as f64);

    let n = 100_000;
    let t = Instant::now();
    for _ in 0..n {
        let view = store.read().unwrap();
        let lo = key(rng.range(0, keys));
        let mut seen = 0;
        view.scan(Bound::Included(&lo), Bound::Unbounded, false, |_, _| {
            seen += 1;
            Ok(seen < 100)
        })
        .unwrap();
    }
    let el = t.elapsed();
    println!(
        "{engine}: scan100 {:.0} ns/op",
        el.as_nanos() as f64 / n as f64
    );
    let _ = std::fs::remove_dir_all(&dir);
}
