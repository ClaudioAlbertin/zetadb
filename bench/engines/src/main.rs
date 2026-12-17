//! Zeta's storage engine against fjall and RocksDB, in process, on one
//! directory, with the same keys, values, memory budget and threads.
//!
//! Zeta's Raft log is its write-ahead log, so every engine is measured as a
//! state store: no fsynced WAL (RocksDB's is off, fjall's journal is
//! written but not synced), no compression, a 64 MiB memtable and a
//! 256 MiB block cache.
//!
//! cargo run --release -- <zeta|fjall|rocksdb> [keys] [dir]

use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use zeta_core::lsm::pace::Pacer;
use zeta_core::lsm::{Lsm, LsmOptions};
use zeta_core::rng::SimRng;
use zeta_server::vfs::DirVfs;

const MEMTABLE: usize = 64 << 20;
const CACHE: usize = 256 << 20;
const VALUE: usize = 1024;
const BATCH: u64 = 100;

trait Engine: Send + Sync {
    fn write_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]);
    fn get(&self, key: &[u8]) -> bool;
    /// Visits up to `n` entries from `lo`; returns how many it saw.
    fn scan(&self, lo: &[u8], n: usize) -> usize;
    /// Waits until all background work (flushes and merges) is done.
    fn settle(&self);
    /// Engine-specific shape after settling, for the report.
    fn shape(&self) -> String {
        String::new()
    }
}

fn key(i: u64) -> Vec<u8> {
    // Spread like hashed primary keys, 24 bytes, as in the server.
    let h = i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut k = b"\x00\x01\x00\x01".to_vec();
    k.extend_from_slice(&h.to_be_bytes());
    k.extend_from_slice(&i.to_be_bytes());
    k.extend_from_slice(b"\x00\x00\x00\x00");
    k
}

fn value(rng: &mut SimRng) -> Vec<u8> {
    let mut v = vec![0u8; VALUE];
    for c in v.chunks_mut(8) {
        let r = rng.range(0, u64::MAX).to_le_bytes();
        c.copy_from_slice(&r[..c.len()]);
    }
    v
}

// ---- Zeta ----

struct Zeta {
    lsm: Arc<Lsm>,
    tag: std::sync::Mutex<u64>,
    /// Paces writes to what the engine absorbs, as the server does
    /// (R-LAT-4).
    pacer: std::sync::Mutex<Pacer>,
    epoch: Instant,
    stop: Arc<AtomicBool>,
    bg: std::sync::Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Zeta {
    fn open(dir: &Path) -> Zeta {
        let vfs = Arc::new(DirVfs::open(dir).unwrap());
        let opts = LsmOptions {
            memtable_bytes: MEMTABLE,
            cache_bytes: CACHE,
            ..LsmOptions::default()
        };
        let lsm = Arc::new(Lsm::open(vfs, "state", opts).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        // Three background threads, as the server's `zeta-storage` threads.
        let bg = (0..3)
            .map(|_| {
                let (lsm, stop) = (lsm.clone(), stop.clone());
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        if !lsm.background_work().unwrap() {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                })
            })
            .collect();
        Zeta {
            lsm,
            tag: std::sync::Mutex::new(0),
            pacer: std::sync::Mutex::new(Pacer::new()),
            epoch: Instant::now(),
            stop,
            bg: std::sync::Mutex::new(bg),
        }
    }
}

impl Drop for Zeta {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for h in self.bg.lock().unwrap().drain(..) {
            h.join().unwrap();
        }
    }
}

impl Engine for Zeta {
    fn write_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) {
        let bytes = kvs.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() as u64;
        let now = self.epoch.elapsed().as_nanos() as u64;
        let debt = self.lsm.debt();
        // No deadline here: a write always waits its turn.
        let wait = self.pacer.lock().unwrap().admit(now, bytes, debt, u64::MAX).unwrap_or(0);
        if wait > 0 {
            std::thread::sleep(Duration::from_nanos(wait));
        }
        let mut tag = self.tag.lock().unwrap();
        *tag += 1;
        let (frozen, levels) = (self.lsm.frozen(), self.lsm.levels());
        let t = Instant::now();
        self.lsm.make_room().unwrap();
        let el = t.elapsed();
        if el > Duration::from_millis(20) {
            let levels: Vec<usize> = levels.iter().map(|l| l.0).collect();
            eprintln!("stall {el:?} in make_room: {frozen} frozen, runs by level {levels:?}");
        }
        self.lsm
            .write(|w| {
                for (k, v) in kvs {
                    w.insert(k, v)?;
                }
                Ok(())
            })
            .unwrap();
        if self.lsm.active_bytes() >= self.lsm.memtable_bytes() {
            self.lsm.freeze(*tag);
        }
    }
    fn get(&self, key: &[u8]) -> bool {
        self.lsm.read().get(key).unwrap().is_some()
    }
    fn scan(&self, lo: &[u8], n: usize) -> usize {
        let mut seen = 0;
        self.lsm
            .read()
            .scan(Bound::Included(lo), Bound::Unbounded, false, |_, _| {
                seen += 1;
                Ok(seen < n)
            })
            .unwrap();
        seen
    }
    fn settle(&self) {
        let tag = *self.tag.lock().unwrap();
        self.lsm.freeze(tag);
        // Done once several checks in a row find nothing to flush, no merge
        // in progress and none to start: a worker may claim runs between
        // two of these checks.
        let mut quiet = 0;
        while quiet < 5 {
            let idle = self.lsm.frozen() == 0
                && self.lsm.merging() == 0
                && !self.lsm.background_work().unwrap()
                && self.lsm.merging() == 0;
            quiet = if idle { quiet + 1 } else { 0 };
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    fn shape(&self) -> String {
        let (_, runs, entries) = self.lsm.shape();
        let levels: Vec<String> = self
            .lsm
            .levels()
            .iter()
            .map(|(n, b)| format!("{n}/{}M", b >> 20))
            .collect();
        format!(
            "   {runs} runs, {entries} entries, levels {}",
            levels.join(" ")
        )
    }
}

// ---- fjall ----

struct Fjall {
    db: fjall::Database,
    ks: fjall::Keyspace,
}

impl Fjall {
    fn open(dir: &Path) -> Fjall {
        use fjall::config::CompressionPolicy;
        let db = fjall::Database::builder(dir)
            .cache_size(CACHE as u64)
            .manual_journal_persist(true)
            .open()
            .unwrap();
        let ks = db
            .keyspace("state", || {
                fjall::KeyspaceCreateOptions::default()
                    .max_memtable_size(MEMTABLE as u64)
                    .manual_journal_persist(true)
                    .data_block_compression_policy(CompressionPolicy::disabled())
                    .index_block_compression_policy(CompressionPolicy::disabled())
            })
            .unwrap();
        Fjall { db, ks }
    }
}

impl Engine for Fjall {
    fn write_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) {
        let mut b = self.db.batch();
        for (k, v) in kvs {
            b.insert(&self.ks, k.as_slice(), v.as_slice());
        }
        b.commit().unwrap();
    }
    fn get(&self, key: &[u8]) -> bool {
        self.ks.get(key).unwrap().is_some()
    }
    fn scan(&self, lo: &[u8], n: usize) -> usize {
        let mut seen = 0;
        for kv in self.ks.range(lo.to_vec()..).take(n) {
            let _ = kv.into_inner().unwrap();
            seen += 1;
        }
        seen
    }
    fn settle(&self) {
        while self.db.outstanding_flushes() > 0 || self.db.active_compactions() > 0 {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

// ---- RocksDB ----

struct Rocks {
    db: rocksdb::DB,
    wo: rocksdb::WriteOptions,
}

impl Rocks {
    fn open(dir: &Path) -> Rocks {
        let mut bo = rocksdb::BlockBasedOptions::default();
        bo.set_block_cache(&rocksdb::Cache::new_lru_cache(CACHE));
        bo.set_bloom_filter(10.0, false);
        bo.set_block_size(4096);
        let mut o = rocksdb::Options::default();
        o.create_if_missing(true);
        o.set_block_based_table_factory(&bo);
        o.set_write_buffer_size(MEMTABLE);
        o.set_max_write_buffer_number(4);
        o.set_compression_type(rocksdb::DBCompressionType::None);
        let db = rocksdb::DB::open(&o, dir).unwrap();
        let mut wo = rocksdb::WriteOptions::default();
        wo.disable_wal(true);
        Rocks { db, wo }
    }
}

impl Engine for Rocks {
    fn write_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) {
        let mut b = rocksdb::WriteBatch::default();
        for (k, v) in kvs {
            b.put(k, v);
        }
        self.db.write_opt(b, &self.wo).unwrap();
    }
    fn get(&self, key: &[u8]) -> bool {
        self.db.get_pinned(key).unwrap().is_some()
    }
    fn scan(&self, lo: &[u8], n: usize) -> usize {
        let mut it = self.db.raw_iterator();
        it.seek(lo);
        let mut seen = 0;
        while it.valid() && seen < n {
            let _ = (it.key(), it.value());
            seen += 1;
            it.next();
        }
        seen
    }
    fn settle(&self) {
        self.db.flush().unwrap();
        let busy = |p| self.db.property_int_value(p).unwrap().unwrap_or(0) > 0;
        use rocksdb::properties::{COMPACTION_PENDING, NUM_RUNNING_COMPACTIONS};
        while busy(COMPACTION_PENDING) || busy(NUM_RUNNING_COMPACTIONS) {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

// ---- workloads ----

fn report(name: &str, label: &str, ops: u64, el: Duration, h: &Histogram<u64>) {
    println!(
        "{name:8} {label:12} {:>10.0} ops/s   p50 {:>8.1}us  p99 {:>8.1}us  p99.9 {:>9.1}us  max {:>9.1}ms",
        ops as f64 / el.as_secs_f64(),
        h.value_at_quantile(0.5) as f64 / 1e3,
        h.value_at_quantile(0.99) as f64 / 1e3,
        h.value_at_quantile(0.999) as f64 / 1e3,
        h.max() as f64 / 1e6,
    );
}

/// Bytes this process has caused to be written to storage so far, where
/// the OS reports it (Linux): flushes and compactions included, so the
/// difference over a phase shows the engine's write amplification.
fn disk_written() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    io.lines()
        .find_map(|l| l.strip_prefix("write_bytes:"))
        .and_then(|v| v.trim().parse().ok())
}

/// "wrote N MiB (x per byte written by the user)" since `since`.
fn wrote(since: Option<u64>, user_bytes: u64) -> String {
    match (since, disk_written()) {
        (Some(a), Some(b)) => format!(
            "   wrote {} MiB ({:.1}x)",
            (b - a) >> 20,
            (b - a) as f64 / user_bytes as f64
        ),
        _ => String::new(),
    }
}

fn hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap()
}

/// Writes every key in `order` once, in batches; latency is per batch.
fn writes(e: &dyn Engine, name: &str, label: &str, order: &[u64], rng: &mut SimRng) {
    let mut h = hist();
    let t = Instant::now();
    let w0 = disk_written();
    for chunk in order.chunks(BATCH as usize) {
        let kvs: Vec<_> = chunk.iter().map(|&i| (key(i), value(rng))).collect();
        let s = Instant::now();
        e.write_batch(&kvs);
        h.record(s.elapsed().as_nanos() as u64).unwrap();
    }
    let el = t.elapsed();
    report(name, label, order.len() as u64, el, &h);
    let user = order.len() as u64 * (key(0).len() + VALUE) as u64;
    println!("{name:8} {label:12} {}", wrote(w0, user));
}

fn reads(e: &Arc<dyn Engine>, name: &str, threads: u64, keys: u64) {
    let per = 400_000;
    let t = Instant::now();
    let hs: Vec<Histogram<u64>> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|th| {
                let e = e.clone();
                s.spawn(move || {
                    let mut rng = SimRng::new(100 + th);
                    let mut h = hist();
                    for _ in 0..per {
                        let s = Instant::now();
                        assert!(e.get(&key(rng.range(0, keys))));
                        h.record(s.elapsed().as_nanos() as u64).unwrap();
                    }
                    h
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let el = t.elapsed();
    let mut h = hist();
    for x in &hs {
        h.add(x).unwrap();
    }
    report(name, &format!("get x{threads}"), per * threads, el, &h);
}

fn scans(e: &dyn Engine, name: &str, keys: u64) {
    let n = 50_000;
    let mut rng = SimRng::new(7);
    let mut h = hist();
    let t = Instant::now();
    for _ in 0..n {
        let s = Instant::now();
        let lo = key(rng.range(0, keys));
        assert!(e.scan(&lo, 100) > 0);
        h.record(s.elapsed().as_nanos() as u64).unwrap();
    }
    report(name, "scan100", n, t.elapsed(), &h);
}

fn dir_bytes(p: &Path) -> u64 {
    std::fs::read_dir(p)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| {
                    let m = e.metadata().unwrap();
                    if m.is_dir() {
                        dir_bytes(&e.path())
                    } else {
                        m.len()
                    }
                })
                .sum()
        })
        .unwrap_or(0)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let name = args.get(1).map_or("zeta", |s| s.as_str()).to_string();
    let keys: u64 = args
        .get(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_000_000);
    let base = args
        .get(3)
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!("engine-compare-{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let e: Arc<dyn Engine> = match name.as_str() {
        "zeta" => Arc::new(Zeta::open(&dir)),
        "fjall" => Arc::new(Fjall::open(&dir)),
        "rocksdb" => Arc::new(Rocks::open(&dir)),
        other => panic!("unknown engine {other}"),
    };
    let mut rng = SimRng::new(1);

    // Load in random order, then overwrite everything in another random
    // order, so compaction runs under the writes.
    let mut order: Vec<u64> = (0..keys).collect();
    for i in (1..order.len()).rev() {
        order.swap(i, rng.range(0, i as u64 + 1) as usize);
    }
    let w0 = disk_written();
    writes(&*e, &name, "load", &order, &mut rng);
    for i in (1..order.len()).rev() {
        order.swap(i, rng.range(0, i as u64 + 1) as usize);
    }
    writes(&*e, &name, "overwrite", &order, &mut rng);
    let t = Instant::now();
    e.settle();
    println!(
        "{name:8} settle       {:>8.2} s   on disk {} MiB{}",
        t.elapsed().as_secs_f64(),
        dir_bytes(&dir) >> 20,
        e.shape()
    );
    // Everything written for the load and the overwrite, once settled.
    let user = 2 * keys * (key(0).len() + VALUE) as u64;
    println!("{name:8} in all       {}", wrote(w0, user));

    reads(&e, &name, 1, keys);
    reads(&e, &name, 4, keys);
    scans(&*e, &name, keys);
    drop(e);
    let _ = std::fs::remove_dir_all(&dir);
}
