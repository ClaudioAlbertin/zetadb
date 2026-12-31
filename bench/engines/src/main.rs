//! Zeta's storage engine against fjall, RocksDB and Bf-Tree, in process,
//! on one directory, with the same keys, values, memory budget and threads.
//!
//! Zeta's Raft log is its write-ahead log, so every engine is measured as a
//! state store: no fsynced WAL (RocksDB's is off, fjall's journal is
//! written but not synced), no compression, a 64 MiB memtable and a
//! 256 MiB block cache. Writes go in batches of 100 keys, latency per
//! batch; loads write keys in random order.
//!
//! cargo run --release -- <engine> [keys] [dir]
//!
//! Engines: zeta, fjall, rocksdb (leveled), rocksdb-blob (leveled, values
//! of 512 B and more in blob files, as Zeta keeps them), rocksdb-universal
//! (tiered), bftree (Bf-Tree, a B-tree with mini-pages), hashlog (every key
//! in memory, values in an append-only log). ENGINE_VALUE sets
//! the value size (default 1024), ENGINE_MEMTABLE the memtable bytes.
//! `scripts/bench-engines.sh` runs the comparison.

use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod hashlog;

// The server's allocator (E-0106), so Zeta and the other Rust engines run
// as they would in production; glibc's per-thread arenas held 400 MiB of
// freed cache blocks in a 4-thread read pass (E-0176). RocksDB's own C++
// allocations use the C library's malloc: scripts/bench-engines-linux.sh
// preloads jemalloc for them, as RocksDB is commonly deployed.
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use hdrhistogram::Histogram;
use zeta_core::lsm::pace::{Pacer, PERIOD_NS};
use zeta_core::lsm::{Lsm, LsmOptions};
use zeta_core::rng::SimRng;
use zeta_server::vfs::DirVfs;

const CACHE: usize = 256 << 20;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Memtable bytes (ENGINE_MEMTABLE, default 64 MiB).
fn memtable() -> usize {
    env_usize("ENGINE_MEMTABLE", 64 << 20)
}

/// Value bytes (ENGINE_VALUE, default 1 KiB).
fn value_len() -> usize {
    env_usize("ENGINE_VALUE", 1024)
}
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
    let mut v = vec![0u8; value_len()];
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
    pacer: Pacer,
    epoch: Instant,
    stop: Arc<AtomicBool>,
    /// Background threads inside the engine now, for `settle`.
    working: Arc<AtomicUsize>,
    bg: std::sync::Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Zeta {
    fn open(dir: &Path) -> Zeta {
        let vfs: Arc<dyn zeta_core::vfs::Vfs> = if direct() {
            Arc::new(UncachedVfs(DirVfs::open(dir).unwrap(), dir.to_path_buf()))
        } else {
            Arc::new(DirVfs::open(dir).unwrap())
        };
        let opts = LsmOptions {
            memtable_bytes: memtable(),
            cache_bytes: CACHE,
            ..LsmOptions::default()
        };
        let lsm = Arc::new(Lsm::open(vfs, "state", opts).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let working = Arc::new(AtomicUsize::new(0));
        // Three background threads, as the server's `zeta-storage` threads.
        let bg = (0..3)
            .map(|_| {
                let (lsm, stop, working) = (lsm.clone(), stop.clone(), working.clone());
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        working.fetch_add(1, Ordering::SeqCst);
                        let worked = lsm.background_work().unwrap_or_else(|e| {
                            // A thread that only died would leave `settle`
                            // waiting for its work for ever.
                            eprintln!("background work failed: {e}");
                            std::process::exit(1);
                        });
                        working.fetch_sub(1, Ordering::SeqCst);
                        if !worked {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                })
            })
            .collect();
        Zeta {
            lsm,
            tag: std::sync::Mutex::new(0),
            pacer: Pacer::new(),
            epoch: Instant::now(),
            stop,
            working,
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
        let now = || self.epoch.elapsed().as_nanos() as u64;
        let (began, debt) = (now(), self.lsm.debt());
        // No deadline here: a write always waits its turn.
        let turn = self.pacer.admit(began, bytes, debt, u64::MAX);
        if let Some(turn) = turn.expect("no limit") {
            loop {
                let left = self.pacer.wait(now(), &turn, self.lsm.debt());
                if left == 0 {
                    break;
                }
                std::thread::sleep(Duration::from_nanos(left.min(PERIOD_NS)));
            }
        }
        let wait = now() - began;
        let trace = std::env::var_os("ENGINE_TRACE").is_some();
        if trace && wait > 2_000_000 {
            eprintln!("slow: paced {:.1} ms, debt {debt:?}", wait as f64 / 1e6);
        }
        let mut tag = self.tag.lock().unwrap();
        *tag += 1;
        let (frozen, levels) = (self.lsm.frozen(), self.lsm.levels());
        let t = Instant::now();
        self.lsm.make_room().unwrap();
        let el = t.elapsed();
        if trace && el > Duration::from_millis(2) {
            eprintln!("slow: make_room {el:?}, {frozen} frozen");
        }
        if el > Duration::from_millis(20) {
            let levels: Vec<usize> = levels.iter().map(|l| l.0).collect();
            eprintln!("stall {el:?} in make_room: {frozen} frozen, runs by level {levels:?}");
        }
        let t = Instant::now();
        self.lsm
            .write(|w| {
                for (k, v) in kvs {
                    w.insert(k, v)?;
                }
                Ok(())
            })
            .unwrap();
        if trace && t.elapsed() > Duration::from_millis(2) {
            eprintln!("slow: write {:?}", t.elapsed());
        }
        let t = Instant::now();
        if self.lsm.active_bytes() >= self.lsm.memtable_bytes() {
            self.lsm.freeze(*tag);
        }
        if trace && t.elapsed() > Duration::from_millis(2) {
            eprintln!("slow: freeze {:?}", t.elapsed());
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
        // Done once several checks in a row find nothing to flush, no
        // background thread at work and no merge to start: a thread may
        // start one between two of these checks.
        let mut quiet = 0;
        while quiet < 5 {
            let idle = self.lsm.frozen() == 0
                && self.working.load(Ordering::SeqCst) == 0
                && !self.lsm.background_work().unwrap()
                && self.working.load(Ordering::SeqCst) == 0;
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
                    .max_memtable_size(memtable() as u64)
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

#[cfg(feature = "rocksdb")]
struct Rocks {
    db: rocksdb::DB,
    wo: rocksdb::WriteOptions,
}

#[cfg(feature = "rocksdb")]
impl Rocks {
    fn open(dir: &Path, universal: bool, blobs: bool) -> Rocks {
        let mut bo = rocksdb::BlockBasedOptions::default();
        // One cache for blocks and blob values, as RocksDB recommends for
        // blob files, like Zeta's.
        let cache = rocksdb::Cache::new_lru_cache(CACHE);
        bo.set_block_cache(&cache);
        bo.set_bloom_filter(10.0, false);
        bo.set_block_size(4096);
        let mut o = rocksdb::Options::default();
        o.create_if_missing(true);
        o.set_block_based_table_factory(&bo);
        o.set_write_buffer_size(memtable());
        if universal {
            // Tiered: sorted runs are merged by size, never level by level.
            o.set_compaction_style(rocksdb::DBCompactionStyle::Universal);
        }
        if blobs {
            // Values of 512 B and more in blob files, as Zeta does.
            o.set_enable_blob_files(true);
            o.set_min_blob_size(512);
            o.set_enable_blob_gc(true);
            o.set_blob_cache(&cache);
        }
        // Three background threads, as Zeta's harness runs.
        o.set_max_background_jobs(3);
        if direct() {
            o.set_use_direct_reads(true);
            o.set_use_direct_io_for_flush_and_compaction(true);
        }
        o.set_max_write_buffer_number(4);
        o.set_compression_type(rocksdb::DBCompressionType::None);
        let db = rocksdb::DB::open(&o, dir).unwrap();
        let mut wo = rocksdb::WriteOptions::default();
        wo.disable_wal(true);
        Rocks { db, wo }
    }
}

#[cfg(feature = "rocksdb")]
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
        // Universal compaction can leave a compaction "pending" that it
        // never starts; stop waiting after 20 s.
        let t = Instant::now();
        while (busy(COMPACTION_PENDING) || busy(NUM_RUNNING_COMPACTIONS))
            && t.elapsed() < Duration::from_secs(20)
        {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    fn shape(&self) -> String {
        let files: Vec<String> = (0..7)
            .map(|l| {
                self.db
                    .property_value(format!("rocksdb.num-files-at-level{l}").as_str())
                    .ok()
                    .flatten()
                    .unwrap_or_default()
            })
            .collect();
        if std::env::var_os("ENGINE_TRACE").is_some() {
            eprintln!(
                "{}",
                self.db
                    .property_value("rocksdb.stats")
                    .ok()
                    .flatten()
                    .unwrap_or_default()
            );
        }
        format!("   files by level {}", files.join("/"))
    }
}

// ---- Bf-Tree ----

/// Bf-Tree (VLDB 2024): a B-tree whose memory holds variable-size
/// "mini-pages" (buffered writes and hot records) in a circular buffer;
/// a dirty mini-page is merged into its 4 KiB leaf page in place when
/// evicted. No checkpoint here: as for the others, the Raft log would be
/// the WAL, but Bf-Tree has no way to make its state durable up to a point
/// short of a full snapshot, so this measures steady-state writes only.
struct Bf {
    t: bf_tree::BfTree,
}

impl Bf {
    fn open(dir: &Path) -> Bf {
        let mut c = bf_tree::Config::new(dir.join("bf.idx"), CACHE);
        c.storage_backend(bf_tree::StorageBackend::Std)
            .cb_max_key_len(32)
            .leaf_page_size(env_usize("ENGINE_BF_LEAF", 4096));
        Bf {
            t: bf_tree::BfTree::with_config(c, None).unwrap(),
        }
    }
}

impl Engine for Bf {
    fn write_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) {
        for (k, v) in kvs {
            assert!(matches!(
                self.t.insert(k, v),
                bf_tree::LeafInsertResult::Success
            ));
        }
    }
    fn get(&self, key: &[u8]) -> bool {
        let mut buf = [0u8; 4096];
        matches!(
            self.t.read(key, &mut buf),
            bf_tree::LeafReadResult::Found(_)
        )
    }
    fn scan(&self, lo: &[u8], n: usize) -> usize {
        let mut buf = [0u8; 4096];
        let mut it = self
            .t
            .scan_with_count(lo, n, bf_tree::ScanReturnField::KeyAndValue)
            .unwrap();
        let mut seen = 0;
        while it.next(&mut buf).is_some() {
            seen += 1;
        }
        seen
    }
    fn settle(&self) {}
}

// ---- hash log ----

/// Every key in memory, values appended to segment files (`hashlog.rs`).
struct Hash(hashlog::HashLog);

impl Engine for Hash {
    fn write_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) {
        self.0.write_batch(kvs)
    }
    fn get(&self, key: &[u8]) -> bool {
        self.0.get(key)
    }
    fn scan(&self, lo: &[u8], n: usize) -> usize {
        self.0.scan(lo, n)
    }
    fn settle(&self) {
        self.0.settle()
    }
    fn shape(&self) -> String {
        self.0.shape()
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
/// ENGINE_IO_FIELD=wchar counts bytes handed to write calls instead, for
/// runs on a RAM file system, where nothing reaches a block device.
fn disk_written() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        use libproc::pid_rusage::{pidrusage, RUsageInfoV2};
        return pidrusage::<RUsageInfoV2>(std::process::id() as i32)
            .ok()
            .map(|r| r.ri_diskio_byteswritten);
    }
    #[allow(unreachable_code)]
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    let field = format!(
        "{}:",
        std::env::var("ENGINE_IO_FIELD").unwrap_or("write_bytes".into())
    );
    io.lines()
        .find_map(|l| l.strip_prefix(field.as_str()))
        .and_then(|v| v.trim().parse().ok())
}

/// Bytes this process has read from storage so far (not from the page
/// cache), where the OS reports it: what a read phase cost the device.
fn disk_read() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        use libproc::pid_rusage::{pidrusage, RUsageInfoV2};
        return pidrusage::<RUsageInfoV2>(std::process::id() as i32)
            .ok()
            .map(|r| r.ri_diskio_bytesread);
    }
    #[allow(unreachable_code)]
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    io.lines()
        .find_map(|l| l.strip_prefix("read_bytes:"))
        .and_then(|v| v.trim().parse().ok())
}

/// "read N KiB an operation from the device" since `since`.
fn read_per_op(name: &str, label: &str, since: Option<u64>, ops: u64) {
    if let (Some(a), Some(b)) = (since, disk_read()) {
        println!(
            "{name:8} {label:12}    read {:.1} KiB an op from the device",
            (b - a) as f64 / 1024.0 / ops as f64
        );
    }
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
/// Writes `order` in batches. With `probe`, reads are sampled at each
/// tenth of the writes ([`Probe`]); the time they take is left out of the
/// writes' throughput, their device reads out of the written bytes' count
/// (which counts writes only).
fn writes(
    e: &Arc<dyn Engine>,
    name: &str,
    label: &str,
    order: &[u64],
    rng: &mut SimRng,
    mut probe: Option<&mut Probe>,
) {
    let mut h = hist();
    let t = Instant::now();
    let mut paused = Duration::ZERO;
    let w0 = disk_written();
    let tenth = order.len().div_ceil(10).max(1);
    for (n, chunk) in order.chunks(BATCH as usize).enumerate() {
        let kvs: Vec<_> = chunk.iter().map(|&i| (key(i), value(rng))).collect();
        let s = Instant::now();
        e.write_batch(&kvs);
        h.record(s.elapsed().as_nanos() as u64).unwrap();
        let done = (n + 1) * BATCH as usize;
        if let Some(p) = probe.as_deref_mut() {
            if done / tenth != (done - chunk.len()) / tenth {
                let s = Instant::now();
                p.sample(e);
                paused += s.elapsed();
            }
        }
    }
    let el = t.elapsed() - paused;
    report(name, label, order.len() as u64, el, &h);
    let user = order.len() as u64 * (key(0).len() + value_len()) as u64;
    println!("{name:8} {label:12} {}", wrote(w0, user));
}

/// Reads sampled while the writes go on (`rw-get x4`, `rw-scan100`): at
/// each tenth of the overwrite, 4 threads read 5,000 keys each and one
/// thread scans 500 times. Reads right after the writes see level 0 at
/// one point of its cycle of flushes and merges, which differs between
/// engines and builds by chance (T-085); the samples cover the cycle, with
/// compaction running.
struct Probe {
    keys: u64,
    rng: SimRng,
    gets: Histogram<u64>,
    get_time: Duration,
    get_read: u64,
    scans: Histogram<u64>,
    scan_time: Duration,
    scan_read: u64,
}

impl Probe {
    const GETS: u64 = 5_000;
    const SCANS: u64 = 500;

    fn new(keys: u64) -> Probe {
        Probe {
            keys,
            rng: SimRng::new(11),
            gets: hist(),
            get_time: Duration::ZERO,
            get_read: 0,
            scans: hist(),
            scan_time: Duration::ZERO,
            scan_read: 0,
        }
    }

    fn sample(&mut self, e: &Arc<dyn Engine>) {
        let keys = self.keys;
        let seed = self.rng.next_u64();
        let r0 = disk_read();
        let t = Instant::now();
        let hs: Vec<Histogram<u64>> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..4)
                .map(|th| {
                    let e = e.clone();
                    s.spawn(move || {
                        let mut rng = SimRng::new(seed ^ th);
                        let mut h = hist();
                        for _ in 0..Self::GETS {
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
        self.get_time += t.elapsed();
        for h in &hs {
            self.gets.add(h).unwrap();
        }
        let r1 = disk_read();
        let t = Instant::now();
        for _ in 0..Self::SCANS {
            let s = Instant::now();
            let lo = key(self.rng.range(0, keys));
            assert!(e.scan(&lo, 100) > 0);
            self.scans.record(s.elapsed().as_nanos() as u64).unwrap();
        }
        self.scan_time += t.elapsed();
        if let (Some(a), Some(b), Some(c)) = (r0, r1, disk_read()) {
            self.get_read += b - a;
            self.scan_read += c - b;
        }
    }

    fn report(&self, name: &str) {
        for (label, h, t, rd) in [
            ("rw-get x4", &self.gets, self.get_time, self.get_read),
            ("rw-scan100", &self.scans, self.scan_time, self.scan_read),
        ] {
            report(name, label, h.len(), t, h);
            if disk_read().is_some() {
                println!(
                    "{name:8} {label:12}    read {:.1} KiB an op from the device",
                    rd as f64 / 1024.0 / h.len() as f64
                );
            }
        }
    }
}

/// The process's peak resident memory, in MiB.
fn peak_rss_mib() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        use libproc::pid_rusage::{pidrusage, RUsageInfoV4};
        return pidrusage::<RUsageInfoV4>(std::process::id() as i32)
            .ok()
            .map(|r| r.ri_lifetime_max_phys_footprint >> 20);
    }
    #[allow(unreachable_code)]
    let st = std::fs::read_to_string("/proc/self/status").ok()?;
    st.lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse::<u64>().ok())
        .map(|kb| kb >> 10)
}

#[derive(Clone, Copy, PartialEq)]
enum Reads {
    /// Keys loaded, chosen uniformly.
    Uniform,
    /// Keys never loaded.
    Absent,
    /// 90% of reads to 10% of the keys, spread over the key space.
    Hot,
}

fn reads(e: &Arc<dyn Engine>, name: &str, threads: u64, keys: u64, mode: Reads) {
    let per = if direct() { 100_000 } else { 400_000 };
    let (hot, absent) = (mode == Reads::Hot, mode == Reads::Absent);
    let r0 = disk_read();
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
                        let i = if hot && rng.range(0, 10) < 9 {
                            rng.range(0, (keys / 10).max(1))
                        } else {
                            rng.range(0, keys)
                        };
                        // Absent keys: the same shape, past the loaded range.
                        let found = e.get(&key(if absent { keys + i } else { i }));
                        assert_eq!(found, !absent);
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
    let label = match mode {
        Reads::Uniform => format!("get x{threads}"),
        Reads::Absent => format!("miss x{threads}"),
        Reads::Hot => format!("hot x{threads}"),
    };
    report(name, &label, per * threads, el, &h);
    read_per_op(name, &label, r0, per * threads);
}

fn scans(e: &dyn Engine, name: &str, keys: u64) {
    // ENGINE_SCANS: how many (default 50,000; more to profile them).
    // Fewer past the page cache, where each costs device reads.
    let n = env_usize("ENGINE_SCANS", if direct() { 5_000 } else { 50_000 }) as u64;
    let mut rng = SimRng::new(7);
    let mut h = hist();
    let r0 = disk_read();
    let t = Instant::now();
    for _ in 0..n {
        let s = Instant::now();
        let lo = key(rng.range(0, keys));
        assert!(e.scan(&lo, 100) > 0);
        h.record(s.elapsed().as_nanos() as u64).unwrap();
    }
    report(name, "scan100", n, t.elapsed(), &h);
    read_per_op(name, "scan100", r0, n);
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
        #[cfg(feature = "rocksdb")]
        "rocksdb" => Arc::new(Rocks::open(&dir, false, false)),
        #[cfg(feature = "rocksdb")]
        "rocksdb-blob" => Arc::new(Rocks::open(&dir, false, true)),
        #[cfg(feature = "rocksdb")]
        "rocksdb-universal" => Arc::new(Rocks::open(&dir, true, false)),
        "bftree" => Arc::new(Bf::open(&dir)),
        "hashlog" => Arc::new(Hash(hashlog::HashLog::open(&dir))),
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
    writes(&e, &name, "load", &order, &mut rng, None);
    for i in (1..order.len()).rev() {
        order.swap(i, rng.range(0, i as u64 + 1) as usize);
    }
    let mut probe = Probe::new(keys);
    writes(&e, &name, "overwrite", &order, &mut rng, Some(&mut probe));
    probe.report(&name);
    let t = Instant::now();
    e.settle();
    println!(
        "{name:8} settle       {:>8.2} s   on disk {} MiB{}",
        t.elapsed().as_secs_f64(),
        dir_bytes(&dir) >> 20,
        e.shape()
    );
    // Everything written for the load and the overwrite, once settled.
    let user = 2 * keys * (key(0).len() + value_len()) as u64;
    println!("{name:8} in all       {}", wrote(w0, user));

    // What the engine writes while only reads run: compaction left over,
    // and any that reads set off (Zeta's scans, E-0173).
    let r0 = disk_written();
    reads(&e, &name, 1, keys, Reads::Uniform);
    reads(&e, &name, 4, keys, Reads::Uniform);
    // ENGINE_WARM: point reads once more, once the cache has seen them all,
    // to tell cold misses from steady-state latency.
    if std::env::var_os("ENGINE_WARM").is_some() {
        reads(&e, &name, 1, keys, Reads::Uniform);
    }
    reads(&e, &name, 1, keys, Reads::Absent);
    // ENGINE_HOT: skewed reads as well, 90% of them to 10% of the keys.
    if std::env::var_os("ENGINE_HOT").is_some() {
        reads(&e, &name, 1, keys, Reads::Hot);
        reads(&e, &name, 4, keys, Reads::Hot);
    }
    scans(&*e, &name, keys);
    println!("{name:8} reads        {}", wrote(r0, user));
    println!("{name:8} after reads {}", e.shape());
    if let Some(m) = peak_rss_mib() {
        println!("{name:8} memory       peak {m} MiB");
    }
    drop(e);
    let _ = std::fs::remove_dir_all(&dir);
}

/// ENGINE_DIRECT: bypass the operating system's page cache, so that reads
/// the engines' own caches miss cost a real device read (RocksDB's direct
/// I/O; for Zeta, files opened with F_NOCACHE on macOS).
fn direct() -> bool {
    std::env::var_os("ENGINE_DIRECT").is_some()
}

/// Zeta's directory with the page cache bypassed: as `DirVfs`, but each
/// file is opened uncached.
struct UncachedVfs(DirVfs, std::path::PathBuf);

#[derive(Debug)]
struct UncachedFile(std::fs::File);

impl zeta_core::vfs::File for UncachedFile {
    fn len(&self) -> std::io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.0, out, offset)
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> std::io::Result<()> {
        self.0.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(&self.0, data, offset)
    }
}

impl zeta_core::vfs::Vfs for UncachedVfs {
    fn open(&self, name: &str) -> std::io::Result<zeta_core::vfs::VfsFile> {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.1.join(name))?;
        #[cfg(target_os = "macos")]
        rustix::fs::fcntl_nocache(&f, true)?;
        Ok(zeta_core::vfs::VfsFile(Arc::new(UncachedFile(f))))
    }
    fn remove(&self, name: &str) -> std::io::Result<()> {
        self.0.remove(name)
    }
    fn list(&self) -> std::io::Result<Vec<String>> {
        self.0.list()
    }
    fn sync_dir(&self) -> std::io::Result<()> {
        self.0.sync_dir()
    }
}
