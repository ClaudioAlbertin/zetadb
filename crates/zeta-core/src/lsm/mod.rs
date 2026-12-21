//! Zeta's own storage engine for the replicated state machine: a small
//! log-structured merge tree **without a write-ahead log** (E-0042).
//!
//! The Raft log is already the node's durable record of every write
//! (E-0034), so the state machine needs no log of its own. It only needs to
//! make its state durable from time to time without ever blocking apply,
//! which is what redb could not do (E-0037).
//!
//! ```text
//!   write ──► active memtable ──freeze──► frozen memtables ──flush──► level 0
//!              (in memory)                (in memory)          (runs overlap)
//!                                                                  │ compaction
//!                                  levels 1..n: runs with disjoint ◄┘
//!                                  key ranges, each level larger
//! ```
//!
//! - **Writes** go to the active memtable, tagged with a commit sequence
//!   number, so readers see exactly the commits in their snapshot.
//! - The caller **freezes** the memtable with a tag (the Raft index it
//!   reflects) when it grows past a size, or on request.
//! - **Background work** ([`Lsm::background_work`]) flushes frozen
//!   memtables to immutable sorted runs in level 0 and compacts runs down
//!   the levels (leveled, as in RocksDB: E-0057). It runs on the caller's
//!   threads: the server gives it threads of its own, the
//!   simulator runs it at chosen moments. The engine itself spawns nothing
//!   and does all I/O through the [`Vfs`] (R-EXEC-3).
//! - The **manifest** names the live runs with their levels and the tag of
//!   the newest flushed memtable: the *durable tag*. After a crash the
//!   engine holds exactly the state as of that tag, and Raft replays the
//!   rest.
//! - **Backpressure:** if frozen memtables pile up beyond a limit, the
//!   writer flushes one itself. That only happens when background work falls
//!   behind.

mod memtable;
pub mod pace;
mod run;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use crate::crc::crc32c;
use crate::error::{Error, Result};
use crate::vfs::Vfs;
use bytes::Bytes;
use memtable::{Entry, Memtable};
use run::{
    BlobRef, BlobWriter, BlockCache, MIN_BLOB, Raw, Run, RunCursor, RunWriter, blob_name,
    blob_target, read_blob,
};

#[derive(Clone, Debug)]
pub struct LsmOptions {
    /// Freeze the active memtable once it holds this much.
    pub memtable_bytes: usize,
    /// Most frozen memtables waiting for a flush before the writer flushes
    /// one itself.
    pub max_frozen: usize,
    /// Each level below the first holds this many times as much as the one
    /// above it (at least 2).
    pub size_ratio: u64,
    /// Bytes of verified blocks to keep in memory.
    pub cache_bytes: usize,
}

impl Default for LsmOptions {
    fn default() -> Self {
        LsmOptions {
            memtable_bytes: 64 << 20,
            max_frozen: 4,
            size_ratio: 10,
            cache_bytes: 256 << 20,
        }
    }
}

/// Level 1 holds as much as this many memtables.
const L1_MEMTABLES: usize = 4;
/// Level 0 is compacted into level 1 once it has [`L0_MIN`] runs holding,
/// with the values they point to, this many times what level 1's runs
/// hold; or once it has [`L0_RUNS`] runs. Compacting level 0 rewrites all
/// of level 1 it overlaps, so a larger batch spreads that over more new
/// data. Runs of pointers to large values are small beside the data they
/// stand for, and still go at `L0_MIN` (E-0172).
const L0_BATCH: f64 = 2.0;
/// Fewest runs level 0 is compacted at.
const L0_MIN: usize = 4;
/// Most runs level 0 gathers before it is compacted. Reads check every
/// level-0 run, up to [`L0_STALL`] while compactions fall behind.
pub(crate) const L0_RUNS: usize = 12;
/// At this many runs in level 0, writers stall until a compaction is done.
const L0_STALL: usize = 36;
/// Compactions background work runs at once. With more workers than this,
/// one is always free to flush, so writers rarely wait for memory, as with
/// RocksDB's flush slot. A stalled writer may still start one more.
const BACKGROUND_COMPACTIONS: usize = 1;
/// Flushes that run at once. A flush spends about half its time waiting for
/// its data to reach the disk; a second one writes meanwhile (E-0059).
const MAX_FLUSHES: usize = 2;
/// Most replaced versions kept for background work to free.
const MAX_RETIRED: usize = 64;

fn se(e: impl std::fmt::Display) -> Error {
    Error::Storage(e.to_string())
}

/// Everything a reader needs, as of one moment.
struct Version {
    mem: Arc<Memtable>,
    /// Frozen memtables with their tags, newest first.
    frozen: Vec<(Arc<Memtable>, u64)>,
    /// Level 0: runs flushed from memtables, newest first. Their key ranges
    /// overlap.
    l0: Vec<Arc<Run>>,
    /// Levels 1 and below (`levels[0]` is level 1): each holds runs with
    /// disjoint key ranges, in key order, and older data than the levels
    /// above it.
    levels: Vec<Vec<Arc<Run>>>,
    durable_tag: u64,
}

impl Version {
    fn runs(&self) -> impl Iterator<Item = &Arc<Run>> {
        self.l0.iter().chain(self.levels.iter().flatten())
    }

    /// Level `level` (0 for level 0), empty if it does not exist yet.
    fn level(&self, level: usize) -> &[Arc<Run>] {
        if level == 0 {
            &self.l0
        } else {
            self.levels.get(level - 1).map_or(&[], Vec::as_slice)
        }
    }

    /// The same version with other runs.
    fn with_runs(&self, l0: Vec<Arc<Run>>, levels: Vec<Vec<Arc<Run>>>) -> Version {
        Version {
            mem: self.mem.clone(),
            frozen: self.frozen.clone(),
            l0,
            levels,
            durable_tag: self.durable_tag,
        }
    }
}

fn level_bytes(runs: &[Arc<Run>]) -> u64 {
    runs.iter().map(|r| r.size).sum()
}

/// Runs in `runs` (one level, in key order) that may hold keys in
/// `[lo, hi]`.
fn overlapping(runs: &[Arc<Run>], lo: &[u8], hi: &[u8]) -> Vec<Arc<Run>> {
    runs.iter()
        .filter(|r| r.overlaps(lo, hi))
        .cloned()
        .collect()
}

/// The smallest and largest key of `runs` (none empty).
fn key_range(runs: &[Arc<Run>]) -> (Vec<u8>, Vec<u8>) {
    assert!(!runs.is_empty(), "a key range of no runs");
    let lo = runs.iter().map(|r| r.first_key()).min().unwrap_or_default();
    let hi = runs.iter().map(|r| r.last_key()).max().unwrap_or_default();
    (lo.to_vec(), hi.to_vec())
}

/// What compactions in progress hold.
#[derive(Default)]
struct Claims {
    /// Runs they read; only the compaction that claimed a run removes it.
    runs: Vec<u64>,
    /// Each one's id, the level it writes, and the key range it covers.
    /// Two compactions never write overlapping ranges into one level.
    jobs: Vec<(u64, usize, Vec<u8>, Vec<u8>)>,
    next_job: u64,
    /// For each level, the last key compacted out of it, so compactions
    /// take its runs in turn.
    pointers: Vec<Vec<u8>>,
}

pub struct Lsm {
    vfs: Arc<dyn Vfs>,
    prefix: String,
    opts: LsmOptions,
    current: RwLock<Arc<Version>>,
    /// The last committed sequence number.
    seq: AtomicU64,
    /// Serializes writers (one writer at a time), and holds the chunk their
    /// keys and values are copied into (see [`memtable::Chunk`]).
    write: Mutex<memtable::Chunk>,
    /// Chunks for [`Lsm::write_disjoint`], which builds writes outside the
    /// write lock: one per writer building at once, so as many as threads
    /// that write.
    chunks: Mutex<Vec<memtable::Chunk>>,
    /// The memtables that flushes in progress have claimed. Up to
    /// [`MAX_FLUSHES`] run at once, and they install in the order the
    /// memtables were frozen (E-0059).
    flushing: Mutex<Vec<Arc<Memtable>>>,
    /// Signalled whenever a flush ends, whether it installed or not.
    flushed: Condvar,
    /// Replaced versions, kept until no reader holds them, then freed by
    /// background work: otherwise whichever reader or writer dropped the
    /// last reference paid for freeing what only that version held, a
    /// flushed memtable (6 ms in a write, for small values) or removed
    /// runs and blob files, whose last close frees their data (4 ms)
    /// (E-0166). At most [`MAX_RETIRED`]; past that the replacing thread
    /// frees what it can.
    retired: Mutex<Vec<Arc<Version>>>,
    /// Held shared by each compaction and exclusively by `replace_all`,
    /// which must not run alongside any.
    merge: RwLock<()>,
    /// What compactions in progress hold; several may run at once.
    claimed: Mutex<Claims>,
    /// Serializes manifest updates. Holds the next file number.
    manifest: Mutex<ManifestState>,
    cache: Arc<BlockCache>,
    /// Set when a manifest commit failed part way: what is durable may then
    /// differ from what is installed, so nothing more is made durable until
    /// the engine is reopened (which recovers from what is on disk).
    failed: std::sync::atomic::AtomicBool,
    /// The live blob files: those the manifest names, and those being
    /// written.
    blob_files: Mutex<HashMap<u64, BlobFile>>,
    /// The history horizon (R-STOR-4): flushes and compactions keep, of
    /// each key, every version newer than it and the newest at or below
    /// it, so reads are exact at any timestamp from it on. It only grows,
    /// and the manifest records it with the runs it shaped.
    horizon: AtomicU64,
    /// Snapshots that running scans hold (R-CONS-2, E-0152): each
    /// snapshot timestamp, and until when (a timestamp) it is held. The
    /// horizon never passes one that is held.
    pins: Mutex<BTreeMap<u64, u64>>,
    /// The oldest pinned snapshot, and the earliest end of a pin;
    /// `u64::MAX` if none. Read without the lock on every write.
    pin_floor: AtomicU64,
    pin_expiry: AtomicU64,
}

/// Snapshots held at once at most: a pin beyond it is refused, and that
/// scan keeps only the plain history window.
pub const MAX_PINS: usize = 4096;

struct BlobFile {
    file: crate::vfs::VfsFile,
    /// Bytes of values written to it (0 while it is being written).
    total: u64,
    /// Being written, or written but not yet in a manifest: not to be
    /// removed for want of references.
    pending: bool,
}

/// Give `run` the files of the blob files it points into.
fn attach_blobs(run: &mut Run, files: &HashMap<u64, BlobFile>) -> Result<()> {
    for b in &mut run.blobs {
        let f = files.get(&b.num).ok_or_else(|| {
            Error::Corruption(format!(
                "run {:016x} points into blob file {:016x}, which is not live",
                run.num, b.num
            ))
        })?;
        b.file = Some(f.file.clone());
    }
    Ok(())
}

/// Bytes of each blob file that the runs of `v` still point to.
fn blob_live(v: &Version) -> HashMap<u64, u64> {
    let mut live = HashMap::new();
    for r in v.l0.iter().chain(v.levels.iter().flatten()) {
        for b in &r.blobs {
            *live.entry(b.num).or_default() += b.bytes;
        }
    }
    live
}

struct ManifestState {
    next_file: u64,
    /// Number of the live manifest file.
    live: u64,
}

impl Lsm {
    /// Open the engine whose files in `vfs` start with `prefix`, recovering
    /// the state as of the last manifest.
    pub fn open(vfs: Arc<dyn Vfs>, prefix: &str, opts: LsmOptions) -> Result<Lsm> {
        if opts.memtable_bytes == 0 || opts.max_frozen == 0 || opts.size_ratio < 2 {
            return Err(Error::InvalidArgument(format!("bad LSM options {opts:?}")));
        }
        let mut names = vfs.list().map_err(se)?;
        names.sort();
        let mprefix = format!("{prefix}-MANIFEST-");
        let mut manifests: Vec<(u64, String)> = names
            .iter()
            .filter_map(|n| {
                let num = u64::from_str_radix(n.strip_prefix(&mprefix)?, 16).ok()?;
                Some((num, n.clone()))
            })
            .collect();
        manifests.sort();
        // A manifest is synced, and the directory too, before the previous
        // one is removed. So only the newest can be torn by a crash, and
        // then its predecessor still exists (or it is the very first).
        // Anything else that fails its checksum is corruption.
        let mut found = None;
        for (i, (num, name)) in manifests.iter().enumerate().rev() {
            match Manifest::read(&*vfs, name)? {
                Some(m) => {
                    found = Some((*num, m));
                    break;
                }
                None => {
                    let newest = i + 1 == manifests.len();
                    let has_previous = *num == 1 || i > 0 && manifests[i - 1].0 + 1 == *num;
                    if !(newest && has_previous) {
                        return Err(Error::Corruption(format!("{name}: bad checksum")));
                    }
                }
            }
        }
        let (live, m) = found.unwrap_or((0, Manifest::default()));
        let cache = BlockCache::new(opts.cache_bytes);
        let mut blob_files = HashMap::new();
        for (num, total) in &m.blobs {
            let name = blob_name(prefix, *num);
            if names.binary_search(&name).is_err() {
                return Err(Error::Corruption(format!("{name} is missing")));
            }
            let file = vfs.open(&name).map_err(se)?;
            file.advise_random().map_err(se)?;
            blob_files.insert(
                *num,
                BlobFile {
                    file,
                    total: *total,
                    pending: false,
                },
            );
        }
        let mut l0 = Vec::new();
        let mut levels: Vec<Vec<Arc<Run>>> = Vec::new();
        for (i, (num, level)) in m.runs.iter().enumerate() {
            let name = run_name(prefix, *num);
            // Opening would create a missing file, empty.
            if names.binary_search(&name).is_err() {
                return Err(Error::Corruption(format!("{name} is missing")));
            }
            let file = vfs.open(&name).map_err(se)?;
            let mut run = Run::open(file, *num, cache.clone())?;
            run.blobs = m.refs[i]
                .iter()
                .map(|&(b, bytes)| BlobRef {
                    num: b,
                    bytes,
                    file: None,
                })
                .collect();
            attach_blobs(&mut run, &blob_files)?;
            let run = Arc::new(run);
            match *level as usize {
                0 => l0.push(run),
                l => {
                    if levels.len() < l {
                        levels.resize(l, Vec::new());
                    }
                    levels[l - 1].push(run);
                }
            }
        }
        for (i, level) in levels.iter().enumerate() {
            if !level.windows(2).all(|w| w[0].last_key() < w[1].first_key()) {
                return Err(Error::Corruption(format!(
                    "{prefix}: level {} has overlapping runs",
                    i + 1
                )));
            }
        }
        // Remove whatever the live manifest does not name: runs from
        // unfinished flushes or merges, and older manifests.
        let rprefix = format!("{prefix}-");
        for n in &names {
            let Some(rest) = n.strip_prefix(&rprefix) else {
                continue;
            };
            let keep = if let Some(num) = rest.strip_prefix("MANIFEST-") {
                u64::from_str_radix(num, 16).ok() == Some(live) && live > 0
            } else if let Some(num) = rest.strip_suffix(".run") {
                u64::from_str_radix(num, 16).is_ok_and(|x| m.runs.iter().any(|(n, _)| *n == x))
            } else if let Some(num) = rest.strip_suffix(".blob") {
                u64::from_str_radix(num, 16).is_ok_and(|x| blob_files.contains_key(&x))
            } else {
                true
            };
            if !keep {
                vfs.remove(n).map_err(se)?;
            }
        }
        vfs.sync_dir().map_err(se)?;
        let mem = Arc::new(Memtable::sized(opts.memtable_bytes));
        let lsm = Lsm {
            vfs,
            prefix: prefix.to_string(),
            opts,
            current: RwLock::new(Arc::new(Version {
                mem,
                frozen: Vec::new(),
                l0,
                levels,
                durable_tag: m.durable_tag,
            })),
            seq: AtomicU64::new(1),
            write: Mutex::new(memtable::Chunk::default()),
            chunks: Mutex::new(Vec::new()),
            flushing: Mutex::new(Vec::new()),
            flushed: Condvar::new(),
            retired: Mutex::new(Vec::new()),
            merge: RwLock::new(()),
            claimed: Mutex::new(Claims::default()),
            manifest: Mutex::new(ManifestState {
                next_file: m.next_file.max(1),
                live,
            }),
            failed: Default::default(),
            cache,
            blob_files: Mutex::new(blob_files),
            horizon: AtomicU64::new(m.horizon),
            pins: Mutex::new(BTreeMap::new()),
            pin_floor: AtomicU64::new(u64::MAX),
            pin_expiry: AtomicU64::new(u64::MAX),
        };
        if live == 0 {
            // A new engine writes its (empty) manifest at once, so its
            // directory is recognizably in use.
            lsm.commit(|v| v.with_runs(v.l0.clone(), v.levels.clone()))?;
        }
        Ok(lsm)
    }

    // Lock poisoning: a panic while holding any lock here is fatal to the
    // node (assertions stay on in release, R-IMPL-3), so a poisoned lock is
    // never seen by a node that keeps running; `expect` documents that.

    fn version(&self) -> Arc<Version> {
        self.current.read().expect("version lock poisoned").clone()
    }

    fn update(&self, f: impl FnOnce(&Version) -> Version) {
        let old = {
            let mut cur = self.current.write().expect("version lock poisoned");
            let new = Arc::new(f(&cur));
            std::mem::replace(&mut *cur, new)
        };
        let full = {
            let mut r = self.retired.lock().expect("retired lock poisoned");
            r.push(old);
            r.len() > MAX_RETIRED
        };
        if full {
            self.free_retired();
        }
    }

    /// A consistent snapshot of the latest committed state.
    pub fn read(&self) -> ReadView {
        // The version first, then the sequence number: everything the
        // version holds in runs and frozen memtables was committed before.
        let version = self.version();
        let seq = self.seq.load(Ordering::Acquire);
        ReadView {
            version,
            seq,
            ts: u64::MAX,
        }
    }

    /// A consistent snapshot of the state at commit timestamp `ts`: each
    /// key's newest version at or below it. `None` if `ts` is below the
    /// history horizon, whose versions may be gone (R-STOR-4).
    pub fn read_at(&self, ts: u64) -> Option<ReadView> {
        let mut view = self.read();
        // After taking the version: a flush or compaction that used a later
        // horizon raised it before installing its runs.
        if ts < self.horizon.load(Ordering::Acquire) {
            return None;
        }
        view.ts = ts;
        Some(view)
    }

    /// The history horizon: reads are exact at timestamps from it on.
    pub fn horizon(&self) -> u64 {
        self.horizon.load(Ordering::Acquire)
    }

    /// Let flushes and compactions from now on drop versions that a read
    /// at `h` or later does not need. It never moves back.
    pub fn set_horizon(&self, h: u64) {
        self.horizon.fetch_max(h, Ordering::AcqRel);
    }

    /// [`Lsm::set_horizon`], but never past a snapshot pinned beyond
    /// `now`; pins that ended by `now` are dropped first.
    pub fn advance_horizon(&self, h: u64, now: u64) {
        if now >= self.pin_expiry.load(Ordering::Acquire) {
            // Invariant: no code panics while holding this lock.
            let mut pins = self.pins.lock().expect("pins lock poisoned");
            pins.retain(|_, until| *until > now);
            self.refresh_pins(&pins);
        }
        self.set_horizon(h.min(self.pin_floor.load(Ordering::Acquire)));
    }

    /// Hold the history of snapshot `ts` until `until`, or longer if it
    /// is held already. False if it cannot be: too close to the horizon
    /// already, or too many pins. The margin keeps a pin taken while the
    /// horizon moves from being passed before it counts: the horizon moves
    /// with commit timestamps, far less than `margin` in that time.
    pub fn pin(&self, ts: u64, until: u64, margin: u64) -> bool {
        // Invariant: no code panics while holding this lock.
        let mut pins = self.pins.lock().expect("pins lock poisoned");
        // A held snapshot renews: the horizon has stayed at or below it.
        if !pins.contains_key(&ts)
            && (ts < self.horizon().saturating_add(margin) || pins.len() >= MAX_PINS)
        {
            return false;
        }
        let held = pins.entry(ts).or_insert(0);
        *held = (*held).max(until);
        self.refresh_pins(&pins);
        true
    }

    /// How many snapshots are pinned.
    pub fn pins(&self) -> usize {
        // Invariant: no code panics while holding this lock.
        self.pins.lock().expect("pins lock poisoned").len()
    }

    fn refresh_pins(&self, pins: &BTreeMap<u64, u64>) {
        let floor = pins.keys().next().copied().unwrap_or(u64::MAX);
        let expiry = pins.values().min().copied().unwrap_or(u64::MAX);
        self.pin_floor.store(floor, Ordering::Release);
        self.pin_expiry.store(expiry, Ordering::Release);
    }

    /// [`Lsm::write_at`] at timestamp 0, for callers that keep no history
    /// (tests and benchmarks of the engine alone).
    pub fn write<T>(&self, f: impl FnOnce(&mut WriteView) -> Result<T>) -> Result<T> {
        self.write_at(0, f)
    }

    /// Run `f` as one atomic commit at commit timestamp `ts`. If `f`
    /// fails, nothing is written. Writers are serialized: `f` reads a
    /// snapshot no other commit changes until this one is in. A key's
    /// timestamps never go down from one commit to the next.
    pub fn write_at<T>(&self, ts: u64, f: impl FnOnce(&mut WriteView) -> Result<T>) -> Result<T> {
        let mut w = self.write.lock().expect("write lock poisoned");
        let mut view = WriteView {
            base: self.read(),
            writes: BTreeMap::new(),
            chunk: std::mem::take(&mut *w),
            undo: Vec::new(),
            undoing: false,
            reads: None,
            write_ts: None,
            ts_of: BTreeMap::new(),
        };
        let out = f(&mut view);
        // What an aborted write copied stays in the chunk, counted by the
        // next commit.
        *w = std::mem::take(&mut view.chunk);
        let out = out?;
        if !view.writes.is_empty() {
            let seq = self.seq.load(Ordering::Acquire) + 1;
            view.base
                .version
                .mem
                .apply(seq, ts, view.writes, &view.ts_of, &mut w);
            self.seq.store(seq, Ordering::Release);
        }
        Ok(out)
    }

    /// As [`Lsm::write`], but `f` runs outside the write lock, which is
    /// held only to commit what it wrote, so writers on several threads
    /// build their writes at once (R-PERF-4). The caller guarantees that
    /// no two writers in progress read or write the same keys: ranges
    /// sharing the engine own disjoint keys, and each range's writes come
    /// from one thread. Nothing may freeze the memtable while such a
    /// write is in progress (the node freezes with every range locked).
    pub fn write_disjoint<T>(
        &self,
        ts: u64,
        f: impl FnOnce(&mut WriteView) -> Result<T>,
    ) -> Result<T> {
        let chunk = self.chunks.lock().expect("chunk lock poisoned").pop();
        let mut view = WriteView {
            base: self.read(),
            writes: BTreeMap::new(),
            chunk: chunk.unwrap_or_default(),
            undo: Vec::new(),
            undoing: false,
            reads: None,
            write_ts: None,
            ts_of: BTreeMap::new(),
        };
        let out = f(&mut view);
        let WriteView {
            base,
            writes,
            ts_of,
            mut chunk,
            ..
        } = view;
        if out.is_ok() && !writes.is_empty() {
            let _w = self.write.lock().expect("write lock poisoned");
            let mem = self.version().mem.clone();
            // Invariant: no freeze runs while a disjoint write builds (the
            // caller's), so it commits to the memtable it read.
            assert!(
                Arc::ptr_eq(&mem, &base.version.mem),
                "the memtable froze during a disjoint write"
            );
            let seq = self.seq.load(Ordering::Acquire) + 1;
            mem.apply(seq, ts, writes, &ts_of, &mut chunk);
            self.seq.store(seq, Ordering::Release);
        }
        // What an aborted write copied stays in the chunk, counted by the
        // next commit that uses it.
        self.chunks.lock().expect("chunk lock poisoned").push(chunk);
        out
    }

    /// Memory held by the active memtable.
    pub fn active_bytes(&self) -> usize {
        self.version().mem.bytes()
    }

    pub fn memtable_bytes(&self) -> usize {
        self.opts.memtable_bytes
    }

    /// Freeze the active memtable as the state at `tag`, to be flushed by
    /// background work. Call between writes, never during one: `tag` must
    /// describe every write so far.
    pub fn freeze(&self, tag: u64) {
        let _w = self.write.lock().expect("write lock poisoned");
        if self.version().mem.is_empty() {
            return;
        }
        self.update(|v| {
            let mut frozen = vec![(v.mem.clone(), tag)];
            frozen.extend(v.frozen.iter().cloned());
            Version {
                mem: Arc::new(Memtable::sized(self.opts.memtable_bytes)),
                frozen,
                l0: v.l0.clone(),
                levels: v.levels.clone(),
                durable_tag: v.durable_tag,
            }
        });
    }

    /// Runs that merges in progress are rewriting.
    pub fn merging(&self) -> usize {
        self.claimed.lock().expect("claim lock poisoned").runs.len()
    }

    /// Replaced versions not yet freed: a reader still holds them, or
    /// background work has not run since none does.
    pub fn retired(&self) -> usize {
        self.retired.lock().expect("retired lock poisoned").len()
    }

    /// Frozen memtables waiting for a flush.
    pub fn frozen(&self) -> usize {
        self.version().frozen.len()
    }

    /// Backpressure, for the writer to call before a commit: if more than
    /// `max_frozen` memtables wait, flush until they don't. Normally a
    /// no-op: background work keeps up. Only if level 0 reaches `L0_STALL`
    /// runs does the writer compact too (a write stall), so reads stay
    /// bounded.
    pub fn make_room(&self) -> Result<()> {
        let max = self.opts.max_frozen;
        while self.frozen() > max {
            // Wait for the oldest flush in progress, which is the next to
            // install. Only with none in progress, flush one here: starting
            // another would wait behind those anyway.
            let st = self.flushing.lock().expect("flush lock poisoned");
            if st.is_empty() {
                drop(st);
                self.flush_one()?;
            } else if self.frozen() > max {
                drop(self.flushed.wait(st).expect("flush lock poisoned"));
            }
            self.check_failed()?;
        }
        while self.version().l0.len() >= L0_STALL {
            // Nothing to compact means compactions in progress hold the
            // runs; they will bring the count down.
            if !self.compact_one()? {
                break;
            }
        }
        Ok(())
    }

    /// How far behind flushes and compactions are, for write pacing
    /// (R-LAT-4).
    pub fn debt(&self) -> pace::Debt {
        let v = self.version();
        pace::Debt {
            frozen: v.frozen.len(),
            max_frozen: self.opts.max_frozen,
            l0_runs: v.l0.len(),
            ..pace::Debt::default()
        }
    }

    /// The tag of the newest state that survives a crash.
    pub fn durable_tag(&self) -> u64 {
        self.version().durable_tag
    }

    /// Do one unit of background work: flush the oldest frozen memtable not
    /// yet being flushed, or else run the most urgent compaction. Flushes
    /// come first, so writers do not wait for memory while compactions
    /// catch up; `make_room` bounds level 0. Several threads may call this
    /// at once: up to [`MAX_FLUSHES`] flushes run together, compactions on
    /// disjoint runs and key ranges. Returns whether there was anything to
    /// do.
    pub fn background_work(&self) -> Result<bool> {
        self.free_retired();
        if self.flush_one()? {
            return Ok(true);
        }
        let busy = self.claimed.lock().expect("claim lock poisoned").jobs.len();
        if busy >= BACKGROUND_COMPACTIONS {
            return Ok(false);
        }
        self.compact_one()
    }

    /// Free the replaced versions nothing but `retired` holds, outside its
    /// lock.
    fn free_retired(&self) {
        let free: Vec<Arc<Version>> = {
            let mut r = self.retired.lock().expect("retired lock poisoned");
            if r.iter().all(|m| Arc::strong_count(m) > 1) {
                return;
            }
            let (free, keep) = std::mem::take(&mut *r)
                .into_iter()
                .partition(|m| Arc::strong_count(m) == 1);
            *r = keep;
            free
        };
        drop(free);
    }

    fn new_file(&self) -> u64 {
        let mut m = self.manifest.lock().expect("manifest lock poisoned");
        let n = m.next_file;
        m.next_file += 1;
        n
    }

    /// Apply `install` to the version: first write a manifest for the
    /// result and make it durable, then install it. Commits are serialized,
    /// and only they change runs and the durable tag, so the manifest
    /// matches what is installed even if a writer freezes meanwhile.
    fn commit(&self, install: impl Fn(&Version) -> Version) -> Result<()> {
        let mut ms = self.manifest.lock().expect("manifest lock poisoned");
        self.check_failed()?;
        let preview = install(&self.version());
        let ordered: Vec<(&Arc<Run>, u8)> = preview
            .l0
            .iter()
            .map(|r| (r, 0))
            .chain(preview.levels.iter().enumerate().flat_map(|(i, l)| {
                let level = u8::try_from(i + 1).expect("fewer than 256 levels");
                l.iter().map(move |r| (r, level))
            }))
            .collect();
        let live = blob_live(&preview);
        let mut blobs: Vec<(u64, u64)> = {
            let files = self.blob_files.lock().expect("blob files lock poisoned");
            live.keys()
                .map(|n| {
                    // A run is attached to its blob files before it is
                    // installed, and they stay registered while referenced.
                    let f = files.get(n).expect("a referenced blob file is registered");
                    (*n, f.total)
                })
                .collect()
        };
        blobs.sort_unstable();
        let m = Manifest {
            durable_tag: preview.durable_tag,
            next_file: ms.next_file,
            runs: ordered.iter().map(|(r, l)| (r.num, *l)).collect(),
            refs: ordered
                .iter()
                .map(|(r, _)| r.blobs.iter().map(|b| (b.num, b.bytes)).collect())
                .collect(),
            blobs,
            // At least the horizon of every flush and compaction in it.
            horizon: self.horizon.load(Ordering::Acquire),
        };
        let num = ms.live + 1;
        let name = format!("{}-MANIFEST-{num:016x}", self.prefix);
        // The runs' directory entries are durable before the manifest that
        // names them; the new manifest is durable before the old one goes.
        self.vfs.sync_dir().map_err(se)?;
        let durable = || -> Result<()> {
            m.write(&*self.vfs, &name)?;
            self.vfs.sync_dir().map_err(se)?;
            if ms.live > 0 {
                // Durably, so that two manifests exist only after a crash
                // inside a commit: a bad checksum on the newest is then a
                // torn write only if its predecessor is still there.
                let old = format!("{}-MANIFEST-{:016x}", self.prefix, ms.live);
                self.vfs.remove(&old).map_err(se)?;
                self.vfs.sync_dir().map_err(se)?;
            }
            Ok(())
        };
        if let Err(e) = durable() {
            self.failed.store(true, Ordering::Release);
            return Err(e);
        }
        ms.live = num;
        self.update(install);
        // Blob files no run points to any more go, now that the manifest
        // naming them is gone. Readers of older versions hold them open.
        let mut files = self.blob_files.lock().expect("blob files lock poisoned");
        let mut gone = Vec::new();
        for (n, f) in files.iter_mut() {
            if live.contains_key(n) {
                f.pending = false;
            } else if !f.pending {
                gone.push(*n);
            }
        }
        for n in gone {
            files.remove(&n);
            let _ = self.vfs.remove(&blob_name(&self.prefix, n));
        }
        Ok(())
    }

    /// Remove the blob files written for `runs` (still pending: no manifest
    /// names them), whose output was abandoned.
    fn abandon_blobs(&self, runs: &[Arc<Run>]) {
        let mut files = self.blob_files.lock().expect("blob files lock poisoned");
        for b in runs.iter().flat_map(|r| &r.blobs) {
            if files.get(&b.num).is_some_and(|f| f.pending) {
                files.remove(&b.num);
                let _ = self.vfs.remove(&blob_name(&self.prefix, b.num));
            }
        }
    }

    /// Blob files: how many, their bytes, and the bytes still pointed to.
    pub fn blob_stats(&self) -> (usize, u64, u64) {
        let live: u64 = blob_live(&self.version()).values().sum();
        let files = self.blob_files.lock().expect("blob files lock poisoned");
        (files.len(), files.values().map(|f| f.total).sum(), live)
    }

    fn check_failed(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(Error::Storage(
                "an earlier manifest update failed; reopen to recover".into(),
            ));
        }
        Ok(())
    }

    /// Write runs with what `fill` adds through the [`Splitter`], each
    /// synced, cut at about `split` bytes. Empty output writes no run. On
    /// failure, remove what was written.
    fn write_runs(
        &self,
        split: u64,
        blobs: bool,
        relocate: HashSet<u64>,
        fill: impl FnOnce(&mut Splitter<'_>) -> Result<()>,
    ) -> Result<Vec<Arc<Run>>> {
        let mut s = Splitter {
            lsm: self,
            split,
            open: None,
            done: Vec::new(),
            created: Vec::new(),
            blobs,
            blob: None,
            blob_num: None,
            relocate,
            budget: self.file_bytes(),
            buf: Vec::new(),
        };
        let r = fill(&mut s).and_then(|()| s.cut()).and_then(|()| {
            // The values before the runs that point to them.
            match (s.blob.take(), s.blob_num) {
                (Some(b), Some(num)) => {
                    let total = b.finish()?;
                    let mut files = self.blob_files.lock().expect("blob files lock poisoned");
                    files.get_mut(&num).expect("registered when created").total = total;
                    Ok(())
                }
                _ => Ok(()),
            }
        });
        let Splitter {
            done,
            created,
            blob_num,
            ..
        } = s;
        match r {
            Ok(()) => Ok(done),
            Err(e) => {
                // Every file created, finished or not.
                for num in created {
                    let _ = self.vfs.remove(&run_name(&self.prefix, num));
                }
                if let Some(num) = blob_num {
                    self.blob_files
                        .lock()
                        .expect("blob files lock poisoned")
                        .remove(&num);
                    let _ = self.vfs.remove(&blob_name(&self.prefix, num));
                }
                Err(e)
            }
        }
    }

    /// Commit a change that adds `new` runs; if it fails, remove them.
    fn commit_or_remove(
        &self,
        new: &[Arc<Run>],
        install: impl Fn(&Version) -> Version,
    ) -> Result<()> {
        self.commit(install).inspect_err(|_| {
            for r in new {
                let _ = self.vfs.remove(&run_name(&self.prefix, r.num));
            }
            self.abandon_blobs(new);
        })
    }

    /// Bytes at which compaction output is cut into another run: about a
    /// memtable, so a compaction step rewrites a bounded amount.
    fn file_bytes(&self) -> u64 {
        self.opts.memtable_bytes as u64
    }

    /// How much level `level` (1 and below) holds before it is compacted
    /// into the next.
    fn target(&self, level: usize) -> u64 {
        let mut t = (L1_MEMTABLES * self.opts.memtable_bytes) as u64;
        for _ in 1..level {
            t = t.saturating_mul(self.opts.size_ratio);
        }
        t
    }

    /// Flush the oldest frozen memtable that no flush has claimed into
    /// level 0. Returns false if there was none, or [`MAX_FLUSHES`] are in
    /// progress already.
    fn flush_one(&self) -> Result<bool> {
        let (mem, tag) = {
            let mut st = self.flushing.lock().expect("flush lock poisoned");
            self.check_failed()?;
            if st.len() >= MAX_FLUSHES {
                return Ok(false);
            }
            // Frozen memtables are newest first.
            let v = self.version();
            let Some(next) = v
                .frozen
                .iter()
                .rev()
                .find(|(m, _)| !st.iter().any(|c| Arc::ptr_eq(c, m)))
                .cloned()
            else {
                return Ok(false);
            };
            st.push(next.0.clone());
            next
        };
        // Release the claim however this ends, and wake those waiting.
        let _claim = Unclaim {
            lsm: self,
            mem: &mem,
        };
        // A newer run cannot exist below an older one, and nothing older is
        // left in memory: no tombstone can be dropped here. One run, however
        // large: level 0 runs overlap anyway.
        let horizon = self.horizon();
        let new = self.write_runs(u64::MAX, true, HashSet::new(), |s| {
            mem.for_each_retained(horizon, |k, ts, v| s.add(k, ts, v))
        })?;
        // Install in order: once no older memtable is frozen. Reads see
        // frozen memtables before level 0, and the durable tag only grows.
        {
            let mut st = self.flushing.lock().expect("flush lock poisoned");
            loop {
                let v = self.version();
                let older = v
                    .frozen
                    .iter()
                    .skip_while(|(m, _)| !Arc::ptr_eq(m, &mem))
                    .skip(1);
                let mut claimed = true;
                let mut any = false;
                for (m, _) in older {
                    any = true;
                    claimed &= st.iter().any(|c| Arc::ptr_eq(c, m));
                }
                if !any {
                    break;
                }
                if !claimed {
                    // An older flush failed, so this one cannot install
                    // yet; it is retried after that one.
                    drop(st);
                    for r in &new {
                        let _ = self.vfs.remove(&run_name(&self.prefix, r.num));
                    }
                    self.abandon_blobs(&new);
                    return Ok(false);
                }
                st = self.flushed.wait(st).expect("flush lock poisoned");
            }
        }
        self.commit_or_remove(&new, |v| Version {
            mem: v.mem.clone(),
            frozen: v
                .frozen
                .iter()
                .filter(|(m, _)| !Arc::ptr_eq(m, &mem))
                .cloned()
                .collect(),
            l0: new.iter().chain(&v.l0).cloned().collect(),
            levels: v.levels.clone(),
            durable_tag: tag,
        })?;
        Ok(true)
    }

    /// Run the most urgent compaction, if any is due and possible.
    fn compact_one(&self) -> Result<bool> {
        match self.start_compaction()? {
            Some(job) => job.finish().map(|()| true),
            None => Ok(false),
        }
    }

    /// Choose a compaction and claim what it needs, without doing it yet.
    /// Levels are tried by how far they are over their size (level 0 as
    /// [`L0_BATCH`] says), most urgent first. Public so that tests can interleave a
    /// compaction with other work.
    pub fn start_compaction(&self) -> Result<Option<Compaction<'_>>> {
        let shared = self.merge.read().expect("merge lock poisoned");
        self.check_failed()?;
        let mut claims = self.claimed.lock().expect("claim lock poisoned");
        let v = self.version();
        let mut l0score = v.l0.len() as f64 / L0_RUNS as f64;
        if v.l0.len() >= L0_MIN {
            let data: u64 =
                v.l0.iter()
                    .map(|r| r.size + r.blobs.iter().map(|b| b.bytes).sum::<u64>())
                    .sum();
            let below = level_bytes(v.level(1)).max(1) as f64;
            l0score = l0score.max((data as f64 / (L0_BATCH * below)).min(1.0));
        }
        let mut due: Vec<(f64, usize)> = vec![(l0score, 0)];
        for (i, l) in v.levels.iter().enumerate() {
            due.push((level_bytes(l) as f64 / self.target(i + 1) as f64, i + 1));
        }
        due.sort_by(|a, b| b.0.total_cmp(&a.0));
        for (score, level) in due {
            if score < 1.0 {
                break;
            }
            let Some((inputs, out)) = self.plan(&v, &mut claims, level) else {
                continue;
            };
            let (lo, hi) = key_range(&inputs);
            // Tombstones can go only if nothing older for this key range
            // lies below the output level. Compactions in progress cannot
            // change that: one moving data below it for these keys would
            // need runs this one claims.
            let deeper = v
                .levels
                .iter()
                .skip(out)
                .any(|l| l.iter().any(|r| r.overlaps(&lo, &hi)));
            let id = claims.next_job;
            claims.next_job += 1;
            claims.runs.extend(inputs.iter().map(|r| r.num));
            claims.jobs.push((id, out, lo, hi));
            // A run from level 1 or below that overlaps nothing in the next
            // level moves down without being rewritten.
            let trivial = level > 0 && inputs.len() == 1;
            return Ok(Some(Compaction {
                lsm: self,
                id,
                from: level,
                out,
                inputs,
                bottom: !deeper,
                trivial,
                _shared: shared,
            }));
        }
        // Nothing due: rewrite, in its own level, a run that points into a
        // blob file at least half garbage, so that values in runs no
        // compaction reaches are collected too. The rewrite copies them
        // out (within its budget) and the file goes once nothing points
        // to it.
        let live = blob_live(&v);
        let garbage: HashSet<u64> = {
            let files = self.blob_files.lock().expect("blob files lock poisoned");
            files
                .iter()
                .filter(|(n, f)| {
                    !f.pending && f.total > 0 && live.get(*n).copied().unwrap_or(0) * 2 <= f.total
                })
                .map(|(n, _)| *n)
                .collect()
        };
        if garbage.is_empty() {
            return Ok(None);
        }
        for (i, level) in v.levels.iter().enumerate() {
            let out = i + 1;
            for run in level {
                if !run.blobs.iter().any(|b| garbage.contains(&b.num))
                    || claims.runs.contains(&run.num)
                {
                    continue;
                }
                let (lo, hi) = (run.first_key().to_vec(), run.last_key().to_vec());
                if claims.jobs.iter().any(|(_, l, a, b)| {
                    *l == out && a.as_slice() <= hi.as_slice() && lo.as_slice() <= b.as_slice()
                }) {
                    continue;
                }
                let deeper = v
                    .levels
                    .iter()
                    .skip(out)
                    .any(|l| l.iter().any(|r| r.overlaps(&lo, &hi)));
                let id = claims.next_job;
                claims.next_job += 1;
                claims.runs.push(run.num);
                claims.jobs.push((id, out, lo, hi));
                return Ok(Some(Compaction {
                    lsm: self,
                    id,
                    from: out,
                    out,
                    inputs: vec![run.clone()],
                    bottom: !deeper,
                    trivial: false,
                    _shared: shared,
                }));
            }
        }
        Ok(None)
    }

    /// The inputs of a compaction out of `level`, newest first, and the
    /// level it writes; `None` if what it needs is claimed or its output
    /// would overlap another compaction's in the same level.
    fn plan(
        &self,
        v: &Version,
        claims: &mut Claims,
        level: usize,
    ) -> Option<(Vec<Arc<Run>>, usize)> {
        let out = level + 1;
        let free = |c: &Claims, runs: &[Arc<Run>], lo: &[u8], hi: &[u8]| {
            runs.iter().all(|r| !c.runs.contains(&r.num))
                && !c
                    .jobs
                    .iter()
                    .any(|(_, l, a, b)| *l == out && a.as_slice() <= hi && lo <= b.as_slice())
        };
        if level == 0 {
            // All of level 0 at once, one such compaction at a time: its
            // runs overlap, so a newer one cannot go below an older one.
            if v.l0.is_empty() {
                return None;
            }
            let (lo, hi) = key_range(&v.l0);
            let below = overlapping(v.level(1), &lo, &hi);
            let (lo, hi) = key_range(&[v.l0.clone(), below.clone()].concat());
            if !free(claims, &[v.l0.clone(), below.clone()].concat(), &lo, &hi) {
                return None;
            }
            return Some(([v.l0.clone(), below].concat(), out));
        }
        // One run of this level, taken in key order after the last one
        // compacted, with what it overlaps in the next level.
        let runs = v.level(level);
        if claims.pointers.len() <= level {
            claims.pointers.resize(level + 1, Vec::new());
        }
        let start = runs.partition_point(|r| r.first_key() <= claims.pointers[level].as_slice());
        for i in (start..runs.len()).chain(0..start) {
            let run = &runs[i];
            let below = overlapping(v.level(out), run.first_key(), run.last_key());
            let inputs = [vec![run.clone()], below].concat();
            let (lo, hi) = key_range(&inputs);
            if free(claims, &inputs, &lo, &hi) {
                claims.pointers[level] = run.last_key().to_vec();
                return Some((inputs, out));
            }
        }
        None
    }

    /// Replace everything with what `f` writes, durably, as the state at
    /// `tag` (installing a snapshot). The state goes into level 1, cut into
    /// runs like compaction output, at commit timestamp 0: nothing older
    /// is left.
    pub fn replace_all(
        &self,
        tag: u64,
        f: impl FnOnce(&mut WriteView) -> Result<()>,
    ) -> Result<()> {
        let mut view = WriteView {
            base: ReadView {
                version: Arc::new(Version {
                    // Never written: the smallest filter.
                    mem: Arc::new(Memtable::sized(0)),
                    frozen: Vec::new(),
                    l0: Vec::new(),
                    levels: Vec::new(),
                    durable_tag: 0,
                }),
                seq: 0,
                ts: u64::MAX,
            },
            writes: BTreeMap::new(),
            chunk: memtable::Chunk::default(),
            undo: Vec::new(),
            undoing: false,
            reads: None,
            write_ts: None,
            ts_of: BTreeMap::new(),
        };
        f(&mut view)?;
        let mut sink = self.run_sink();
        for (k, v) in &view.writes {
            if let Some(v) = v {
                self.sink_put(&mut sink, k, 0, v)?;
            }
        }
        self.install_sink(tag, sink)
    }

    /// Start writing runs that will replace everything ([`Lsm::install_sink`]):
    /// a whole state arriving in key order, a piece at a time, with memory
    /// bounded however large it is (streamed snapshots).
    pub fn run_sink(&self) -> RunSink {
        RunSink {
            vfs: self.vfs.clone(),
            prefix: self.prefix.clone(),
            open: None,
            done: Vec::new(),
            created: Vec::new(),
            last: None,
            split: true,
        }
    }

    /// Start writing one run that will replace the keys of one span
    /// ([`Lsm::install_range`]). Unlike [`Lsm::run_sink`] it is never cut,
    /// so the span's new state adds one run to level 0.
    pub fn range_sink(&self) -> RunSink {
        let mut sink = self.run_sink();
        sink.split = false;
        sink
    }

    /// Add a live entry to `sink` at commit timestamp `ts`; keys must come
    /// in strictly increasing order. Each key's timestamp must be at least
    /// that of every version of it the sink replaces, and at most that of
    /// every later write of it (E-0125).
    pub fn sink_put(&self, sink: &mut RunSink, key: &[u8], ts: u64, value: &[u8]) -> Result<()> {
        self.sink_add(sink, key, ts, Some(value))
    }

    /// Add a deletion to `sink` at commit timestamp `ts` (for
    /// [`Lsm::install_range`]: a key the span no longer has); keys must
    /// come in strictly increasing order.
    pub fn sink_delete(&self, sink: &mut RunSink, key: &[u8], ts: u64) -> Result<()> {
        self.sink_add(sink, key, ts, None)
    }

    fn sink_add(
        &self,
        sink: &mut RunSink,
        key: &[u8],
        ts: u64,
        value: Option<&[u8]>,
    ) -> Result<()> {
        if sink.last.as_deref().is_some_and(|l| l >= key) {
            return Err(Error::Corruption("entries out of order".into()));
        }
        if sink.open.is_none() {
            let num = self.new_file();
            sink.created.push(num);
            let file = self.vfs.open(&run_name(&self.prefix, num)).map_err(se)?;
            sink.open = Some(RunWriter::new(file, num)?);
        }
        let w = sink.open.as_mut().expect("a run is open");
        w.add(key, ts, value)?;
        if sink.split && w.bytes() >= self.file_bytes() {
            let w = sink.open.take().expect("a run is open");
            sink.done.push(Arc::new(w.finish(self.cache.clone())?));
        }
        match &mut sink.last {
            Some(l) => {
                l.clear();
                l.extend_from_slice(key);
            }
            None => sink.last = Some(key.to_vec()),
        }
        Ok(())
    }

    /// Replace everything with the runs `sink` wrote, durably, as the state
    /// at `tag`. Cheap: the data is written already.
    pub fn install_sink(&self, tag: u64, mut sink: RunSink) -> Result<()> {
        if let Some(w) = sink.open.take() {
            sink.done.push(Arc::new(w.finish(self.cache.clone())?));
        }
        let new = std::mem::take(&mut sink.done);
        // The same lock order as `install_range`: merge, flushing, write.
        let _m = self.merge.write().expect("merge lock poisoned");
        // No flush in progress, and none starts while this holds the lock.
        let mut _f = self.flushing.lock().expect("flush lock poisoned");
        while !_f.is_empty() {
            _f = self.flushed.wait(_f).expect("flush lock poisoned");
        }
        let _w = self.write.lock().expect("write lock poisoned");
        let old: Vec<Arc<Run>> = self.version().runs().cloned().collect();
        // On failure, the sink's drop removes the new runs.
        self.commit(|_| Version {
            mem: Arc::new(Memtable::sized(self.opts.memtable_bytes)),
            frozen: Vec::new(),
            l0: Vec::new(),
            levels: if new.is_empty() {
                Vec::new()
            } else {
                vec![new.clone()]
            },
            durable_tag: tag,
        })?;
        sink.created.clear();
        self.seq.fetch_add(1, Ordering::AcqRel);
        for r in old {
            self.vfs
                .remove(&run_name(&self.prefix, r.num))
                .map_err(se)?;
        }
        Ok(())
    }

    /// Whether a memtable, active or frozen, holds a key (or a deletion)
    /// in `[lo, hi)`, to the end if `hi` is `None`.
    pub fn span_in_memtables(&self, lo: &[u8], hi: Option<&[u8]>) -> bool {
        let v = self.version();
        let hi = hi.map_or(Bound::Unbounded, Bound::Excluded);
        std::iter::once(&v.mem)
            .chain(v.frozen.iter().map(|(m, _)| m))
            .any(|m| {
                !m.chunk(Bound::Included(lo), hi, false, u64::MAX, u64::MAX, 1)
                    .is_empty()
            })
    }

    /// Replace the keys in `[lo, hi)` (to the end if `hi` is `None`) with
    /// what `sink` holds ([`Lsm::range_sink`]), durably and atomically:
    /// puts for the span's new state, and deletes for every key it no
    /// longer has. Keys outside the span are untouched. The new run goes on
    /// top of level 0, so it hides everything older in the span. That is
    /// right only if nothing newer exists: no memtable may hold a key in
    /// the span (freeze and flush first), and the caller writes nothing in
    /// the span until this returns. If a memtable does hold one, this
    /// fails and changes nothing.
    pub fn install_range(&self, lo: &[u8], hi: Option<&[u8]>, mut sink: RunSink) -> Result<()> {
        if let Some(w) = sink.open.take() {
            sink.done.push(Arc::new(w.finish(self.cache.clone())?));
        }
        let new = std::mem::take(&mut sink.done);
        let in_span = |k: &[u8]| k >= lo && hi.is_none_or(|h| k < h);
        if new
            .iter()
            .any(|r| !in_span(r.first_key()) || !in_span(r.last_key()))
        {
            return Err(Error::InvalidArgument("keys outside the span".into()));
        }
        // Wait for merges and flushes in progress before taking the write
        // lock, so writers (other ranges') never wait on them (T-029).
        // Lock order: merge, flushing, write; writers take only the last.
        let _m = self.merge.write().expect("merge lock poisoned");
        // No flush in progress, and none starts while this holds the lock:
        // a flush would put its run above the new one.
        let mut _f = self.flushing.lock().expect("flush lock poisoned");
        while !_f.is_empty() {
            _f = self.flushed.wait(_f).expect("flush lock poisoned");
        }
        // Held only to check the memtables and commit.
        let _w = self.write.lock().expect("write lock poisoned");
        if self.span_in_memtables(lo, hi) {
            return Err(Error::InvalidArgument(
                "a memtable holds keys in the span; flush it first".into(),
            ));
        }
        // On failure, the sink's drop removes the new runs.
        self.commit(|v| {
            let l0 = new.iter().chain(v.l0.iter()).cloned().collect();
            v.with_runs(l0, v.levels.clone())
        })?;
        sink.created.clear();
        Ok(())
    }

    /// Counts for tests and metrics: frozen memtables, runs, and entries
    /// in runs (including overwritten ones not yet merged away).
    pub fn shape(&self) -> (usize, usize, u64) {
        let v = self.version();
        (
            v.frozen.len(),
            v.runs().count(),
            v.runs().map(|r| r.entries).sum(),
        )
    }

    /// Runs and bytes in each level, level 0 first.
    pub fn levels(&self) -> Vec<(usize, u64)> {
        let v = self.version();
        std::iter::once(&v.l0)
            .chain(&v.levels)
            .map(|l| (l.len(), level_bytes(l)))
            .collect()
    }
}

/// Releases a flush's claim on its memtable when the flush ends, and wakes
/// whoever waits for one.
struct Unclaim<'a> {
    lsm: &'a Lsm,
    mem: &'a Arc<Memtable>,
}

impl Drop for Unclaim<'_> {
    fn drop(&mut self) {
        // Invariant: no code panics while holding this lock.
        let mut st = self.lsm.flushing.lock().expect("flush lock poisoned");
        st.retain(|m| !Arc::ptr_eq(m, self.mem));
        self.lsm.flushed.notify_all();
    }
}

/// Writes compaction or flush output as runs of about `split` bytes,
/// creating each file only once it has an entry.
pub struct Splitter<'a> {
    lsm: &'a Lsm,
    split: u64,
    open: Option<RunWriter>,
    done: Vec<Arc<Run>>,
    /// The number of every file created, to remove them all on failure.
    created: Vec<u64>,
    /// Whether large values go to a blob file (flushes), the file being
    /// written, and its number.
    blobs: bool,
    blob: Option<BlobWriter>,
    blob_num: Option<u64>,
    /// Blob files mostly garbage: values pointed into them are copied to
    /// this output's own blob file (compactions).
    relocate: HashSet<u64>,
    /// Bytes of values this output may still relocate: one output file's
    /// worth, which bounds the work of one compaction (R-LAT-3).
    budget: u64,
    buf: Vec<u8>,
}

/// Runs being written to replace the whole state ([`Lsm::run_sink`]).
/// Dropped without being installed, it removes its files; after a crash,
/// opening the engine removes them, as no manifest names them.
pub struct RunSink {
    vfs: Arc<dyn Vfs>,
    prefix: String,
    open: Option<RunWriter>,
    done: Vec<Arc<Run>>,
    created: Vec<u64>,
    last: Option<Vec<u8>>,
    /// Whether to cut runs at the engine's file size.
    split: bool,
}

impl RunSink {
    /// The last key added.
    pub fn last(&self) -> Option<&[u8]> {
        self.last.as_deref()
    }
}

impl Drop for RunSink {
    fn drop(&mut self) {
        self.open = None;
        self.done.clear();
        for num in &self.created {
            let _ = self.vfs.remove(&run_name(&self.prefix, *num));
        }
    }
}

impl Splitter<'_> {
    fn add(&mut self, key: &[u8], ts: u64, value: Option<&[u8]>) -> Result<()> {
        match value {
            Some(v) if self.blobs && v.len() >= MIN_BLOB => {
                let p = self.blob_out(v)?;
                self.add_raw(key, ts, Raw::Blob(&p))
            }
            Some(v) => self.add_raw(key, ts, Raw::Put(v)),
            None => self.add_raw(key, ts, Raw::Delete),
        }
    }

    /// Append `v` to this output's blob file, created on first use.
    fn blob_out(&mut self, v: &[u8]) -> Result<[u8; run::BLOB_POINTER]> {
        if self.blob.is_none() {
            let num = self.lsm.new_file();
            self.blob_num = Some(num);
            let file = self
                .lsm
                .vfs
                .open(&blob_name(&self.lsm.prefix, num))
                .map_err(se)?;
            self.lsm
                .blob_files
                .lock()
                .expect("blob files lock poisoned")
                .insert(
                    num,
                    BlobFile {
                        file: file.clone(),
                        total: 0,
                        pending: true,
                    },
                );
            self.blob = Some(BlobWriter::new(file, num)?);
        }
        self.blob.as_mut().expect("a blob file is open").add(v)
    }

    /// Add an entry as stored, copying a pointed-to value into this
    /// output's blob file if its file is to be collected.
    fn add_moved(&mut self, key: &[u8], ts: u64, raw: Raw<'_>) -> Result<()> {
        if let Raw::Blob(p) = raw
            && self.relocate.contains(&blob_target(p).0)
            && self.budget > 0
        {
            // At least one value per compaction, however small the
            // budget, so that rewrites for garbage always make progress.
            self.budget = self.budget.saturating_sub(blob_target(p).1);
            let file = {
                let files = self
                    .lsm
                    .blob_files
                    .lock()
                    .expect("blob files lock poisoned");
                // The compaction's inputs point into it, and they are still
                // installed, so it is registered.
                files
                    .get(&blob_target(p).0)
                    .expect("an input's blob file is registered")
                    .file
                    .clone()
            };
            let mut v = std::mem::take(&mut self.buf);
            read_blob(&file, p, &mut v)?;
            let np = self.blob_out(&v)?;
            self.buf = v;
            return self.add_raw(key, ts, Raw::Blob(&np));
        }
        self.add_raw(key, ts, raw)
    }

    fn add_raw(&mut self, key: &[u8], ts: u64, raw: Raw<'_>) -> Result<()> {
        // Cut only between keys: a level's runs hold disjoint keys, so all
        // of a key's versions go in one run.
        if self
            .open
            .as_ref()
            .is_some_and(|w| w.bytes() >= self.split && w.last_key() != key)
        {
            self.cut()?;
        }
        if self.open.is_none() {
            let num = self.lsm.new_file();
            self.created.push(num);
            let file = self
                .lsm
                .vfs
                .open(&run_name(&self.lsm.prefix, num))
                .map_err(se)?;
            self.open = Some(RunWriter::new(file, num)?);
        }
        self.open
            .as_mut()
            .expect("a run is open")
            .add_raw(key, ts, raw)
    }

    /// Finish the open run, if any.
    fn cut(&mut self) -> Result<()> {
        if let Some(w) = self.open.take() {
            let mut run = w.finish(self.lsm.cache.clone())?;
            attach_blobs(
                &mut run,
                &self
                    .lsm
                    .blob_files
                    .lock()
                    .expect("blob files lock poisoned"),
            )?;
            self.done.push(Arc::new(run));
        }
        Ok(())
    }
}

/// A compaction whose inputs are claimed: [`Compaction::finish`] writes its
/// output and installs it in their place. Dropping it releases the claims.
pub struct Compaction<'a> {
    lsm: &'a Lsm,
    id: u64,
    /// The level the first input comes from, and the level written.
    from: usize,
    out: usize,
    /// Runs from `from` (newest first), then the runs of `out` they
    /// overlap.
    inputs: Vec<Arc<Run>>,
    /// Whether nothing older for these keys lies below `out`, so
    /// tombstones can go.
    bottom: bool,
    /// One run moving down a level as it is.
    trivial: bool,
    _shared: std::sync::RwLockReadGuard<'a, ()>,
}

impl Compaction<'_> {
    pub fn finish(self) -> Result<()> {
        let lsm = self.lsm;
        let (from, out, bottom) = (self.from, self.out, self.bottom);
        let new = if self.trivial {
            self.inputs.clone()
        } else {
            // Collect blob files at least half garbage: copy the values the
            // inputs still point to into this output's own blob file.
            let relocate: HashSet<u64> = {
                let live = blob_live(&lsm.version());
                let files = lsm.blob_files.lock().expect("blob files lock poisoned");
                self.inputs
                    .iter()
                    .flat_map(|r| r.blobs.iter().map(|b| b.num))
                    .filter(|n| {
                        files.get(n).is_some_and(|f| {
                            !f.pending && live.get(n).copied().unwrap_or(0) * 2 <= f.total
                        })
                    })
                    .collect()
            };
            let cursors: Vec<RunCursor> = self
                .inputs
                .iter()
                .map(|r| RunCursor::new(r, Bound::Unbounded, Bound::Unbounded, false, None))
                .collect();
            let mut merge = Merge::new(cursors, false, true)?;
            let mut keep = Retain::new(lsm.horizon(), bottom);
            lsm.write_runs(lsm.file_bytes(), false, relocate, |s| {
                while let Some(r) = merge.next_raw(|k, ts, v| {
                    if keep.keep(k, ts, v == Raw::Delete) {
                        s.add_moved(k, ts, v)
                    } else {
                        Ok(())
                    }
                })? {
                    r?;
                }
                Ok(())
            })?
        };
        let inputs = &self.inputs;
        let install = |cur: &Version| {
            // Only this compaction removes its inputs: they are all still
            // installed, where they were.
            let gone = |r: &Arc<Run>| inputs.iter().any(|x| Arc::ptr_eq(x, r));
            let present =
                |level: usize, r: &Arc<Run>| cur.level(level).iter().any(|x| Arc::ptr_eq(x, r));
            assert!(
                inputs.iter().all(|r| present(from, r) || present(out, r)),
                "compaction inputs are still installed"
            );
            let l0: Vec<Arc<Run>> = cur.l0.iter().filter(|r| !gone(r)).cloned().collect();
            let mut levels: Vec<Vec<Arc<Run>>> = cur
                .levels
                .iter()
                .map(|l| l.iter().filter(|r| !gone(r)).cloned().collect())
                .collect();
            if levels.len() < out {
                levels.resize(out, Vec::new());
            }
            let level = &mut levels[out - 1];
            level.extend(new.iter().cloned());
            level.sort_by(|a, b| a.first_key().cmp(b.first_key()));
            assert!(
                level.windows(2).all(|w| w[0].last_key() < w[1].first_key()),
                "runs of a level have disjoint key ranges"
            );
            while levels.last().is_some_and(Vec::is_empty) {
                levels.pop();
            }
            cur.with_runs(l0, levels)
        };
        if self.trivial {
            lsm.commit(install)?;
            return Ok(());
        }
        lsm.commit_or_remove(&new, install)?;
        for r in inputs {
            lsm.vfs.remove(&run_name(&lsm.prefix, r.num)).map_err(se)?;
        }
        Ok(())
    }
}

impl Drop for Compaction<'_> {
    fn drop(&mut self) {
        // Invariant: no code panics while holding this lock.
        let mut claims = self.lsm.claimed.lock().expect("claim lock poisoned");
        claims
            .runs
            .retain(|n| !self.inputs.iter().any(|r| r.num == *n));
        claims.jobs.retain(|(id, _, _, _)| *id != self.id);
    }
}

fn run_name(prefix: &str, num: u64) -> String {
    format!("{prefix}-{num:016x}.run")
}

/// A snapshot for reading.
#[derive(Clone)]
pub struct ReadView {
    version: Arc<Version>,
    seq: u64,
    /// The commit timestamp read at (`u64::MAX`: the latest).
    ts: u64,
}

impl ReadView {
    /// The same state, read at commit timestamp `ts` instead. The caller
    /// checks `ts` against the history horizon after taking this view
    /// (see [`Lsm::read_at`]).
    pub fn at(&self, ts: u64) -> ReadView {
        ReadView {
            version: self.version.clone(),
            seq: self.seq,
            ts,
        }
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_with(key, |v| v.map(<[u8]>::to_vec))
    }

    /// `f` of `key`'s value, read in place without copying it (`None` if
    /// there is none).
    pub fn get_with<R>(&self, key: &[u8], mut f: impl FnMut(Option<&[u8]>) -> R) -> Result<R> {
        self.get_ts_with(key, |v| f(v.map(|(_, v)| v)))
    }

    /// `f` of `key`'s value and the commit timestamp of that version, read
    /// in place (`None` if there is none).
    pub fn get_ts_with<R>(
        &self,
        key: &[u8],
        mut g: impl FnMut(Option<(u64, &[u8])>) -> R,
    ) -> Result<R> {
        let mut f = |t: u64, v: Option<&[u8]>| g(v.map(|v| (t, v)));
        let v = &self.version;
        // A key's versions are newer in each source than in the next, so
        // the first source with one at or below `ts` has the newest.
        let h = run::hash(key);
        if let Some(r) = v.mem.get_with(key, h, self.seq, self.ts, &mut f) {
            return Ok(r);
        }
        for (m, _) in &v.frozen {
            if let Some(r) = m.get_with(key, h, self.seq, self.ts, &mut f) {
                return Ok(r);
            }
        }
        for r in &v.l0 {
            if let Some(r) = r.get_with(key, h, self.ts, &mut f)? {
                return Ok(r);
            }
        }
        // At most one run per level can hold the key.
        for level in &v.levels {
            let i = level.partition_point(|r| r.last_key() < key);
            if let Some(r) = level.get(i).filter(|r| r.first_key() <= key)
                && let Some(r) = r.get_with(key, h, self.ts, &mut f)?
            {
                return Ok(r);
            }
        }
        Ok(g(None))
    }

    /// Visit entries within the bounds in order (or reverse order) until
    /// `f` returns `Ok(false)`.
    pub fn scan(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.scan_ts(lo, hi, reverse, |k, _, v| f(k, v))
    }

    /// As [`ReadView::scan`], with each version's commit timestamp.
    pub fn scan_ts(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        mut f: impl FnMut(&[u8], u64, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let owned = |b: Bound<&[u8]>| b.map(|x| x.to_vec());
        let (lo, hi) = (owned(lo), owned(hi));
        let v = &self.version;
        let mut sources: Vec<Source> = Vec::new();
        sources.push(Source::Mem(MemCursor::new(
            &v.mem,
            (self.seq, self.ts),
            lo.clone(),
            hi.clone(),
            reverse,
        )));
        for (m, _) in &v.frozen {
            sources.push(Source::Mem(MemCursor::new(
                m,
                (self.seq, self.ts),
                lo.clone(),
                hi.clone(),
                reverse,
            )));
        }
        for r in &v.l0 {
            sources.push(Source::Run(RunCursor::new(
                r,
                lo.clone(),
                hi.clone(),
                reverse,
                Some(self.ts),
            )));
        }
        for level in &v.levels {
            sources.push(Source::Level(LevelCursor::new(
                level,
                lo.clone(),
                hi.clone(),
                reverse,
                self.ts,
            )));
        }
        let mut merge = Merge::new(sources, reverse, false)?;
        while let Some(go) = merge.next_with(|k, ts, v| match v {
            Some(v) => f(k, ts, v),
            None => Ok(true),
        })? {
            if !go? {
                break;
            }
        }
        Ok(())
    }
}

/// A write in progress: reads see its own writes.
pub struct WriteView {
    base: ReadView,
    writes: BTreeMap<Bytes, Option<Bytes>>,
    /// Where keys and values are copied; the memtable keeps them there.
    chunk: memtable::Chunk,
    /// While a savepoint is open (`undoing`): each write's key with what
    /// `writes` held for it before (`None`: nothing), newest last. Kept
    /// between savepoints, so a batch of transactions allocates it once.
    /// The third field is the timestamp `ts_of` held for the key before.
    undo: Vec<(Bytes, Option<Option<Bytes>>, Option<u64>)>,
    undoing: bool,
    /// While on: every key read, for the locks of a cross-range
    /// transaction (R-TXN-6). Off on the common path.
    reads: Option<std::cell::RefCell<Vec<Vec<u8>>>>,
    /// While set ([`WriteView::write_ts`]), the commit timestamp of the
    /// writes made, kept in `ts_of` for each key whose last write it is.
    write_ts: Option<u64>,
    ts_of: BTreeMap<Bytes, u64>,
}

/// A point in a [`WriteView`] that later writes can be rolled back to.
#[must_use]
pub struct Savepoint(());

impl WriteView {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_with(key, |v| v.map(<[u8]>::to_vec))
    }

    /// `f` of `key`'s value, this write's own included, read in place.
    pub fn get_with<R>(&self, key: &[u8], mut f: impl FnMut(Option<&[u8]>) -> R) -> Result<R> {
        self.get_ts_with(key, |v| f(v.map(|(_, v)| v)))
    }

    /// `f` of `key`'s value and the commit timestamp of that version, this
    /// write's own included: for a value this write wrote, the timestamp
    /// [`WriteView::write_ts`] gave it, or `None` for the commit's own.
    pub fn get_ts_with<R>(
        &self,
        key: &[u8],
        mut f: impl FnMut(Option<(Option<u64>, &[u8])>) -> R,
    ) -> Result<R> {
        if let Some(reads) = &self.reads {
            reads.borrow_mut().push(key.to_vec());
        }
        match self.writes.get(key) {
            Some(s) => Ok(f(s.as_deref().map(|v| (self.ts_of.get(key).copied(), v)))),
            None => self
                .base
                .get_ts_with(key, |v| f(v.map(|(t, v)| (Some(t), v)))),
        }
    }

    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let k = self.chunk.copy(key);
        let v = self.chunk.copy(value);
        self.put(k, Some(v));
        Ok(())
    }

    fn put(&mut self, k: Bytes, v: Option<Bytes>) {
        let ts_before = match self.write_ts {
            Some(t) => self.ts_of.insert(k.clone(), t),
            None if !self.ts_of.is_empty() => self.ts_of.remove(&k),
            None => None,
        };
        if self.undoing {
            // A rollback restores the key's timestamp too: a part written
            // at its transaction's timestamp stays there (R-TXN-10).
            let before = self.writes.insert(k.clone(), v);
            self.undo.push((k, before, ts_before));
        } else {
            self.writes.insert(k, v);
        }
    }

    /// Give the writes from here on commit timestamp `ts` instead of the
    /// commit's, until set back to `None`: a cross-range transaction's
    /// part, written at the transaction's timestamp (R-TXN-10). No
    /// higher than the commit's, nor below a version a key already has.
    /// Not inside a savepoint, which does not undo it.
    pub fn write_ts(&mut self, ts: Option<u64>) {
        assert!(!self.undoing, "no write timestamp inside a savepoint");
        self.write_ts = ts;
    }

    /// Open a savepoint: writes from here on can be undone with
    /// [`WriteView::rollback`], or kept with [`WriteView::release`]. One
    /// savepoint is open at a time.
    pub fn savepoint(&mut self) -> Savepoint {
        assert!(!self.undoing, "one savepoint at a time");
        self.undoing = true;
        self.undo.clear();
        Savepoint(())
    }

    /// Undo every write made since the savepoint, and close it.
    pub fn rollback(&mut self, _: Savepoint) {
        assert!(self.undoing, "a savepoint is open");
        self.undoing = false;
        while let Some((k, before, ts_before)) = self.undo.pop() {
            match ts_before {
                Some(t) => {
                    self.ts_of.insert(k.clone(), t);
                }
                None => {
                    self.ts_of.remove(&k);
                }
            }
            match before {
                Some(v) => {
                    self.writes.insert(k, v);
                }
                None => {
                    self.writes.remove(&k);
                }
            }
        }
    }

    /// Keep the writes made since the savepoint, and close it.
    pub fn release(&mut self, _: Savepoint) {
        self.undoing = false;
        self.undo.clear();
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        let k = self.chunk.copy(key);
        self.put(k, None);
        Ok(())
    }

    /// Forget this commit's write of `key`, if any, so the state the
    /// commit started from shows through again. A rollback undoes it like
    /// a write.
    pub fn revert(&mut self, key: &[u8]) {
        let ts_before = self.ts_of.remove(key);
        let entry = self.writes.remove_entry(key);
        if self.undoing && (entry.is_some() || ts_before.is_some()) {
            let (k, before) = match entry {
                Some((k, v)) => (k, Some(v)),
                None => (self.chunk.copy(key), None),
            };
            self.undo.push((k, before, ts_before));
        }
    }

    /// Start recording the keys read, until [`WriteView::take_reads`].
    pub fn track_reads(&mut self) {
        self.reads = Some(Default::default());
    }

    /// The keys read since [`WriteView::track_reads`], and stop recording.
    pub fn take_reads(&mut self) -> Vec<Vec<u8>> {
        self.reads
            .take()
            .map(|r| r.into_inner())
            .unwrap_or_default()
    }

    /// Read `key` without recording it (a lock table lookup).
    pub fn get_untracked(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.writes.get(key) {
            Some(s) => Ok(s.as_deref().map(<[u8]>::to_vec)),
            None => self.base.get(key),
        }
    }

    /// Each key written since the open savepoint, once, with its value now
    /// (`None`: removed), in key order.
    pub fn written(&self) -> Vec<(Bytes, Option<Bytes>)> {
        assert!(self.undoing, "a savepoint is open");
        let keys: std::collections::BTreeSet<&Bytes> = self.undo.iter().map(|(k, ..)| k).collect();
        keys.into_iter()
            .map(|k| (k.clone(), self.writes.get(k).cloned().flatten()))
            .collect()
    }

    /// The state this write started from, without its own writes.
    pub fn base(&self) -> &ReadView {
        &self.base
    }

    /// Forget every write made so far in this view. What they copied stays
    /// in the chunk, counted by the next commit, as for an aborted write.
    pub fn discard(&mut self) {
        self.writes.clear();
    }
}

/// Reads a memtable a chunk at a time, so no lock is held between chunks.
struct MemCursor<'a> {
    mem: &'a Memtable,
    /// The sequence number and the commit timestamp read at.
    at: (u64, u64),
    lo: Bound<Vec<u8>>,
    hi: Bound<Vec<u8>>,
    reverse: bool,
    buf: std::collections::VecDeque<Entry>,
    done: bool,
    cur: Option<Entry>,
}

const MEM_CHUNK: usize = 64;

impl<'a> MemCursor<'a> {
    fn new(
        mem: &'a Memtable,
        at: (u64, u64),
        lo: Bound<Vec<u8>>,
        hi: Bound<Vec<u8>>,
        reverse: bool,
    ) -> Self {
        MemCursor {
            mem,
            at,
            lo,
            hi,
            reverse,
            buf: Default::default(),
            done: false,
            cur: None,
        }
    }

    fn advance(&mut self) {
        if self.buf.is_empty() && !self.done {
            let chunk = self.mem.chunk(
                self.lo.as_ref().map(|x| x.as_slice()),
                self.hi.as_ref().map(|x| x.as_slice()),
                self.reverse,
                self.at.0,
                self.at.1,
                MEM_CHUNK,
            );
            if chunk.len() < MEM_CHUNK {
                self.done = true;
            }
            if let Some((k, _, _)) = chunk.last() {
                if self.reverse {
                    self.hi = Bound::Excluded(k.clone());
                } else {
                    self.lo = Bound::Excluded(k.clone());
                }
            }
            self.buf.extend(chunk);
        }
        self.cur = self.buf.pop_front();
    }
}

/// A positioned cursor: `key` is `None` once it is past the end; `value`
/// is `None` for a tombstone.
trait Cursor {
    fn key(&self) -> Option<&[u8]>;
    fn value(&self) -> Option<&[u8]>;
    /// Prepare `value` for the current entry (read a blob value).
    fn resolve(&mut self) -> Result<()> {
        Ok(())
    }
    /// The entry as stored; only runs hold blob pointers.
    fn raw(&self) -> Option<Raw<'_>> {
        self.key()?;
        Some(self.value().map_or(Raw::Delete, Raw::Put))
    }
    /// The entry's commit timestamp, where a merge orders versions by it.
    fn ts(&self) -> u64 {
        0
    }
    fn advance(&mut self) -> Result<()>;
}

impl Cursor for RunCursor<'_> {
    fn key(&self) -> Option<&[u8]> {
        RunCursor::key(self)
    }
    fn value(&self) -> Option<&[u8]> {
        RunCursor::value(self)
    }
    fn raw(&self) -> Option<Raw<'_>> {
        RunCursor::raw(self)
    }
    fn ts(&self) -> u64 {
        RunCursor::ts(self).unwrap_or(0)
    }
    fn resolve(&mut self) -> Result<()> {
        RunCursor::resolve(self)
    }
    fn advance(&mut self) -> Result<()> {
        RunCursor::advance(self)
    }
}

/// Walks one level's runs in key order (or reverse), one run at a time:
/// their key ranges are disjoint, so this is a sorted source.
struct LevelCursor<'a> {
    runs: &'a [Arc<Run>],
    /// The commit timestamp read at.
    at: u64,
    lo: Bound<Vec<u8>>,
    hi: Bound<Vec<u8>>,
    reverse: bool,
    /// The next run to open, if any, and the cursor on the current one.
    next: Option<usize>,
    cur: Option<RunCursor<'a>>,
}

impl<'a> LevelCursor<'a> {
    fn new(
        runs: &'a [Arc<Run>],
        lo: Bound<Vec<u8>>,
        hi: Bound<Vec<u8>>,
        reverse: bool,
        at: u64,
    ) -> Self {
        let next = if reverse {
            // The last run that starts at or below `hi`.
            runs.partition_point(|r| match &hi {
                Bound::Included(h) => r.first_key() <= h.as_slice(),
                Bound::Excluded(h) => r.first_key() < h.as_slice(),
                Bound::Unbounded => true,
            })
            .checked_sub(1)
        } else {
            // The first run that ends at or above `lo`.
            Some(runs.partition_point(|r| match &lo {
                Bound::Included(l) => r.last_key() < l.as_slice(),
                Bound::Excluded(l) => r.last_key() <= l.as_slice(),
                Bound::Unbounded => false,
            }))
            .filter(|i| *i < runs.len())
        };
        LevelCursor {
            runs,
            at,
            lo,
            hi,
            reverse,
            next,
            cur: None,
        }
    }

    fn advance(&mut self) -> Result<()> {
        if let Some(c) = &mut self.cur {
            c.advance()?;
            if c.key().is_some() {
                return Ok(());
            }
        }
        self.cur = None;
        while let Some(i) = self.next {
            let run = &self.runs[i];
            // Runs past the bounds hold nothing within them.
            let within = if self.reverse {
                run::after_lo(run.last_key(), &self.lo)
            } else {
                run::before_hi(run.first_key(), &self.hi)
            };
            if !within {
                self.next = None;
                break;
            }
            self.next = if self.reverse {
                i.checked_sub(1)
            } else {
                Some(i + 1).filter(|n| *n < self.runs.len())
            };
            let mut c = RunCursor::new(
                run,
                self.lo.clone(),
                self.hi.clone(),
                self.reverse,
                Some(self.at),
            );
            c.advance()?;
            if c.key().is_some() {
                self.cur = Some(c);
                break;
            }
        }
        Ok(())
    }
}

enum Source<'a> {
    Mem(MemCursor<'a>),
    Run(RunCursor<'a>),
    Level(LevelCursor<'a>),
}

impl Cursor for Source<'_> {
    fn key(&self) -> Option<&[u8]> {
        match self {
            Source::Mem(m) => m.cur.as_ref().map(|(k, _, _)| k.as_slice()),
            Source::Run(r) => r.key(),
            Source::Level(l) => l.cur.as_ref()?.key(),
        }
    }
    fn value(&self) -> Option<&[u8]> {
        match self {
            Source::Mem(m) => m.cur.as_ref().and_then(|(_, _, v)| v.as_deref()),
            Source::Run(r) => r.value(),
            Source::Level(l) => l.cur.as_ref()?.value(),
        }
    }
    fn ts(&self) -> u64 {
        match self {
            Source::Mem(m) => m.cur.as_ref().map_or(0, |(_, t, _)| *t),
            Source::Run(r) => r.ts().unwrap_or(0),
            Source::Level(l) => l.cur.as_ref().and_then(RunCursor::ts).unwrap_or(0),
        }
    }
    fn resolve(&mut self) -> Result<()> {
        match self {
            Source::Mem(_) => Ok(()),
            Source::Run(r) => r.resolve(),
            Source::Level(l) => l.cur.as_mut().map_or(Ok(()), RunCursor::resolve),
        }
    }
    fn advance(&mut self) -> Result<()> {
        match self {
            Source::Mem(m) => {
                m.advance();
                Ok(())
            }
            Source::Run(r) => r.advance(),
            Source::Level(l) => l.advance(),
        }
    }
}

/// Which versions a compaction keeps (R-STOR-4): of each key, every version
/// newer than the horizon, and the newest at or below it, unless that is a
/// tombstone with nothing older below the output.
struct Retain {
    horizon: u64,
    bottom: bool,
    key: Vec<u8>,
    started: bool,
    /// Whether this key's newest version at or below the horizon passed.
    floor_seen: bool,
}

impl Retain {
    fn new(horizon: u64, bottom: bool) -> Retain {
        Retain {
            horizon,
            bottom,
            key: Vec::new(),
            started: false,
            floor_seen: false,
        }
    }

    /// Whether to keep this version; versions come by key, newest first.
    fn keep(&mut self, key: &[u8], ts: u64, tombstone: bool) -> bool {
        if !self.started || key != self.key.as_slice() {
            self.key.clear();
            self.key.extend_from_slice(key);
            self.started = true;
            self.floor_seen = false;
        }
        if ts > self.horizon {
            return true;
        }
        if self.floor_seen {
            return false;
        }
        self.floor_seen = true;
        !(self.bottom && tombstone)
    }
}

/// Merges sorted sources; on equal keys the earliest source (the newest
/// data) wins. Visits tombstones too. A merge of `versions` (forward only)
/// visits every version, by key and then newest first; on equal keys and
/// timestamps the earliest source wins.
struct Merge<C: Cursor> {
    sources: Vec<C>,
    reverse: bool,
    versions: bool,
    /// The last key visited, reused to avoid an allocation per entry.
    last: Vec<u8>,
}

impl<C: Cursor> Merge<C> {
    fn new(mut sources: Vec<C>, reverse: bool, versions: bool) -> Result<Self> {
        assert!(!(reverse && versions), "versions merge forward");
        for s in &mut sources {
            s.advance()?;
        }
        Ok(Merge {
            sources,
            reverse,
            versions,
            last: Vec::new(),
        })
    }

    /// Visit the next entry with `f(key, value or None for a tombstone)`.
    /// Returns `None` once all sources are exhausted.
    fn next_with<R>(
        &mut self,
        f: impl FnOnce(&[u8], u64, Option<&[u8]>) -> R,
    ) -> Result<Option<R>> {
        self.next_entry(true, |c| f(c.key().expect("positioned"), c.ts(), c.value()))
    }

    /// As `next_with`, with the entry's timestamp and the entry as
    /// stored: blob pointers unread.
    fn next_raw<R>(&mut self, f: impl FnOnce(&[u8], u64, Raw<'_>) -> R) -> Result<Option<R>> {
        self.next_entry(false, |c| {
            f(
                c.key().expect("positioned"),
                c.ts(),
                c.raw().expect("positioned"),
            )
        })
    }

    fn next_entry<R>(&mut self, resolve: bool, f: impl FnOnce(&C) -> R) -> Result<Option<R>> {
        let mut best: Option<usize> = None;
        for i in 0..self.sources.len() {
            let Some(k) = self.sources[i].key() else {
                continue;
            };
            let better = match best {
                None => true,
                Some(b) => {
                    let bk = self.sources[b].key().expect("best is positioned");
                    if self.reverse {
                        k > bk
                    } else {
                        k < bk
                            || (self.versions
                                && k == bk
                                && self.sources[i].ts() > self.sources[b].ts())
                    }
                }
            };
            if better {
                best = Some(i);
            }
        }
        let Some(b) = best else {
            return Ok(None);
        };
        if resolve {
            self.sources[b].resolve()?;
        }
        let winner = &self.sources[b];
        let key = winner.key().expect("best is positioned");
        let ts = winner.ts();
        let out = f(winner);
        self.last.clear();
        self.last.extend_from_slice(key);
        // Advance every source positioned at the same key (and, merging
        // versions, the same timestamp).
        for s in &mut self.sources {
            if s.key() == Some(self.last.as_slice()) && (!self.versions || s.ts() == ts) {
                s.advance()?;
            }
        }
        Ok(Some(out))
    }
}

/// The list of live runs and the durable tag.
#[derive(Default)]
struct Manifest {
    durable_tag: u64,
    next_file: u64,
    /// Each run with its level: level 0 newest first, then each level in
    /// key order.
    runs: Vec<(u64, u8)>,
    /// For each run, the blob files it points into, with their bytes.
    refs: Vec<Vec<(u64, u64)>>,
    /// The live blob files, with the bytes written to each.
    blobs: Vec<(u64, u64)>,
    /// The history horizon when written: none of the runs dropped a
    /// version that a read at it or later needs.
    horizon: u64,
}

const MANIFEST_MAGIC: u64 = 0x7a65_7461_4d41_4e31; // "zetaMAN1"
/// Format 2 records each run's level (E-0057). Format 1, from before
/// levels, listed runs newest first; they read as level 0. Format 3 adds
/// each run's blob references and the list of blob files. Format 4 adds
/// the history horizon (R-STOR-4).
const MANIFEST_FORMAT: u32 = 4;

impl Manifest {
    fn write(&self, vfs: &dyn Vfs, name: &str) -> Result<()> {
        let mut b = Vec::new();
        b.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        b.extend_from_slice(&MANIFEST_FORMAT.to_le_bytes());
        b.extend_from_slice(&self.durable_tag.to_le_bytes());
        b.extend_from_slice(&self.next_file.to_le_bytes());
        b.extend_from_slice(&(self.runs.len() as u32).to_le_bytes());
        for (i, (r, level)) in self.runs.iter().enumerate() {
            b.extend_from_slice(&r.to_le_bytes());
            b.push(*level);
            let refs = &self.refs[i];
            b.extend_from_slice(&(refs.len() as u32).to_le_bytes());
            for (n, bytes) in refs {
                b.extend_from_slice(&n.to_le_bytes());
                b.extend_from_slice(&bytes.to_le_bytes());
            }
        }
        b.extend_from_slice(&(self.blobs.len() as u32).to_le_bytes());
        for (n, total) in &self.blobs {
            b.extend_from_slice(&n.to_le_bytes());
            b.extend_from_slice(&total.to_le_bytes());
        }
        b.extend_from_slice(&self.horizon.to_le_bytes());
        let crc = crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        let f = vfs.open(name).map_err(se)?;
        f.set_len(0).map_err(se)?;
        f.write(0, &b).map_err(se)?;
        f.sync_data().map_err(se)?;
        Ok(())
    }

    /// `None` if the file is torn or not a manifest.
    fn read(vfs: &dyn Vfs, name: &str) -> Result<Option<Manifest>> {
        let f = vfs.open(name).map_err(se)?;
        let len = f.len().map_err(se)? as usize;
        if len < 36 {
            return Ok(None);
        }
        let mut b = vec![0u8; len];
        f.read(0, &mut b).map_err(se)?;
        let (body, crc) = b.split_at(len - 4);
        if crc32c(body) != u32::from_le_bytes(crc.try_into().expect("4 bytes")) {
            return Ok(None);
        }
        let u64_at = |i: usize| u64::from_le_bytes(body[i..i + 8].try_into().expect("8 bytes"));
        let u32_at = |i: usize| u32::from_le_bytes(body[i..i + 4].try_into().expect("4 bytes"));
        let format = u32_at(8);
        if u64_at(0) != MANIFEST_MAGIC || !(1..=MANIFEST_FORMAT).contains(&format) {
            return Err(Error::Corruption(format!("{name}: not a manifest")));
        }
        let n = u32_at(28) as usize;
        let bad = || Error::Corruption(format!("{name}: bad length"));
        if format < 3 {
            let each = if format == 1 { 8 } else { 9 };
            if body.len() != 32 + each * n {
                return Err(bad());
            }
            return Ok(Some(Manifest {
                durable_tag: u64_at(12),
                next_file: u64_at(20),
                runs: (0..n)
                    .map(|i| {
                        let at = 32 + each * i;
                        (u64_at(at), if format == 1 { 0 } else { body[at + 8] })
                    })
                    .collect(),
                refs: vec![Vec::new(); n],
                blobs: Vec::new(),
                horizon: 0,
            }));
        }
        let mut at: usize = 32;
        let mut take = |len: usize| -> Result<usize> {
            let start = at;
            at = at
                .checked_add(len)
                .filter(|e| *e <= body.len())
                .ok_or_else(bad)?;
            Ok(start)
        };
        let mut runs = Vec::with_capacity(n.min(1 << 16));
        let mut refs = Vec::with_capacity(n.min(1 << 16));
        for _ in 0..n {
            let p = take(13)?;
            runs.push((u64_at(p), body[p + 8]));
            let k = u32_at(p + 9) as usize;
            let mut r = Vec::with_capacity(k.min(1 << 16));
            for _ in 0..k {
                let q = take(16)?;
                r.push((u64_at(q), u64_at(q + 8)));
            }
            refs.push(r);
        }
        let p = take(4)?;
        let k = u32_at(p) as usize;
        let mut blobs = Vec::with_capacity(k.min(1 << 16));
        for _ in 0..k {
            let q = take(16)?;
            blobs.push((u64_at(q), u64_at(q + 8)));
        }
        let horizon = if format >= 4 {
            let p = take(8)?;
            u64_at(p)
        } else {
            0
        };
        if at != body.len() {
            return Err(bad());
        }
        Ok(Some(Manifest {
            durable_tag: u64_at(12),
            next_file: u64_at(20),
            runs,
            refs,
            blobs,
            horizon,
        }))
    }
}
