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

mod compaction;
mod manifest;
mod memtable;
mod merge;
pub mod pace;
mod run;
mod stats;
mod view;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};

use crate::error::{Error, Result};
use crate::map::{Map, Set};
use crate::vfs::Vfs;
use crate::workers::{Caller, Workers, each};
use compaction::Unclaim;
pub use compaction::{Compaction, RunSink, Splitter};
use manifest::Manifest;
use memtable::{Memtable, Sorted};
pub use run::{BLOB_POINTER, Parts, whole};
use run::{BlobRef, BlockCache, OpenFile, Run, RunWriter, blob_name};
pub(crate) use run::{Found, Kept, load};
pub use stats::{CacheStats, EngineStats, Work};
pub use view::{ReadView, Savepoint, WriteView, Writes};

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
    /// Values at least this long, not counting what stays in the run, are written
    /// to a blob file at flush, and compaction moves only their pointers
    /// (E-0102). Those stored before a change stay where they are.
    pub min_blob_bytes: usize,
    /// How long versions are kept for reads at a timestamp that nothing
    /// pins (R-STOR-4): one-off reads at a timestamp, and the first pages
    /// of scans.
    pub history_ms: u64,
    /// How long a scan's snapshot stays pinned after its last page, and at
    /// most in all (R-CONS-2, E-0152).
    pub scan_idle_ms: u64,
    pub scan_max_ms: u64,
}

impl Default for LsmOptions {
    fn default() -> Self {
        LsmOptions {
            memtable_bytes: 64 << 20,
            max_frozen: 4,
            size_ratio: 10,
            cache_bytes: 256 << 20,
            min_blob_bytes: 512,
            history_ms: 30_000,
            scan_idle_ms: 60_000,
            scan_max_ms: 3_600_000,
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
pub const L0_STALL: usize = 36;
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

/// Returns once what a frozen memtable holds may become durable
/// ([`Lsm::freeze_until`]).
pub type Hold = Arc<dyn Fn() -> Result<()> + Send + Sync>;

/// Entries that belong to a frozen memtable and are added to it only by its
/// flush, so that no writer waits for that. Whoever has them finds them there
/// until then.
pub trait Late: Send + Sync {
    /// Their commit timestamp: that of no entry of theirs in the memtable is
    /// higher.
    fn ts(&self) -> u64;
    /// Pass each to `add`, as key and value.
    fn each(&self, add: &mut dyn FnMut(&[u8], &[u8]));
    /// Whoever reads the engine from now on finds them.
    fn done(&self);
}

/// Most late entries added under one hold of the memtable's locks.
const LATE_AT_ONCE: usize = 64;

/// A frozen memtable, the state at `tag`.
#[derive(Clone)]
struct Frozen {
    mem: Arc<Memtable>,
    tag: u64,
    /// What its flush waits for before it installs, if anything.
    hold: Option<Hold>,
    /// What it still lacks.
    late: Arc<Mutex<Vec<Arc<dyn Late>>>>,
}

impl Frozen {
    /// Add what the memtable still lacks, once: others wait until it is there.
    fn add_late(&self, seq: &AtomicU64) {
        let mut all = self.late.lock().expect("late lock poisoned");
        for late in all.drain(..) {
            let (mut chunk, mut some) = (memtable::Chunk::default(), memtable::Pending::new());
            late.each(&mut |k, v| {
                let w = view::Written {
                    value: Some(chunk.copy(v)),
                    ts: None,
                };
                some.insert(memtable::Key::new(chunk.copy(k)), w);
                if some.len() == LATE_AT_ONCE {
                    let some = std::mem::take(&mut some);
                    self.mem.apply(seq, late.ts(), some, &mut chunk);
                }
            });
            if !some.is_empty() {
                self.mem.apply(seq, late.ts(), some, &mut chunk);
            }
            late.done();
        }
    }
}

/// Everything a reader needs, as of one moment.
struct Version {
    mem: Arc<Memtable>,
    /// Frozen memtables, newest first.
    frozen: Vec<Frozen>,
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

/// What writing `new` out of `inputs` wrote: the runs, and the blob files
/// made for them, not those the inputs pointed into already.
fn new_bytes(new: &[Arc<Run>], inputs: &[Arc<Run>]) -> u64 {
    let old = |num| inputs.iter().any(|r| r.blobs.iter().any(|b| b.num == num));
    let blobs = new.iter().flat_map(|r| &r.blobs).filter(|b| !old(b.num));
    level_bytes(new) + blobs.map(|b| b.bytes).sum::<u64>()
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

/// What a lane wrote ([`Lsm::end_lane`]).
pub(crate) struct Lane {
    /// The memtable it read.
    mem: Arc<Memtable>,
    writes: Sorted,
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
    /// Which group has which shard ([`crate::db::shard`]).
    pub(crate) owners: crate::db::shard::Owners,
    vfs: Arc<dyn Vfs>,
    prefix: String,
    opts: LsmOptions,
    current: RwLock<Arc<Version>>,
    /// The last committed sequence number.
    seq: AtomicU64,
    /// Serializes the writers of [`Lsm::write_at`], and holds the chunk their
    /// keys and values are copied into (see [`memtable::Chunk`]).
    write: Mutex<memtable::Chunk>,
    /// Held shared while a [`Lsm::write_disjoint`] commits, and exclusively
    /// by whoever replaces the memtable it commits to, or installs runs that
    /// no memtable may shadow. Taken after `write`.
    swap: RwLock<()>,
    /// Chunks for [`Lsm::write_disjoint`], which builds writes outside the
    /// write lock: one per writer building at once, so as many as threads
    /// that write.
    chunks: Mutex<Vec<memtable::Chunk>>,
    /// See [`Lsm::set_workers`].
    workers: OnceLock<Arc<dyn Workers>>,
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
    blob_files: Mutex<Map<u64, BlobFile>>,
    /// The history horizon (R-STOR-4): flushes and compactions keep, of
    /// each key, every version newer than it and the newest at or below
    /// it, so reads are exact at any timestamp from it on. It only grows,
    /// and the manifest records it with the runs it shaped.
    horizon: AtomicU64,
    /// Those that keep more of some keys ([`Lsm::hold`]).
    held: Mutex<Map<Prefix, Arc<AtomicU64>>>,
    /// Snapshots that running scans hold (R-CONS-2, E-0152): each
    /// snapshot timestamp, and until when (a timestamp) it is held. The
    /// horizon never passes one that is held.
    pins: Mutex<BTreeMap<u64, u64>>,
    /// The oldest pinned snapshot, and the earliest end of a pin;
    /// `u64::MAX` if none. Read without the lock on every write.
    pin_floor: AtomicU64,
    pin_expiry: AtomicU64,
    stats: stats::Stats,
}

/// Snapshots held at once at most: a pin beyond it is refused, and that
/// scan keeps only the plain history window.
pub const MAX_PINS: usize = 4096;

/// The first bytes of a key: the number of a shard or a group.
pub(crate) type Prefix = [u8; 4];

/// The keys in `[lo, hi)`, to the end if `hi` is `None`.
pub type Span<'a> = (&'a [u8], Option<&'a [u8]>);

struct BlobFile {
    file: Arc<OpenFile>,
    /// Bytes of values written to it (0 while it is being written).
    total: u64,
    /// Being written, or written but not yet in a manifest: not to be
    /// removed for want of references.
    pending: bool,
}

/// Give `run` the files of the blob files it points into.
fn attach_blobs(run: &mut Run, files: &Map<u64, BlobFile>) -> Result<()> {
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
fn blob_live(v: &Version) -> Map<u64, u64> {
    let mut live = Map::default();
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
        let mut blob_files = Map::default();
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
                    file: Arc::new(OpenFile::new(*num, file, cache.clone())),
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
        // Two manifests: a crash, or a failure, inside a commit. The live one
        // may not be durable, and has to be before its predecessor goes.
        if let [_, .., _] = manifests[..] {
            Manifest::settle(&*vfs, &format!("{mprefix}{live:016x}"))?;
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
            owners: Default::default(),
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
            swap: RwLock::new(()),
            chunks: Mutex::new(Vec::new()),
            workers: OnceLock::new(),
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
            held: Mutex::default(),
            pins: Mutex::new(BTreeMap::new()),
            pin_floor: AtomicU64::new(u64::MAX),
            pin_expiry: AtomicU64::new(u64::MAX),
            stats: stats::Stats::default(),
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
        // version holds in runs and frozen memtables was committed before,
        // but for late entries, which their owner has until they are there.
        // Both before the version can be replaced: a commit that followed
        // the installation of a run must not be seen without that run.
        let current = self.current.read().expect("version lock poisoned");
        let version = current.clone();
        let seq = self.seq.load(Ordering::Acquire);
        drop(current);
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

    /// Of keys that start with `prefix`, keep also what reads need at the
    /// timestamp `from` or later, however far the horizon is past it. It may
    /// go back only before anything is written that needs it.
    pub(crate) fn hold(&self, prefix: Prefix, from: &Arc<AtomicU64>) {
        // Invariant: no code panics while holding this lock.
        let mut held = self.held.lock().expect("held lock poisoned");
        held.insert(prefix, from.clone());
    }

    /// Those for a flush or compaction that begins now.
    fn horizons(&self) -> merge::Horizons {
        let held = self.held.lock().expect("held lock poisoned");
        let held = held.iter().map(|(p, h)| (*p, h.load(Ordering::Acquire)));
        merge::Horizons {
            all: self.horizon(),
            held: held.filter(|(_, h)| *h != u64::MAX).collect(),
        }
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
    /// fails, nothing is written. Writers that use this are serialized: `f`
    /// reads a snapshot none of them changes until this one is in. Keys that
    /// [`Lsm::write_disjoint`] writes meanwhile must not be among its own. A
    /// key's timestamps never go down from one commit to the next.
    pub fn write_at<T>(&self, ts: u64, f: impl FnOnce(&mut WriteView) -> Result<T>) -> Result<T> {
        let mut w = self.write.lock().expect("write lock poisoned");
        let mut view = WriteView::new(self.read(), std::mem::take(&mut *w));
        let out = f(&mut view);
        // What an aborted write copied stays in the chunk, counted by the
        // next commit.
        *w = std::mem::take(&mut view.chunk);
        let out = out?;
        if !view.writes.is_empty() {
            view.base
                .version
                .mem
                .apply(&self.seq, ts, view.writes, &mut w);
        }
        Ok(out)
    }

    /// Let these do what can be done on several cores, for all groups that
    /// share this engine. Until then each does its own. Only the first counts.
    pub fn set_workers(&self, workers: Arc<dyn Workers>) {
        let _ = self.workers.set(workers);
    }

    pub(crate) fn workers(&self) -> &dyn Workers {
        self.workers.get().map_or(&Caller, |w| &**w)
    }

    /// A view to build part of a commit in, apart from its other parts
    /// ([`Lsm::commit_lanes`]). Each write needs a timestamp
    /// ([`WriteView::write_ts`]), and a key keeps a version for each it is
    /// written at.
    pub(crate) fn lane(&self) -> WriteView {
        let chunk = self.chunks.lock().expect("chunk lock poisoned").pop();
        let mut view = WriteView::new(self.read(), chunk.unwrap_or_default());
        view.each = true;
        view
    }

    /// End a lane's writes. Best on the core that made them. In `past` are the
    /// timestamps of deletions at which somebody may be reading.
    pub(crate) fn end_lane(&self, view: WriteView, past: &BTreeSet<u64>) -> Lane {
        let WriteView {
            base,
            writes,
            older,
            mut chunk,
            ..
        } = view;
        let writes = Sorted::new(older.into_iter().chain(writes), past, &mut chunk);
        self.chunks.lock().expect("chunk lock poisoned").push(chunk);
        Lane {
            mem: base.version.mem.clone(),
            writes,
        }
    }

    /// Commit what lanes wrote, as one. No two may have written the same key,
    /// and nobody may read at the timestamps they wrote at until this returns,
    /// but for deletions in the past ([`Lsm::end_lane`]). Otherwise as
    /// [`Lsm::write_disjoint`].
    pub(crate) fn commit_lanes(&self, lanes: Vec<Lane>) {
        let _s = self.swap.read().expect("swap lock poisoned");
        let mem = self.version().mem.clone();
        let several = lanes.len() > 1;
        let mut all: Vec<Sorted> = lanes
            .into_iter()
            .map(|l| {
                // Invariant: as for a disjoint write.
                assert!(
                    Arc::ptr_eq(&mem, &l.mem),
                    "the memtable froze during a disjoint write"
                );
                l.writes
            })
            .collect();
        mem.count(&all);
        // They come first, so a key's timestamps still only rise.
        let mut at_once = memtable::Pending::new();
        all.iter_mut().for_each(|s| at_once.append(&mut s.at_once));
        if !at_once.is_empty() {
            let mut counted = memtable::Chunk::default();
            mem.apply(&self.seq, u64::MAX, at_once, &mut counted);
        }
        if all.iter().all(Sorted::is_empty) {
            return;
        }
        let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        let trees = memtable::ForTree::of(all).into_iter().enumerate();
        let apply = trees.map(|(i, writes)| {
            let mem = mem.clone();
            move || mem.apply_tree(seq, i, writes)
        });
        match several {
            true => drop(each(self.workers(), apply.collect())),
            false => apply.for_each(|f| f()),
        }
    }

    /// As [`Lsm::write`], but without the write lock, so writers on several
    /// threads build their writes at once (R-PERF-4), and commit them at once
    /// too if they are of different groups ([`Memtable::apply`]). The caller guarantees that
    /// no two writers in progress read or write the same keys: groups
    /// sharing the engine own disjoint keys, and each group's writes come
    /// from one thread. Nothing may freeze the memtable while such a
    /// write is in progress (the node freezes with every group locked).
    pub fn write_disjoint<T>(
        &self,
        ts: u64,
        f: impl FnOnce(&mut WriteView) -> Result<T>,
    ) -> Result<T> {
        let chunk = self.chunks.lock().expect("chunk lock poisoned").pop();
        let mut view = WriteView::new(self.read(), chunk.unwrap_or_default());
        let out = f(&mut view);
        let WriteView {
            base,
            writes,
            mut chunk,
            ..
        } = view;
        if out.is_ok() && !writes.is_empty() {
            let _s = self.swap.read().expect("swap lock poisoned");
            let mem = self.version().mem.clone();
            // Invariant: no freeze runs while a disjoint write builds (the
            // caller's), so it commits to the memtable it read.
            assert!(
                Arc::ptr_eq(&mem, &base.version.mem),
                "the memtable froze during a disjoint write"
            );
            mem.apply(&self.seq, ts, writes, &mut chunk);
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

    pub(crate) fn options(&self) -> &LsmOptions {
        &self.opts
    }

    /// Freeze the active memtable as the state at `tag`, to be flushed by
    /// background work. Call between writes, never during one: `tag` must
    /// describe every write so far.
    pub fn freeze(&self, tag: u64) {
        self.freeze_held(tag, None, Vec::new());
    }

    /// As [`Lsm::freeze`], but the memtable becomes durable only once
    /// `hold` has returned: its flush calls that before it installs. So the
    /// caller may freeze writes that must not be durable yet, and the wait
    /// falls to background work. A writer that has to make room may flush
    /// too, so `hold` must return without that writer's help. `late` belongs
    /// to the memtable too, which must not be empty.
    pub fn freeze_until(&self, tag: u64, hold: Hold, late: Vec<Arc<dyn Late>>) {
        self.freeze_held(tag, Some(hold), late);
    }

    /// Add to the frozen memtables what they still lack.
    pub fn add_late(&self) {
        self.add_late_until(None);
    }

    /// The same up to one of them. The oldest first, also while another flush
    /// is at an older one: who looks for a late entry looks at the newest first,
    /// and would take an older one for the latest if a newer one was gone.
    fn add_late_until(&self, last: Option<&Arc<Memtable>>) {
        for f in self.version().frozen.iter().rev() {
            f.add_late(&self.seq);
            if last.is_some_and(|m| Arc::ptr_eq(m, &f.mem)) {
                break;
            }
        }
    }

    fn freeze_held(&self, tag: u64, hold: Option<Hold>, late: Vec<Arc<dyn Late>>) {
        let _w = self.write.lock().expect("write lock poisoned");
        let _s = self.swap.write().expect("swap lock poisoned");
        if self.version().mem.is_empty() {
            assert!(late.is_empty(), "late entries of an empty memtable");
            return;
        }
        let late = Arc::new(Mutex::new(late));
        self.update(|v| {
            let mut frozen = vec![Frozen {
                late: late.clone(),
                mem: v.mem.clone(),
                tag,
                hold: hold.clone(),
            }];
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
        if self.frozen() > max || self.version().l0.len() >= L0_STALL {
            self.stats.write_stalls.fetch_add(1, Ordering::Relaxed);
        }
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
            active_percent: v.mem.bytes().saturating_mul(100) / self.opts.memtable_bytes.max(1),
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
        Ok(self.background_step()?.is_some())
    }

    /// As [`Lsm::background_work`], saying what was done, if anything.
    pub fn background_step(&self) -> Result<Option<Work>> {
        self.free_retired();
        if self.flush_one()? {
            return Ok(Some(Work::Flush));
        }
        let busy = self.claimed.lock().expect("claim lock poisoned").jobs.len();
        if busy >= BACKGROUND_COMPACTIONS {
            return Ok(None);
        }
        Ok(self.compact_one()?.then_some(Work::Compaction))
    }

    /// What the engine has done since it was opened (R-OBS-1).
    pub fn stats(&self) -> EngineStats {
        self.stats.read(self.cache.stats())
    }

    /// The most the block cache holds.
    pub fn cache_max_bytes(&self) -> usize {
        self.opts.cache_bytes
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
    ///
    /// If it fails, the new manifest may be there all the same, and be the one
    /// that the next start finds. So no file it names may be removed then:
    /// opening the engine removes those that turn out to be of no use.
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
        let durable = || -> Result<()> {
            self.vfs.sync_dir().map_err(se)?;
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
        relocate: Set<u64>,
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

    /// Remove runs that were written but not installed.
    fn discard(&self, new: &[Arc<Run>]) {
        for r in new {
            let _ = self.vfs.remove(&run_name(&self.prefix, r.num));
        }
        self.abandon_blobs(new);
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
        let next = {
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
                .find(|f| !st.iter().any(|c| Arc::ptr_eq(c, &f.mem)))
                .cloned()
            else {
                return Ok(false);
            };
            st.push(next.mem.clone());
            next
        };
        let Frozen { mem, tag, hold, .. } = next;
        // Release the claim however this ends, and wake those waiting.
        let _claim = Unclaim {
            lsm: self,
            mem: &mem,
        };
        self.add_late_until(Some(&mem));
        // A newer run cannot exist below an older one, and nothing older is
        // left in memory: no tombstone can be dropped here. One run, however
        // large: level 0 runs overlap anyway.
        let horizons = self.horizons();
        let new = self.write_runs(u64::MAX, true, Set::default(), |s| {
            mem.for_each_retained(|k| horizons.of(k), |k, ts, v| s.add(k, ts, v))
        })?;
        // The runs are only files until the manifest names them: a crash
        // before that leaves nothing of them.
        if let Some(Err(e)) = hold.map(|h| h()) {
            self.discard(&new);
            return Err(e);
        }
        // Install in order: once no older memtable is frozen. Reads see
        // frozen memtables before level 0, and the durable tag only grows.
        {
            let mut st = self.flushing.lock().expect("flush lock poisoned");
            loop {
                let v = self.version();
                let older = v
                    .frozen
                    .iter()
                    .skip_while(|f| !Arc::ptr_eq(&f.mem, &mem))
                    .skip(1);
                let mut claimed = true;
                let mut any = false;
                for f in older {
                    any = true;
                    claimed &= st.iter().any(|c| Arc::ptr_eq(c, &f.mem));
                }
                if !any {
                    break;
                }
                if !claimed {
                    // An older flush failed, so this one cannot install
                    // yet; it is retried after that one.
                    drop(st);
                    self.discard(&new);
                    return Ok(false);
                }
                st = self.flushed.wait(st).expect("flush lock poisoned");
            }
        }
        self.commit(|v| Version {
            mem: v.mem.clone(),
            frozen: v
                .frozen
                .iter()
                .filter(|f| !Arc::ptr_eq(&f.mem, &mem))
                .cloned()
                .collect(),
            l0: new.iter().chain(&v.l0).cloned().collect(),
            levels: v.levels.clone(),
            durable_tag: tag,
        })?;
        let written = new_bytes(&new, &[]);
        self.stats
            .flushed_bytes
            .fetch_add(written, Ordering::Relaxed);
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
        let garbage: Set<u64> = {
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
        let nothing = ReadView {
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
        };
        let mut view = WriteView::new(nothing, memtable::Chunk::default());
        f(&mut view)?;
        let mut sink = self.run_sink();
        for (k, w) in &view.writes {
            if let Some(v) = &w.value {
                self.sink_put(&mut sink, &k.bytes, 0, v)?;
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
            last_ts: 0,
            split: true,
        }
    }

    /// Start writing one run that will replace the keys of some spans
    /// ([`Lsm::install_range`]). Unlike [`Lsm::run_sink`] it is never cut,
    /// so their new state adds one run to level 0.
    pub fn range_sink(&self) -> RunSink {
        let mut sink = self.run_sink();
        sink.split = false;
        sink
    }

    /// Add a live entry to `sink` at commit timestamp `ts`; keys must come
    /// in increasing order, and the versions of one from the newest down.
    /// A key's timestamp must be at most that of every later write of it
    /// (E-0125). It may be below that of versions it replaces: a replica of
    /// an ordered group may have run more than the sender of its snapshot.
    pub fn sink_put(&self, sink: &mut RunSink, key: &[u8], ts: u64, value: &[u8]) -> Result<()> {
        self.sink_add(sink, key, ts, Some(value))
    }

    /// Add a deletion to `sink` at commit timestamp `ts`, in order as
    /// [`Lsm::sink_put`]: a key that a span no longer has
    /// ([`Lsm::install_range`]), or a version of one.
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
        let again = match sink.last.as_deref().map(|l| l.cmp(key)) {
            Some(std::cmp::Ordering::Greater) => {
                return Err(Error::Corruption("entries out of order".into()));
            }
            Some(std::cmp::Ordering::Equal) if sink.last_ts <= ts => {
                return Err(Error::Corruption("versions out of order".into()));
            }
            o => o == Some(std::cmp::Ordering::Equal),
        };
        // The versions of a key stay in one run.
        if sink.split
            && !again
            && let Some(w) = sink.open.take_if(|w| w.bytes() >= self.file_bytes())
        {
            sink.done.push(Arc::new(w.finish(self.cache.clone())?));
        }
        if sink.open.is_none() {
            let num = self.new_file();
            sink.created.push(num);
            let file = self.vfs.open(&run_name(&self.prefix, num)).map_err(se)?;
            sink.open = Some(RunWriter::new(file, num)?);
        }
        let w = sink.open.as_mut().expect("a run is open");
        w.add(key, ts, value)?;
        sink.last_ts = ts;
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
        let _s = self.swap.write().expect("swap lock poisoned");
        let old: Vec<Arc<Run>> = self.version().runs().cloned().collect();
        // From here on, the sink's drop must not remove them.
        sink.created.clear();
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
        self.seq.fetch_add(1, Ordering::AcqRel);
        for r in old {
            self.vfs
                .remove(&run_name(&self.prefix, r.num))
                .map_err(se)?;
        }
        Ok(())
    }

    /// Whether a memtable, active or frozen, holds a key (or a deletion)
    /// in the span.
    pub fn span_in_memtables(&self, (lo, hi): Span<'_>) -> bool {
        let v = self.version();
        let hi = hi.map_or(Bound::Unbounded, Bound::Excluded);
        std::iter::once(&v.mem)
            .chain(v.frozen.iter().map(|f| &f.mem))
            .any(|m| {
                !m.chunk(Bound::Included(lo), hi, false, u64::MAX, u64::MAX, 1)
                    .is_empty()
            })
    }

    /// Replace the keys in these spans with
    /// what `sink` holds ([`Lsm::range_sink`]), durably and atomically:
    /// puts for their new state, and deletes for every key they no
    /// longer have. Keys outside them are untouched. The new run goes on
    /// top of level 0, so it hides everything older of its keys, whatever its
    /// timestamps: reads and merges take a newer source's versions first. That is
    /// right only if nothing newer exists: no memtable may hold a key in
    /// a span (freeze and flush first), and the caller writes nothing in
    /// them until this returns. If a memtable does hold one, this
    /// fails and changes nothing.
    pub fn install_range(&self, spans: &[Span<'_>], mut sink: RunSink) -> Result<()> {
        if let Some(w) = sink.open.take() {
            sink.done.push(Arc::new(w.finish(self.cache.clone())?));
        }
        let new = std::mem::take(&mut sink.done);
        let in_span = |k: &[u8]| {
            let mut all = spans.iter();
            all.any(|(lo, hi)| k >= *lo && hi.is_none_or(|h| k < h))
        };
        if new
            .iter()
            .any(|r| !in_span(r.first_key()) || !in_span(r.last_key()))
        {
            return Err(Error::InvalidArgument("keys outside the spans".into()));
        }
        // Wait for merges and flushes in progress before taking the write
        // lock, so writers (other groups') never wait on them (T-029).
        // Lock order: merge, flushing, write, swap; writers take only one of
        // the last two.
        let _m = self.merge.write().expect("merge lock poisoned");
        // No flush in progress, and none starts while this holds the lock:
        // a flush would put its run above the new one.
        let mut _f = self.flushing.lock().expect("flush lock poisoned");
        while !_f.is_empty() {
            _f = self.flushed.wait(_f).expect("flush lock poisoned");
        }
        // Held only to check the memtables and commit.
        let _w = self.write.lock().expect("write lock poisoned");
        let _s = self.swap.write().expect("swap lock poisoned");
        if spans.iter().any(|s| self.span_in_memtables(*s)) {
            return Err(Error::InvalidArgument(
                "a memtable holds keys in a span; flush it first".into(),
            ));
        }
        // From here on, the sink's drop must not remove them.
        sink.created.clear();
        self.commit(|v| {
            let l0 = new.iter().chain(v.l0.iter()).cloned().collect();
            v.with_runs(l0, v.levels.clone())
        })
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

fn run_name(prefix: &str, num: u64) -> String {
    format!("{prefix}-{num:016x}.run")
}
