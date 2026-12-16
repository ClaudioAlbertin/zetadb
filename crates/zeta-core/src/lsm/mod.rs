//! Zeta's own storage engine for the replicated state machine: a small
//! log-structured merge tree **without a write-ahead log** (E-0042).
//!
//! The Raft log is already the node's durable record of every write
//! (E-0034), so the state machine needs no log of its own. It only needs to
//! make its state durable from time to time without ever blocking apply,
//! which is what redb could not do (E-0037).
//!
//! ```text
//!   write ──► active memtable ──freeze──► frozen memtables ──flush──► runs
//!              (in memory)                (in memory)          (files, newest first)
//!                                                                  │
//!                                       merge the two newest ◄─────┘
//! ```
//!
//! - **Writes** go to the active memtable, tagged with a commit sequence
//!   number, so readers see exactly the commits in their snapshot.
//! - The caller **freezes** the memtable with a tag (the Raft index it
//!   reflects) when it grows past a size, or on request.
//! - **Background work** ([`Lsm::background_work`]) flushes frozen
//!   memtables to immutable sorted runs and merges runs. It runs on the
//!   caller's thread: the server gives it a thread of its own, the
//!   simulator runs it at chosen moments. The engine itself spawns nothing
//!   and does all I/O through the [`Vfs`] (R-EXEC-3).
//! - The **manifest** names the live runs and the tag of the newest flushed
//!   memtable: the *durable tag*. After a crash the engine holds exactly the
//!   state as of that tag, and Raft replays the rest.
//! - **Backpressure:** if frozen memtables pile up beyond a limit, the
//!   writer flushes one itself. That only happens when background work falls
//!   behind.

mod memtable;
mod run;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::crc::crc32c;
use crate::error::{Error, Result};
use crate::vfs::Vfs;
use memtable::{Entry, Memtable, Slot};
use run::{BlockCache, Run, RunCursor, RunWriter};

#[derive(Clone, Debug)]
pub struct LsmOptions {
    /// Freeze the active memtable once it holds this much.
    pub memtable_bytes: usize,
    /// Most frozen memtables waiting for a flush before the writer flushes
    /// one itself.
    pub max_frozen: usize,
    /// Merge this many runs of similar size into one (at least 2).
    pub size_ratio: u64,
    /// Bytes of verified blocks to keep in memory.
    pub cache_bytes: usize,
}

impl Default for LsmOptions {
    fn default() -> Self {
        LsmOptions {
            memtable_bytes: 64 << 20,
            max_frozen: 4,
            size_ratio: 4,
            cache_bytes: 256 << 20,
        }
    }
}

/// Above this many runs, background work merges even runs of unequal size.
/// Size-tiered merging keeps the count logarithmic in the data size, so
/// this is reached only when flushes outpace merges.
const MAX_RUNS: usize = 12;
/// At this many runs, writers stall until a merge is done.
const STALL_RUNS: usize = 20;

fn se(e: impl std::fmt::Display) -> Error {
    Error::Storage(e.to_string())
}

/// Everything a reader needs, as of one moment.
struct Version {
    mem: Arc<Memtable>,
    /// Frozen memtables with their tags, newest first.
    frozen: Vec<(Arc<Memtable>, u64)>,
    /// Runs, newest first.
    runs: Vec<Arc<Run>>,
    durable_tag: u64,
}

pub struct Lsm {
    vfs: Arc<dyn Vfs>,
    prefix: String,
    opts: LsmOptions,
    current: RwLock<Arc<Version>>,
    /// The last committed sequence number.
    seq: AtomicU64,
    /// Serializes writers (one writer at a time).
    write: Mutex<()>,
    /// Serializes flushes.
    flush: Mutex<()>,
    /// Held shared by each merge and exclusively by `replace_all`, which
    /// must not run alongside any merge.
    merge: RwLock<()>,
    /// Numbers of the runs that merges in progress have claimed. Merges
    /// may run at once on disjoint runs: a new one only takes runs newer
    /// than every claimed run.
    claimed: Mutex<Vec<u64>>,
    /// Serializes manifest updates. Holds the next file number.
    manifest: Mutex<ManifestState>,
    cache: Arc<BlockCache>,
    /// Set when a manifest commit failed part way: what is durable may then
    /// differ from what is installed, so nothing more is made durable until
    /// the engine is reopened (which recovers from what is on disk).
    failed: std::sync::atomic::AtomicBool,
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
        let mut runs = Vec::new();
        for num in &m.runs {
            let name = run_name(prefix, *num);
            // Opening would create a missing file, empty.
            if names.binary_search(&name).is_err() {
                return Err(Error::Corruption(format!("{name} is missing")));
            }
            let file = vfs.open(&name).map_err(se)?;
            runs.push(Arc::new(Run::open(file, *num, cache.clone())?));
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
                u64::from_str_radix(num, 16).is_ok_and(|x| m.runs.contains(&x))
            } else {
                true
            };
            if !keep {
                vfs.remove(n).map_err(se)?;
            }
        }
        vfs.sync_dir().map_err(se)?;
        let lsm = Lsm {
            vfs,
            prefix: prefix.to_string(),
            opts,
            current: RwLock::new(Arc::new(Version {
                mem: Arc::new(Memtable::new()),
                frozen: Vec::new(),
                runs,
                durable_tag: m.durable_tag,
            })),
            seq: AtomicU64::new(1),
            write: Mutex::new(()),
            flush: Mutex::new(()),
            merge: RwLock::new(()),
            claimed: Mutex::new(Vec::new()),
            manifest: Mutex::new(ManifestState {
                next_file: m.next_file.max(1),
                live,
            }),
            failed: Default::default(),
            cache,
        };
        if live == 0 {
            // A new engine writes its (empty) manifest at once, so its
            // directory is recognizably in use.
            lsm.commit(|v| Version {
                mem: v.mem.clone(),
                frozen: v.frozen.clone(),
                runs: v.runs.clone(),
                durable_tag: v.durable_tag,
            })?;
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
        let mut cur = self.current.write().expect("version lock poisoned");
        *cur = Arc::new(f(&cur));
    }

    /// A consistent snapshot of the latest committed state.
    pub fn read(&self) -> ReadView {
        // The version first, then the sequence number: everything the
        // version holds in runs and frozen memtables was committed before.
        let version = self.version();
        let seq = self.seq.load(Ordering::Acquire);
        ReadView { version, seq }
    }

    /// Run `f` as one atomic commit. If `f` fails, nothing is written.
    pub fn write<T>(&self, f: impl FnOnce(&mut WriteView) -> Result<T>) -> Result<T> {
        let _w = self.write.lock().expect("write lock poisoned");
        let mut view = WriteView {
            base: self.read(),
            writes: BTreeMap::new(),
        };
        let out = f(&mut view)?;
        if !view.writes.is_empty() {
            let seq = self.seq.load(Ordering::Acquire) + 1;
            view.base.version.mem.apply(seq, view.writes);
            self.seq.store(seq, Ordering::Release);
        }
        Ok(out)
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
                mem: Arc::new(Memtable::new()),
                frozen,
                runs: v.runs.clone(),
                durable_tag: v.durable_tag,
            }
        });
    }

    /// Runs that merges in progress are rewriting.
    pub fn merging(&self) -> usize {
        self.claimed.lock().expect("claim lock poisoned").len()
    }

    /// Frozen memtables waiting for a flush.
    pub fn frozen(&self) -> usize {
        self.version().frozen.len()
    }

    /// Backpressure, for the writer to call before a commit: if more than
    /// `max_frozen` memtables wait, flush until they don't. Normally a
    /// no-op: background work keeps up. Only if runs reach `STALL_RUNS`
    /// does the writer merge too (a write stall), so reads stay bounded.
    pub fn make_room(&self) -> Result<()> {
        while self.frozen() > self.opts.max_frozen {
            self.flush_one()?;
        }
        while self.version().runs.len() >= STALL_RUNS {
            // Nothing to merge means merges in progress hold the runs;
            // they will bring the count down.
            if !self.merge_one(true)? {
                break;
            }
        }
        Ok(())
    }

    /// The tag of the newest state that survives a crash.
    pub fn durable_tag(&self) -> u64 {
        self.version().durable_tag
    }

    /// Do one unit of background work: flush the oldest frozen memtable,
    /// or else merge runs, forcing a merge once runs have piled up. Flushes
    /// come first, so writers do not wait for memory while merges catch up;
    /// `make_room` bounds the runs. Several threads may call this at once:
    /// flushes run one at a time, merges on disjoint runs. Returns whether
    /// there was anything to do.
    pub fn background_work(&self) -> Result<bool> {
        if self.flush_one()? {
            return Ok(true);
        }
        self.merge_one(self.version().runs.len() >= MAX_RUNS)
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
        let m = Manifest {
            durable_tag: preview.durable_tag,
            next_file: ms.next_file,
            runs: preview.runs.iter().map(|r| r.num).collect(),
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
        Ok(())
    }

    fn check_failed(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(Error::Storage(
                "an earlier manifest update failed; reopen to recover".into(),
            ));
        }
        Ok(())
    }

    /// Write and sync a run with what `fill` adds. On failure, remove what
    /// was written.
    fn write_run(&self, fill: impl FnOnce(&mut RunWriter) -> Result<()>) -> Result<Arc<Run>> {
        let num = self.new_file();
        let name = run_name(&self.prefix, num);
        let file = self.vfs.open(&name).map_err(se)?;
        let write = || -> Result<Run> {
            let mut w = RunWriter::new(file, num)?;
            fill(&mut w)?;
            w.finish(self.cache.clone())
        };
        match write() {
            Ok(run) => Ok(Arc::new(run)),
            Err(e) => {
                let _ = self.vfs.remove(&name);
                Err(e)
            }
        }
    }

    /// Commit a change that adds `new` runs; if it fails, remove them.
    fn commit_or_remove(
        &self,
        new: &Arc<Run>,
        install: impl Fn(&Version) -> Version,
    ) -> Result<()> {
        self.commit(install).inspect_err(|_| {
            let _ = self.vfs.remove(&run_name(&self.prefix, new.num));
        })
    }

    /// Flush the oldest frozen memtable. Returns false if there was none.
    fn flush_one(&self) -> Result<bool> {
        let _f = self.flush.lock().expect("flush lock poisoned");
        self.check_failed()?;
        let Some((mem, tag)) = self.version().frozen.last().cloned() else {
            return Ok(false);
        };
        // A newer run cannot exist below an older one, and nothing older is
        // left in memory: no tombstone can be dropped here.
        let run = self.write_run(|w| mem.for_each_latest(|k, v| w.add(k, v)))?;
        self.commit_or_remove(&run, |v| Version {
            mem: v.mem.clone(),
            frozen: v
                .frozen
                .iter()
                .filter(|(m, _)| !Arc::ptr_eq(m, &mem))
                .cloned()
                .collect(),
            runs: {
                let mut r = vec![run.clone()];
                r.extend(v.runs.iter().cloned());
                r
            },
            durable_tag: tag,
        })?;
        Ok(true)
    }

    /// Merge the newest runs once there are `size_ratio` of similar size
    /// (size-tiered): starting from the newest, a run joins while it is no
    /// larger than all the newer ones together. Each byte is then rewritten
    /// about log_ratio(data / memtable) times. With `force`, merge the
    /// newest two regardless. Returns false if nothing needed merging.
    fn merge_one(&self, force: bool) -> Result<bool> {
        match self.start_merge(force)? {
            Some(job) => job.finish().map(|()| true),
            None => Ok(false),
        }
    }

    /// Choose a merge and claim its inputs, without doing it yet. Only runs
    /// newer than any claimed run are candidates, so merges in progress
    /// never share a run. While a long merge rewrites old runs, newer ones
    /// can still be merged as flushes add them. Public so that tests can
    /// interleave a merge with other work.
    pub fn start_merge(&self, force: bool) -> Result<Option<MergeJob<'_>>> {
        let shared = self.merge.read().expect("merge lock poisoned");
        self.check_failed()?;
        let mut claimed = self.claimed.lock().expect("claim lock poisoned");
        let v = self.version();
        let free = v
            .runs
            .iter()
            .position(|r| claimed.contains(&r.num))
            .unwrap_or(v.runs.len());
        let runs = &v.runs[..free];
        let mut take = usize::from(!runs.is_empty());
        let mut newer = runs.first().map_or(0, |r| r.size);
        while take < runs.len() && runs[take].size <= newer {
            newer += runs[take].size;
            take += 1;
        }
        let width = if force {
            2
        } else {
            self.opts.size_ratio as usize
        };
        if take < width.max(2) {
            if !force || runs.len() < 2 {
                return Ok(None);
            }
            take = 2;
        }
        let inputs: Vec<Arc<Run>> = runs[..take].to_vec();
        claimed.extend(inputs.iter().map(|r| r.num));
        Ok(Some(MergeJob {
            lsm: self,
            // At the bottom no older version can hide behind a tombstone.
            bottom: take == v.runs.len(),
            inputs,
            _shared: shared,
        }))
    }

    /// Replace everything with what `f` writes, durably, as the state at
    /// `tag` (installing a snapshot).
    pub fn replace_all(
        &self,
        tag: u64,
        f: impl FnOnce(&mut WriteView) -> Result<()>,
    ) -> Result<()> {
        let _w = self.write.lock().expect("write lock poisoned");
        let _f = self.flush.lock().expect("flush lock poisoned");
        let _m = self.merge.write().expect("merge lock poisoned");
        let mut view = WriteView {
            base: ReadView {
                version: Arc::new(Version {
                    mem: Arc::new(Memtable::new()),
                    frozen: Vec::new(),
                    runs: Vec::new(),
                    durable_tag: 0,
                }),
                seq: 0,
            },
            writes: BTreeMap::new(),
        };
        f(&mut view)?;
        let run = self.write_run(|w| {
            for (k, v) in &view.writes {
                if let Some(v) = v {
                    w.add(k, Some(v))?;
                }
            }
            Ok(())
        })?;
        let old = self.version().runs.clone();
        self.commit_or_remove(&run, |_| Version {
            mem: Arc::new(Memtable::new()),
            frozen: Vec::new(),
            runs: vec![run.clone()],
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

    /// Counts for tests and metrics: frozen memtables, runs, and entries
    /// in runs (including overwritten ones not yet merged away).
    pub fn shape(&self) -> (usize, usize, u64) {
        let v = self.version();
        (
            v.frozen.len(),
            v.runs.len(),
            v.runs.iter().map(|r| r.entries).sum(),
        )
    }
}

/// A merge whose inputs are claimed: [`MergeJob::finish`] writes the
/// merged run and installs it in their place. Dropping it unclaims them.
pub struct MergeJob<'a> {
    lsm: &'a Lsm,
    /// Contiguous runs, newest first.
    inputs: Vec<Arc<Run>>,
    bottom: bool,
    _shared: std::sync::RwLockReadGuard<'a, ()>,
}

impl MergeJob<'_> {
    pub fn finish(self) -> Result<()> {
        let lsm = self.lsm;
        let (inputs, bottom) = (&self.inputs, self.bottom);
        let last = inputs.len() - 1;
        let merged = {
            let cursors: Vec<RunCursor> = inputs
                .iter()
                .map(|r| RunCursor::new(r, Bound::Unbounded, Bound::Unbounded, false, false))
                .collect();
            let it = Merge::new(cursors, false)?.entries();
            lsm.write_run(|w| {
                for e in it {
                    let (k, v) = e?;
                    // At the bottom no older version can hide behind a
                    // tombstone.
                    if !(bottom && v.is_none()) {
                        w.add(&k, v.as_deref())?;
                    }
                }
                Ok(())
            })?
        };
        lsm.commit_or_remove(&merged, |cur| {
            // Flushes may have added newer runs above the inputs, and other
            // merges may have replaced runs elsewhere; the inputs themselves
            // are unchanged, since only the merge that claimed a run
            // removes it.
            let at = cur
                .runs
                .iter()
                .position(|r| Arc::ptr_eq(r, &inputs[0]))
                .expect("merge inputs are still installed");
            assert!(
                cur.runs.len() >= at + inputs.len()
                    && inputs
                        .iter()
                        .zip(&cur.runs[at..])
                        .all(|(a, b)| Arc::ptr_eq(a, b)),
                "merge inputs are contiguous"
            );
            assert!(
                !bottom || at + inputs.len() == cur.runs.len(),
                "a bottom merge's inputs are still the oldest runs"
            );
            let mut r: Vec<Arc<Run>> = cur.runs[..at].to_vec();
            r.push(merged.clone());
            r.extend(cur.runs[at + last + 1..].iter().cloned());
            Version {
                mem: cur.mem.clone(),
                frozen: cur.frozen.clone(),
                runs: r,
                durable_tag: cur.durable_tag,
            }
        })?;
        for r in inputs {
            lsm.vfs.remove(&run_name(&lsm.prefix, r.num)).map_err(se)?;
        }
        Ok(())
    }
}

impl Drop for MergeJob<'_> {
    fn drop(&mut self) {
        // Invariant: no code panics while holding this lock.
        let mut claimed = self.lsm.claimed.lock().expect("claim lock poisoned");
        claimed.retain(|n| !self.inputs.iter().any(|r| r.num == *n));
    }
}

fn run_name(prefix: &str, num: u64) -> String {
    format!("{prefix}-{num:016x}.run")
}

/// A snapshot for reading.
pub struct ReadView {
    version: Arc<Version>,
    seq: u64,
}

impl ReadView {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let v = &self.version;
        if let Some(s) = v.mem.get(key, self.seq) {
            return Ok(s);
        }
        for (m, _) in &v.frozen {
            if let Some(s) = m.get(key, self.seq) {
                return Ok(s);
            }
        }
        let h = run::hash(key);
        for r in &v.runs {
            if let Some(s) = r.get(key, h)? {
                return Ok(s);
            }
        }
        Ok(None)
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
        let owned = |b: Bound<&[u8]>| b.map(|x| x.to_vec());
        let (lo, hi) = (owned(lo), owned(hi));
        let v = &self.version;
        let mut sources: Vec<Source> = Vec::new();
        sources.push(Source::Mem(MemCursor::new(
            &v.mem,
            self.seq,
            lo.clone(),
            hi.clone(),
            reverse,
        )));
        for (m, _) in &v.frozen {
            sources.push(Source::Mem(MemCursor::new(
                m,
                self.seq,
                lo.clone(),
                hi.clone(),
                reverse,
            )));
        }
        for r in &v.runs {
            sources.push(Source::Run(RunCursor::new(
                r,
                lo.clone(),
                hi.clone(),
                reverse,
                true,
            )));
        }
        let mut merge = Merge::new(sources, reverse)?;
        while let Some(go) = merge.next_with(|k, v| match v {
            Some(v) => f(k, v),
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
    writes: BTreeMap<Vec<u8>, Slot>,
}

impl WriteView {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.writes.get(key) {
            Some(s) => Ok(s.clone()),
            None => self.base.get(key),
        }
    }

    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.writes.insert(key.to_vec(), Some(value.to_vec()));
        Ok(())
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        self.writes.insert(key.to_vec(), None);
        Ok(())
    }
}

/// Reads a memtable a chunk at a time, so no lock is held between chunks.
struct MemCursor<'a> {
    mem: &'a Memtable,
    seq: u64,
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
        seq: u64,
        lo: Bound<Vec<u8>>,
        hi: Bound<Vec<u8>>,
        reverse: bool,
    ) -> Self {
        MemCursor {
            mem,
            seq,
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
                self.seq,
                MEM_CHUNK,
            );
            if chunk.len() < MEM_CHUNK {
                self.done = true;
            }
            if let Some((k, _)) = chunk.last() {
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
    fn advance(&mut self) -> Result<()>;
}

impl Cursor for RunCursor<'_> {
    fn key(&self) -> Option<&[u8]> {
        RunCursor::key(self)
    }
    fn value(&self) -> Option<&[u8]> {
        RunCursor::value(self)
    }
    fn advance(&mut self) -> Result<()> {
        RunCursor::advance(self)
    }
}

enum Source<'a> {
    Mem(MemCursor<'a>),
    Run(RunCursor<'a>),
}

impl Cursor for Source<'_> {
    fn key(&self) -> Option<&[u8]> {
        match self {
            Source::Mem(m) => m.cur.as_ref().map(|(k, _)| k.as_slice()),
            Source::Run(r) => r.key(),
        }
    }
    fn value(&self) -> Option<&[u8]> {
        match self {
            Source::Mem(m) => m.cur.as_ref().and_then(|(_, v)| v.as_deref()),
            Source::Run(r) => r.value(),
        }
    }
    fn advance(&mut self) -> Result<()> {
        match self {
            Source::Mem(m) => {
                m.advance();
                Ok(())
            }
            Source::Run(r) => r.advance(),
        }
    }
}

/// Merges sorted sources; on equal keys the earliest source (the newest
/// data) wins. Visits tombstones too.
struct Merge<C: Cursor> {
    sources: Vec<C>,
    reverse: bool,
    /// The last key visited, reused to avoid an allocation per entry.
    last: Vec<u8>,
}

impl<C: Cursor> Merge<C> {
    fn new(mut sources: Vec<C>, reverse: bool) -> Result<Self> {
        for s in &mut sources {
            s.advance()?;
        }
        Ok(Merge {
            sources,
            reverse,
            last: Vec::new(),
        })
    }

    /// Visit the next entry with `f(key, value or None for a tombstone)`.
    /// Returns `None` once all sources are exhausted.
    fn next_with<R>(&mut self, f: impl FnOnce(&[u8], Option<&[u8]>) -> R) -> Result<Option<R>> {
        let mut best: Option<usize> = None;
        for i in 0..self.sources.len() {
            let Some(k) = self.sources[i].key() else {
                continue;
            };
            let better = match best {
                None => true,
                Some(b) => {
                    let bk = self.sources[b].key().expect("best is positioned");
                    if self.reverse { k > bk } else { k < bk }
                }
            };
            if better {
                best = Some(i);
            }
        }
        let Some(b) = best else {
            return Ok(None);
        };
        let winner = &self.sources[b];
        let key = winner.key().expect("best is positioned");
        let out = f(key, winner.value());
        self.last.clear();
        self.last.extend_from_slice(key);
        // Advance every source positioned at the same key.
        for s in &mut self.sources {
            if s.key() == Some(self.last.as_slice()) {
                s.advance()?;
            }
        }
        Ok(Some(out))
    }

    /// The remaining entries, copied out (for writing runs).
    fn entries(mut self) -> impl Iterator<Item = Result<Entry>> {
        std::iter::from_fn(move || {
            self.next_with(|k, v| (k.to_vec(), v.map(<[u8]>::to_vec)))
                .transpose()
        })
    }
}

/// The list of live runs and the durable tag.
#[derive(Default)]
struct Manifest {
    durable_tag: u64,
    next_file: u64,
    /// Newest first.
    runs: Vec<u64>,
}

const MANIFEST_MAGIC: u64 = 0x7a65_7461_4d41_4e31; // "zetaMAN1"
const MANIFEST_FORMAT: u32 = 1;

impl Manifest {
    fn write(&self, vfs: &dyn Vfs, name: &str) -> Result<()> {
        let mut b = Vec::new();
        b.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        b.extend_from_slice(&MANIFEST_FORMAT.to_le_bytes());
        b.extend_from_slice(&self.durable_tag.to_le_bytes());
        b.extend_from_slice(&self.next_file.to_le_bytes());
        b.extend_from_slice(&(self.runs.len() as u32).to_le_bytes());
        for r in &self.runs {
            b.extend_from_slice(&r.to_le_bytes());
        }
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
        if u64_at(0) != MANIFEST_MAGIC || u32_at(8) != MANIFEST_FORMAT {
            return Err(Error::Corruption(format!("{name}: not a manifest")));
        }
        let n = u32_at(28) as usize;
        if body.len() != 32 + 8 * n {
            return Err(Error::Corruption(format!("{name}: bad length")));
        }
        Ok(Some(Manifest {
            durable_tag: u64_at(12),
            next_file: u64_at(20),
            runs: (0..n).map(|i| u64_at(32 + 8 * i)).collect(),
        }))
    }
}
