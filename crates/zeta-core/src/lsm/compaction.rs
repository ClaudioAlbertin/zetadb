//! Writing new runs: a compaction's, and those built from sorted entries,
//! such as a snapshot's.

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::error::Result;
use crate::layout::parse_record_key;
use crate::map::Set;
use crate::record::Head;
use crate::vfs::Vfs;

use super::memtable::Memtable;
use super::merge::{Merge, Retain};
use super::run::{
    BlobWriter, OpenFile, Raw, Run, RunCursor, RunWriter, blob_name, blob_target, read_blob,
    split_blob,
};
use super::{BlobFile, Lsm, Version, attach_blobs, blob_live, new_bytes, run, run_name, se};

/// Releases a flush's claim on its memtable when the flush ends, and wakes
/// whoever waits for one.
pub(super) struct Unclaim<'a> {
    pub(super) lsm: &'a Lsm,
    pub(super) mem: &'a Arc<Memtable>,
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
    pub(super) lsm: &'a Lsm,
    pub(super) split: u64,
    pub(super) open: Option<RunWriter>,
    pub(super) done: Vec<Arc<Run>>,
    /// The number of every file created, to remove them all on failure.
    pub(super) created: Vec<u64>,
    /// Whether large values go to a blob file (flushes), the file being
    /// written, and its number.
    pub(super) blobs: bool,
    pub(super) blob: Option<BlobWriter>,
    pub(super) blob_num: Option<u64>,
    /// Blob files mostly garbage: values pointed into them are copied to
    /// this output's own blob file (compactions).
    pub(super) relocate: Set<u64>,
    /// Bytes of values this output may still relocate: one output file's
    /// worth, which bounds the work of one compaction (R-LAT-3).
    pub(super) budget: u64,
    pub(super) buf: Vec<u8>,
}

/// Runs being written to replace the whole state ([`Lsm::run_sink`]).
/// Dropped without being installed, it removes its files; after a crash,
/// opening the engine removes them, as no manifest names them.
pub struct RunSink {
    pub(super) vfs: Arc<dyn Vfs>,
    pub(super) prefix: String,
    pub(super) open: Option<RunWriter>,
    pub(super) done: Vec<Arc<Run>>,
    pub(super) created: Vec<u64>,
    pub(super) last: Option<Vec<u8>>,
    pub(super) last_ts: u64,
    /// Whether to cut runs at the engine's file size.
    pub(super) split: bool,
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
    pub(super) fn add(&mut self, key: &[u8], ts: u64, value: Option<&[u8]>) -> Result<()> {
        match value {
            Some(v) => {
                // Of a record only its value goes there, so that who needs
                // the rest reads no blob file.
                let large = self.lsm.opts.min_blob_bytes;
                let start = match parse_record_key(key) {
                    Some(_) if self.blobs && v.len() >= large => Head::len(v),
                    _ => 0,
                };
                if !self.blobs || v.len() - start < large {
                    return self.add_raw(key, ts, Raw::Put(v));
                }
                let p = self.blob_out(&v[start..])?;
                self.add_raw(key, ts, Raw::Blob(&[&v[..start], &p].concat()))
            }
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
                        file: Arc::new(OpenFile::new(num, file.clone(), self.lsm.cache.clone())),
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
        if let Raw::Blob(v) = raw
            && let (start, p) = split_blob(v)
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
            read_blob(&file.file, p, &mut v)?;
            let np = self.blob_out(&v)?;
            self.buf = v;
            return self.add_raw(key, ts, Raw::Blob(&[start, &np].concat()));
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
    pub(super) fn cut(&mut self) -> Result<()> {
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
    pub(super) lsm: &'a Lsm,
    pub(super) id: u64,
    /// The level the first input comes from, and the level written.
    pub(super) from: usize,
    pub(super) out: usize,
    /// Runs from `from` (newest first), then the runs of `out` they
    /// overlap.
    pub(super) inputs: Vec<Arc<Run>>,
    /// Whether nothing older for these keys lies below `out`, so
    /// tombstones can go.
    pub(super) bottom: bool,
    /// One run moving down a level as it is.
    pub(super) trivial: bool,
    pub(super) _shared: std::sync::RwLockReadGuard<'a, ()>,
}

impl Compaction<'_> {
    /// About how much [`Compaction::finish`] writes: what it reads, or
    /// nothing if a run only moves down a level. Leaves out large values,
    /// which are in files of their own. For tests that give a
    /// compaction its time on a simulated disk.
    pub fn input_bytes(&self) -> u64 {
        if self.trivial {
            0
        } else {
            self.inputs.iter().map(|r| r.size).sum()
        }
    }

    pub fn finish(self) -> Result<()> {
        let lsm = self.lsm;
        let (from, out, bottom) = (self.from, self.out, self.bottom);
        let new = if self.trivial {
            self.inputs.clone()
        } else {
            // Collect blob files at least half garbage: copy the values the
            // inputs still point to into this output's own blob file.
            let relocate: Set<u64> = {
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
            let mut keep = Retain::new(lsm.horizons(), bottom);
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
        lsm.commit(install)?;
        if self.trivial {
            return Ok(());
        }
        lsm.stats
            .compacted_bytes
            .fetch_add(new_bytes(&new, inputs), Ordering::Relaxed);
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
