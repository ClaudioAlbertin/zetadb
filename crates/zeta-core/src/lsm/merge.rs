//! Cursors over memtables, runs and levels, and the merge of many of them
//! into one order, dropping the versions nobody can read.

use std::ops::Bound;
use std::sync::Arc;

use crate::error::Result;

use super::Prefix;
use super::memtable::{Entry, Memtable};
use super::run;
use super::run::{Parts, Raw, Run, RunCursor};

/// Reads a memtable a chunk at a time, so no lock is held between chunks.
pub(super) struct MemCursor<'a> {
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
    pub(super) fn new(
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
                    self.hi = Bound::Excluded(k.to_vec());
                } else {
                    self.lo = Bound::Excluded(k.to_vec());
                }
            }
            self.buf.extend(chunk);
        }
        self.cur = self.buf.pop_front();
    }
}

/// A positioned cursor: `key` is `None` once it is past the end; `value`
/// is `None` for a tombstone.
pub(super) trait Cursor {
    fn key(&self) -> Option<&[u8]>;
    fn value(&self) -> Option<Parts<'_>>;
    /// As much of the value as is there without `resolve`.
    fn start(&self) -> Option<&[u8]> {
        Some(self.value()?.0)
    }
    /// Prepare `value` for the current entry (read a blob value).
    fn resolve(&mut self) -> Result<()> {
        Ok(())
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
    fn value(&self) -> Option<Parts<'_>> {
        RunCursor::value(self)
    }
    fn start(&self) -> Option<&[u8]> {
        RunCursor::start(self)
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
pub(super) struct LevelCursor<'a> {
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
    pub(super) fn new(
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

pub(super) enum Source<'a> {
    Mem(MemCursor<'a>),
    Run(RunCursor<'a>),
    Level(LevelCursor<'a>),
}

impl Cursor for Source<'_> {
    fn key(&self) -> Option<&[u8]> {
        match self {
            Source::Mem(m) => m.cur.as_ref().map(|(k, _, _)| &k[..]),
            Source::Run(r) => r.key(),
            Source::Level(l) => l.cur.as_ref()?.key(),
        }
    }
    fn value(&self) -> Option<Parts<'_>> {
        match self {
            Source::Mem(m) => Some((m.cur.as_ref()?.2.as_deref()?, &[])),
            Source::Run(r) => r.value(),
            Source::Level(l) => l.cur.as_ref()?.value(),
        }
    }
    fn start(&self) -> Option<&[u8]> {
        match self {
            Source::Mem(m) => m.cur.as_ref()?.2.as_deref(),
            Source::Run(r) => r.start(),
            Source::Level(l) => l.cur.as_ref()?.start(),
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

/// From when on a flush or compaction keeps what a read at a timestamp needs.
pub(super) struct Horizons {
    pub(super) all: u64,
    /// The same for keys with these prefixes, if that is earlier.
    pub(super) held: crate::map::Map<Prefix, u64>,
}

impl Horizons {
    pub(super) fn of(&self, key: &[u8]) -> u64 {
        let held = key.first_chunk().and_then(|p| self.held.get(p));
        held.map_or(self.all, |h| self.all.min(*h))
    }
}

/// Which versions a compaction keeps (R-STOR-4): of each key, every version
/// newer than the horizon, and the newest at or below it, unless that is a
/// tombstone with nothing older below the output.
pub(super) struct Retain {
    horizons: Horizons,
    bottom: bool,
    key: Vec<u8>,
    /// This key's.
    horizon: u64,
    started: bool,
    /// Whether this key's newest version at or below the horizon passed.
    floor_seen: bool,
}

impl Retain {
    pub(super) fn new(horizons: Horizons, bottom: bool) -> Retain {
        Retain {
            horizons,
            bottom,
            key: Vec::new(),
            horizon: 0,
            started: false,
            floor_seen: false,
        }
    }

    /// Whether to keep this version; versions come by key, newest first.
    pub(super) fn keep(&mut self, key: &[u8], ts: u64, tombstone: bool) -> bool {
        if !self.started || key != self.key.as_slice() {
            // Most have the prefix of the one before.
            let prefix = |k: &[u8]| k.first_chunk::<{ size_of::<Prefix>() }>().copied();
            if !self.started || prefix(key) != prefix(&self.key) {
                self.horizon = self.horizons.of(key);
            }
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
/// visits every version, by key and then newest first. All of a source's
/// versions of a key are newer than those of the next, as reads take it too:
/// one that is not was replaced ([`super::Lsm::install_range`]), and is left
/// out.
pub(super) struct Merge<C: Cursor> {
    sources: Vec<C>,
    reverse: bool,
    versions: bool,
    /// The last key visited, reused to avoid an allocation per entry.
    last: Vec<u8>,
    /// The timestamp of the last version visited.
    last_ts: Option<u64>,
}

impl<C: Cursor> Merge<C> {
    pub(super) fn new(mut sources: Vec<C>, reverse: bool, versions: bool) -> Result<Self> {
        assert!(!(reverse && versions), "versions merge forward");
        for s in &mut sources {
            s.advance()?;
        }
        Ok(Merge {
            sources,
            reverse,
            versions,
            last: Vec::new(),
            last_ts: None,
        })
    }

    /// Visit the next entry with `f(key, value or None for a tombstone)`.
    /// Returns `None` once all sources are exhausted.
    pub(super) fn next_with<R>(
        &mut self,
        f: impl FnOnce(&[u8], u64, Option<Parts<'_>>) -> R,
    ) -> Result<Option<R>> {
        let all = |_: &C| Ok(true);
        self.next_entry(all, |c, _| {
            f(c.key().expect("positioned"), c.ts(), c.value())
        })
    }

    /// As `next_with`, but a value that `want` refuses, by its key and as much
    /// of it as is at hand, is not read further. `f` is told whether it was
    /// wanted, and if not has only that much of it.
    pub(super) fn next_wanted<R>(
        &mut self,
        want: impl FnOnce(&[u8], &[u8]) -> Result<bool>,
        f: impl FnOnce(&[u8], Option<Parts<'_>>, bool) -> R,
    ) -> Result<Option<R>> {
        let want = |c: &C| match c.start() {
            Some(v) => want(c.key().expect("positioned"), v),
            None => Ok(true),
        };
        self.next_entry(want, |c, wanted| {
            let v = if wanted {
                c.value()
            } else {
                c.start().map(|v| (v, &[][..]))
            };
            f(c.key().expect("positioned"), v, wanted)
        })
    }

    /// The source with the next entry.
    fn best(&self) -> Option<usize> {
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
        best
    }

    /// Visit the next entry with `f`, after its value was resolved if `resolve`
    /// says so.
    fn next_entry<R>(
        &mut self,
        resolve: impl FnOnce(&C) -> Result<bool>,
        f: impl FnOnce(&C, bool) -> R,
    ) -> Result<Option<R>> {
        let b = loop {
            let Some(b) = self.best() else {
                return Ok(None);
            };
            let s = &mut self.sources[b];
            // A version that a newer source replaced.
            if self.versions
                && self.last_ts.is_some_and(|ts| s.ts() >= ts)
                && s.key() == Some(self.last.as_slice())
            {
                s.advance()?;
                continue;
            }
            break b;
        };
        let resolve = resolve(&self.sources[b])?;
        if resolve {
            self.sources[b].resolve()?;
        }
        let winner = &self.sources[b];
        let key = winner.key().expect("best is positioned");
        let ts = winner.ts();
        let out = f(winner, resolve);
        self.last.clear();
        self.last.extend_from_slice(key);
        self.last_ts = Some(ts);
        if self.versions {
            // Its older versions come next, and then those of the others.
            self.sources[b].advance()?;
            return Ok(Some(out));
        }
        // Advance every source positioned at the same key.
        for s in &mut self.sources {
            if s.key() == Some(self.last.as_slice()) {
                s.advance()?;
            }
        }
        Ok(Some(out))
    }
}

impl Merge<RunCursor<'_>> {
    /// As `next_with`, with the entry's timestamp and the entry as
    /// stored: blob pointers unread.
    pub(super) fn next_raw<R>(
        &mut self,
        f: impl FnOnce(&[u8], u64, Raw<'_>) -> R,
    ) -> Result<Option<R>> {
        let none = |_: &RunCursor<'_>| Ok(false);
        self.next_entry(none, |c, _| {
            f(
                c.key().expect("positioned"),
                c.ts().expect("positioned"),
                c.raw().expect("positioned"),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A shard that is read at an old timestamp keeps its old versions, and
    /// those before and after it do not.
    // spec: R-STOR-4, R-PART-8
    #[test]
    fn each_shard_keeps_what_its_own_horizon_asks_for() {
        let held = [(*b"bbbb", 5)].into_iter().collect();
        let mut retain = Retain::new(Horizons { all: 20, held }, false);
        let keys = ["aaaa1", "aaaa2", "bbbb1", "bbbb2", "cc", "cccc1", "cccc2"];
        for key in keys {
            let kept: Vec<u64> = [30, 10, 6, 4, 2]
                .into_iter()
                .filter(|ts| retain.keep(key.as_bytes(), *ts, false))
                .collect();
            let want: &[u64] = match key.starts_with("bbbb") {
                true => &[30, 10, 6, 4],
                false => &[30, 10],
            };
            assert_eq!(kept, want, "{key}");
        }
    }
}
