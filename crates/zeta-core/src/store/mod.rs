//! The ordered byte store under [`crate::Db`], with two engines behind one
//! interface (SPEC Q-5):
//! - [`btree`]: redb, a copy-on-write B-tree in one file. Each commit can be
//!   made durable on its own.
//! - [`crate::lsm`]: Zeta's log-structured engine, for replicated nodes. It
//!   has no write-ahead log of its own (the Raft log is one) and makes state
//!   durable in the background, never blocking writes (E-0042).

pub mod btree;

use std::ops::Bound;
use std::sync::Arc;

use crate::error::Result;
use crate::lsm::{self, Lsm, LsmOptions};
use crate::vfs::Vfs;
use btree::BTree;

#[derive(Clone, Debug)]
pub struct StoreOptions {
    pub cache_bytes: usize,
    /// redb's quick-repair: saves allocator state on every commit so that
    /// recovery after a crash does not walk the whole database. Costs commit
    /// latency; keeps recovery time bounded (see EVOLUTION).
    pub quick_repair: bool,
    /// Make every commit durable (fsync). When false, commits are atomic and
    /// visible but not durable until the next checkpoint; a crash rolls back
    /// to the last durable state. Replicated nodes use this: the Raft log is
    /// the write-ahead log (E-0034). The log-structured engine never syncs
    /// commits.
    pub sync_commits: bool,
}

pub enum Store {
    BTree(BTree),
    Lsm(Lsm),
}

impl Store {
    pub fn open_lsm(vfs: Arc<dyn Vfs>, prefix: &str, opts: LsmOptions) -> Result<Store> {
        Ok(Store::Lsm(Lsm::open(vfs, prefix, opts)?))
    }

    pub fn read(&self) -> Result<ReadView> {
        Ok(match self {
            Store::BTree(s) => ReadView::BTree(s.read()?),
            Store::Lsm(s) => ReadView::Lsm(s.read()),
        })
    }

    /// Run `f` as one atomic write. If `f` fails, nothing is written.
    pub fn write<T>(&self, f: impl FnOnce(&mut WriteView<'_>) -> Result<T>) -> Result<T> {
        match self {
            Store::BTree(s) => s.write(f),
            Store::Lsm(s) => s.write(|w| f(&mut WriteView::Lsm(w))),
        }
    }

    /// Replace everything with what `f` writes, durably, as the state at
    /// `tag`.
    pub fn replace_all(
        &self,
        tag: u64,
        f: impl FnOnce(&mut WriteView<'_>) -> Result<()>,
    ) -> Result<()> {
        match self {
            Store::BTree(s) => s.replace_all(f),
            Store::Lsm(s) => s.replace_all(tag, |w| f(&mut WriteView::Lsm(w))),
        }
    }

    /// Backpressure, before a write: wait until the engine has room. The
    /// log-structured engine flushes here if background work fell behind.
    pub fn make_room(&self) -> Result<()> {
        match self {
            Store::BTree(_) => Ok(()),
            Store::Lsm(s) => s.make_room(),
        }
    }

    /// Note that the state now reflects `tag`. The log-structured engine
    /// freezes its memtable here once it is full. Infallible, so a write
    /// that succeeded is never reported as failed.
    pub fn written(&self, tag: u64) {
        if let Store::Lsm(s) = self
            && s.active_bytes() >= s.memtable_bytes()
        {
            s.freeze(tag);
        }
    }

    /// Start making the state at `tag` durable. Returns the newest tag
    /// already durable: `tag` itself for the B-tree, which syncs at once;
    /// possibly older for the log-structured engine, which flushes in the
    /// background.
    pub fn checkpoint(&self, tag: u64) -> Result<u64> {
        match self {
            Store::BTree(s) => {
                s.checkpoint()?;
                Ok(tag)
            }
            Store::Lsm(s) => {
                // While an earlier freeze still waits for its flush, another
                // would only add a small memtable: let the flush finish.
                if s.frozen() == 0 {
                    s.freeze(tag);
                }
                Ok(s.durable_tag())
            }
        }
    }

    /// The newest tag that survives a crash, if the engine tracks it.
    pub fn durable_tag(&self) -> Option<u64> {
        match self {
            Store::BTree(_) => None,
            Store::Lsm(s) => Some(s.durable_tag()),
        }
    }

    /// One unit of background work. Returns whether there was any.
    pub fn background_work(&self) -> Result<bool> {
        match self {
            Store::BTree(_) => Ok(false),
            Store::Lsm(s) => s.background_work(),
        }
    }
}

pub enum ReadView {
    BTree(btree::ReadView),
    Lsm(lsm::ReadView),
}

impl ReadView {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self {
            ReadView::BTree(v) => v.get(key),
            ReadView::Lsm(v) => v.get(key),
        }
    }

    /// Visit entries within the bounds in order (or reverse order) until
    /// `f` returns `Ok(false)`.
    pub fn scan(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        match self {
            ReadView::BTree(v) => v.scan(lo, hi, reverse, f),
            ReadView::Lsm(v) => v.scan(lo, hi, reverse, f),
        }
    }
}

pub enum WriteView<'a> {
    BTree(btree::WriteView<'a>),
    Lsm(&'a mut lsm::WriteView),
}

impl WriteView<'_> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self {
            WriteView::BTree(v) => v.get(key),
            WriteView::Lsm(v) => v.get(key),
        }
    }

    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        match self {
            WriteView::BTree(v) => v.insert(key, value),
            WriteView::Lsm(v) => v.insert(key, value),
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        match self {
            WriteView::BTree(v) => v.remove(key),
            WriteView::Lsm(v) => v.remove(key),
        }
    }
}
