//! The provisional storage engine: one ordered byte table in redb.
//!
//! All redb usage is confined to this module, so the engine can be replaced
//! (SPEC Q-5) without touching the data model code.

use std::ops::Bound;
use std::path::Path;

use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, StorageBackend, TableDefinition,
};

use crate::error::{Error, Result};

const KV: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

fn se(e: impl std::fmt::Display) -> Error {
    Error::Storage(e.to_string())
}

#[derive(Clone, Debug)]
pub struct StoreOptions {
    pub cache_bytes: usize,
    /// redb's quick-repair: saves allocator state on every commit so that
    /// recovery after a crash does not walk the whole database. Costs commit
    /// latency; keeps recovery time bounded (see EVOLUTION).
    pub quick_repair: bool,
    /// Make every commit durable (fsync). When false, commits are atomic and
    /// visible but not durable until the next [`Store::checkpoint`]; a crash
    /// rolls back to the last durable commit. Replicated nodes use this: the
    /// Raft log is the write-ahead log (E-0034).
    pub sync_commits: bool,
}

pub struct Store {
    db: Database,
    quick_repair: bool,
    sync_commits: bool,
}

impl Store {
    pub fn open_file(path: &Path, opts: &StoreOptions) -> Result<Store> {
        let db = Database::builder()
            .set_cache_size(opts.cache_bytes)
            .create(path)
            .map_err(se)?;
        Self::init(db, opts)
    }

    pub fn open_backend(backend: impl StorageBackend, opts: &StoreOptions) -> Result<Store> {
        let db = Database::builder()
            .set_cache_size(opts.cache_bytes)
            .create_with_backend(backend)
            .map_err(se)?;
        Self::init(db, opts)
    }

    fn init(db: Database, opts: &StoreOptions) -> Result<Store> {
        let store = Store {
            db,
            quick_repair: opts.quick_repair,
            sync_commits: opts.sync_commits,
        };
        store.checkpoint()?;
        Ok(store)
    }

    pub fn read(&self) -> Result<ReadView> {
        let tx = self.db.begin_read().map_err(se)?;
        let table = tx.open_table(KV).map_err(se)?;
        Ok(ReadView { table })
    }

    /// Run `f` in one atomic write transaction, durable if `sync_commits`.
    /// If `f` fails the transaction is rolled back.
    pub fn write<T>(&self, f: impl FnOnce(&mut WriteView<'_>) -> Result<T>) -> Result<T> {
        self.write_with(self.sync_commits, f)
    }

    /// Replace the whole table with what `f` inserts, durably.
    pub fn replace_all(&self, f: impl FnOnce(&mut WriteView<'_>) -> Result<()>) -> Result<()> {
        let mut tx = self.db.begin_write().map_err(se)?;
        tx.set_durability(Durability::Immediate).map_err(se)?;
        tx.set_quick_repair(self.quick_repair);
        tx.delete_table(KV).map_err(se)?;
        {
            let table = tx.open_table(KV).map_err(se)?;
            let mut view = WriteView { table };
            f(&mut view)?;
        }
        tx.commit().map_err(se)?;
        Ok(())
    }

    /// Make every earlier commit durable.
    pub fn checkpoint(&self) -> Result<()> {
        self.write_with(true, |_| Ok(()))
    }

    fn write_with<T>(
        &self,
        durable: bool,
        f: impl FnOnce(&mut WriteView<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut tx = self.db.begin_write().map_err(se)?;
        if durable {
            tx.set_durability(Durability::Immediate).map_err(se)?;
            tx.set_quick_repair(self.quick_repair);
        } else {
            tx.set_durability(Durability::None).map_err(se)?;
        }
        let out = {
            let table = tx.open_table(KV).map_err(se)?;
            let mut view = WriteView { table };
            f(&mut view)?
        };
        tx.commit().map_err(se)?;
        Ok(out)
    }
}

type RangeEntry<'a> = std::result::Result<
    (
        redb::AccessGuard<'a, &'static [u8]>,
        redb::AccessGuard<'a, &'static [u8]>,
    ),
    redb::StorageError,
>;

pub struct ReadView {
    table: redb::ReadOnlyTable<&'static [u8], &'static [u8]>,
}

impl ReadView {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.table.get(key).map_err(se)?.map(|g| g.value().to_vec()))
    }

    /// Visit entries in `[lo, hi]` in order (or reverse order) until `f`
    /// returns `Ok(false)`.
    pub fn scan(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
        mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        if let (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) =
            (lo, hi)
            && a > b
        {
            return Ok(());
        }
        let range = self.table.range((lo, hi)).map_err(se)?;
        let mut visit = |e: RangeEntry| -> Result<bool> {
            let (k, v) = e.map_err(se)?;
            f(k.value(), v.value())
        };
        if reverse {
            for e in range.rev() {
                if !visit(e)? {
                    break;
                }
            }
        } else {
            for e in range {
                if !visit(e)? {
                    break;
                }
            }
        }
        Ok(())
    }
}

pub struct WriteView<'txn> {
    table: redb::Table<'txn, &'static [u8], &'static [u8]>,
}

impl WriteView<'_> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.table.get(key).map_err(se)?.map(|g| g.value().to_vec()))
    }

    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.table.insert(key, value).map_err(se)?;
        Ok(())
    }

    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        self.table.remove(key).map_err(se)?;
        Ok(())
    }

    pub fn scan_prefix(
        &self,
        prefix: &[u8],
        mut f: impl FnMut(&[u8], &[u8]) -> Result<()>,
    ) -> Result<()> {
        for e in self.table.range(prefix..).map_err(se)? {
            let (k, v) = e.map_err(se)?;
            if !k.value().starts_with(prefix) {
                break;
            }
            f(k.value(), v.value())?;
        }
        Ok(())
    }
}
