//! The replicated state machine's database: the data model (SPEC §2, §3.1)
//! on top of the log-structured engine ([`crate::lsm`]).
//!
//! Durability comes from the Raft log (E-0034): writes carry the log index
//! they apply, stored in the same commit, and after a crash the database
//! holds the state as of [`Db::applied_index`], which may be older than the
//! last write. The caller replays the log from there.
//!
//! Concurrency: reads run concurrently on snapshots. Writes are serialized by
//! one writer lock; callers batch many operations into one commit
//! ([`Db::write_batch_at`]).

use std::ops::Bound;
use std::sync::{Arc, Mutex, RwLock};

use crate::catalog::{Catalog, IndexMeta, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout::{self, PREFIX_LEN, PRIMARY_INDEX, SEP};
use crate::limits::*;
use crate::lsm::{Lsm, LsmOptions, ReadView, WriteView};
use crate::record::StoredRecord;
use crate::session::{self, Admission, Remembered, Sessions};
use crate::tuple::Tuple;
use crate::types::*;
use crate::vfs::Vfs;

pub type DbOptions = LsmOptions;

pub struct Db {
    store: Lsm,
    /// The state pinned for a snapshot being sent, and its applied index.
    pinned: Mutex<Option<(u64, ReadView)>>,
    /// The memtable is frozen (so later made durable) only at applied
    /// indexes up to here: see [`Db::limit_freezes_to`].
    freeze_limit: std::sync::atomic::AtomicU64,
    catalog: RwLock<Arc<Catalog>>,
    /// Held for the duration of every write.
    writer: Mutex<WriterState>,
}

struct WriterState {
    /// Client sessions (R-API-6), indexed from their headers.
    sessions: Sessions,
    /// The last version assigned.
    last_version: u64,
    /// The last replicated log index applied (0 outside replication).
    applied: u64,
}

const LAST_VERSION: &str = "last_version";
const SESSION_CLOCK: &str = "session_clock";
const APPLIED_INDEX: &str = "applied_index";

impl Db {
    /// How far behind the storage engine is, for write pacing (R-LAT-4).
    pub fn storage_debt(&self) -> crate::lsm::pace::Debt {
        self.store.debt()
    }

    /// Open the database on files named `prefix-*` in `vfs`. After a crash
    /// it holds the state as of [`Db::applied_index`]: the caller replays
    /// the log from there.
    pub fn open(vfs: Arc<dyn Vfs>, prefix: &str, opts: DbOptions) -> Result<Db> {
        let store = Lsm::open(vfs, prefix, opts)?;
        let (catalog, state) = load_state(&store)?;
        // Each flushed memtable ends with the write that recorded its tag.
        let t = store.durable_tag();
        if t != state.applied {
            return Err(Error::Corruption(format!(
                "durable state is at index {t} but records index {}",
                state.applied
            )));
        }
        Ok(Db {
            store,
            pinned: Mutex::new(None),
            freeze_limit: std::sync::atomic::AtomicU64::new(u64::MAX),
            catalog: RwLock::new(Arc::new(catalog)),
            writer: Mutex::new(state),
        })
    }

    /// Pin the state as of the last applied index for a snapshot that
    /// followers fetch in chunks ([`Db::snapshot_chunk`]), and return that
    /// index. A pinned state at `min_index` or later is reused, so a
    /// follower part way through fetching it can go on. One state is
    /// pinned at a time; it keeps the runs and memtables it reads alive
    /// until [`Db::unpin_snapshot`].
    pub fn pin_snapshot(&self, min_index: u64) -> Result<u64> {
        let mut pinned = self.pinned.lock().expect("pinned lock poisoned");
        if let Some((index, _)) = pinned.as_ref()
            && *index >= min_index
        {
            return Ok(*index);
        }
        let view = self.store.read();
        let index = view_applied(&view)?;
        *pinned = Some((index, view));
        Ok(index)
    }

    /// Release the pinned snapshot state, if any.
    pub fn unpin_snapshot(&self) {
        *self.pinned.lock().expect("pinned lock poisoned") = None;
    }

    /// The index of the pinned snapshot state, if any.
    pub fn pinned_snapshot(&self) -> Option<u64> {
        self.pinned
            .lock()
            .expect("pinned lock poisoned")
            .as_ref()
            .map(|(i, _)| *i)
    }

    /// The next chunk of the snapshot pinned at `index`: the entries after
    /// key `after` (from the start if `None`), at least one and about
    /// `max_bytes` in all. `None` if that state is no longer pinned.
    pub fn snapshot_chunk(
        &self,
        index: u64,
        after: Option<&[u8]>,
        max_bytes: usize,
    ) -> Result<Option<SnapshotChunk>> {
        let view = {
            let pinned = self.pinned.lock().expect("pinned lock poisoned");
            match pinned.as_ref() {
                Some((i, v)) if *i == index => v.clone(),
                _ => return Ok(None),
            }
        };
        let mut data = Vec::new();
        let mut last: Option<Vec<u8>> = None;
        let mut done = true;
        let lo = after.map_or(Bound::Unbounded, Bound::Excluded);
        view.scan(lo, Bound::Unbounded, false, |k, v| {
            if !data.is_empty() && data.len() >= max_bytes {
                done = false;
                return Ok(false);
            }
            push_pair(&mut data, k, v);
            last = Some(k.to_vec());
            Ok(true)
        })?;
        Ok(Some(SnapshotChunk { data, last, done }))
    }

    /// Start receiving a snapshot taken at log index `index` (term `term`).
    /// Its entries go straight into new runs as they arrive, so memory
    /// stays bounded and installing it is one cheap commit.
    pub fn begin_snapshot_stage(&self, index: u64, term: u64) -> SnapshotStage {
        // The installed state records where it came from; these replace the
        // sender's own values.
        let mut overrides = vec![
            (
                layout::meta_key(APPLIED_INDEX),
                index.to_be_bytes().to_vec(),
            ),
            (
                layout::meta_key(SNAPSHOT),
                [index.to_be_bytes(), term.to_be_bytes()].concat(),
            ),
        ];
        overrides.sort();
        SnapshotStage {
            index,
            sink: self.store.run_sink(),
            overrides,
            bytes: 0,
            done: false,
        }
    }

    /// Append the next chunk of a snapshot to `stage`; `last` says the
    /// snapshot ends with it. Malformed entries, or keys not strictly after
    /// those already received, are refused as corruption before anything
    /// is written.
    pub fn append_snapshot_chunk(
        &self,
        stage: &mut SnapshotStage,
        data: &[u8],
        last: bool,
    ) -> Result<()> {
        if stage.done {
            return Err(Error::InvalidArgument("the snapshot is complete".into()));
        }
        let mut prev: Option<&[u8]> = stage.after();
        for_each_pair(data, |k, _| {
            if prev.is_some_and(|p| p >= k) {
                return Err(Error::Corruption("snapshot entries out of order".into()));
            }
            prev = Some(k);
            Ok(())
        })?;
        // Once checked, a write failure leaves the stage unusable: the
        // caller drops it and starts over.
        let sink = &mut stage.sink;
        let overrides = &mut stage.overrides;
        for_each_pair(data, |k, v| {
            while overrides.first().is_some_and(|(ok, _)| ok.as_slice() < k) {
                let (ok, ov) = overrides.remove(0);
                self.store.sink_put(sink, &ok, &ov)?;
            }
            if overrides.first().is_some_and(|(ok, _)| ok.as_slice() == k) {
                let (ok, ov) = overrides.remove(0);
                self.store.sink_put(sink, &ok, &ov)
            } else {
                self.store.sink_put(sink, k, v)
            }
        })?;
        if last {
            for (ok, ov) in std::mem::take(overrides) {
                self.store.sink_put(sink, &ok, &ov)?;
            }
        }
        stage.bytes += data.len() as u64;
        stage.done = last;
        Ok(())
    }

    /// Replace the whole database with a fully received snapshot, durably.
    pub fn install_snapshot_stage(&self, stage: SnapshotStage) -> Result<()> {
        if !stage.done {
            return Err(Error::InvalidArgument("the snapshot is incomplete".into()));
        }
        let index = stage.index;
        let mut w = self.lock_writer();
        self.store.install_sink(index, stage.sink)?;
        let (catalog, state) = load_state(&self.store)?;
        assert_eq!(state.applied, index, "snapshot install records its index");
        *self.catalog.write().expect("catalog lock poisoned") = Arc::new(catalog);
        *w = state;
        Ok(())
    }

    /// The whole database as of the last applied index, in one piece: the
    /// index and the data. For tests and tools; replicas send snapshots in
    /// chunks.
    pub fn export_snapshot(&self) -> Result<(u64, Vec<u8>)> {
        let view = self.store.read();
        let applied = view_applied(&view)?;
        let mut out = vec![SNAPSHOT_FORMAT];
        view.scan(Bound::Unbounded, Bound::Unbounded, false, |k, v| {
            push_pair(&mut out, k, v);
            Ok(true)
        })?;
        Ok((applied, out))
    }

    /// Replace the whole database with an [`Db::export_snapshot`] taken at
    /// log index `index` (term `term`), durably.
    pub fn import_snapshot(&self, data: &[u8], index: u64, term: u64) -> Result<()> {
        if data.first() != Some(&SNAPSHOT_FORMAT) {
            return Err(Error::Corruption("malformed snapshot".into()));
        }
        let mut stage = self.begin_snapshot_stage(index, term);
        self.append_snapshot_chunk(&mut stage, &data[1..], true)?;
        self.install_snapshot_stage(stage)
    }

    /// The (index, term) of the last snapshot imported, if any.
    pub fn last_snapshot(&self) -> Result<Option<(u64, u64)>> {
        let view = self.store.read();
        Ok(match view.get(&layout::meta_key(SNAPSHOT))? {
            Some(b) if b.len() == 16 => Some((
                u64::from_be_bytes(b[..8].try_into().expect("8 bytes")),
                u64::from_be_bytes(b[8..].try_into().expect("8 bytes")),
            )),
            Some(_) => return Err(Error::Corruption("bad snapshot meta".into())),
            None => None,
        })
    }
}

/// Snapshots larger than this are refused until streaming snapshots exist
/// (ROADMAP: stage 3).
pub const MAX_SNAPSHOT_BYTES: usize = 256 << 20;
const SNAPSHOT_FORMAT: u8 = 1;
const SNAPSHOT: &str = "snapshot";

/// Part of a snapshot ([`Db::snapshot_chunk`]): entries in key order,
/// encoded as `u32` length and key, then `u32` length and value, the last
/// key, and whether the snapshot ends here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotChunk {
    pub data: Vec<u8>,
    pub last: Option<Vec<u8>>,
    pub done: bool,
}

/// A snapshot being received ([`Db::begin_snapshot_stage`]): chunks are
/// checked and written into new runs until the last one. Dropped before
/// it is installed, it removes what it wrote.
pub struct SnapshotStage {
    index: u64,
    sink: crate::lsm::RunSink,
    /// Meta entries the installed state takes from the snapshot's own index
    /// and term, in key order, not yet written.
    overrides: Vec<(Vec<u8>, Vec<u8>)>,
    bytes: u64,
    done: bool,
}

impl SnapshotStage {
    /// The log index the snapshot was taken at.
    pub fn index(&self) -> u64 {
        self.index
    }

    /// The last key received: the next chunk starts after it. (An override
    /// written in its place has the same key.)
    pub fn after(&self) -> Option<&[u8]> {
        self.sink.last()
    }

    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Bytes of entries received so far.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

fn push_pair(out: &mut Vec<u8>, k: &[u8], v: &[u8]) {
    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
    out.extend_from_slice(k);
    out.extend_from_slice(&(v.len() as u32).to_le_bytes());
    out.extend_from_slice(v);
}

/// Call `f` on each (key, value) of snapshot data, refusing malformed data.
fn for_each_pair<'a>(
    mut data: &'a [u8],
    mut f: impl FnMut(&'a [u8], &'a [u8]) -> Result<()>,
) -> Result<()> {
    fn bad() -> Error {
        Error::Corruption("malformed snapshot".into())
    }
    fn take<'a>(data: &mut &'a [u8]) -> Result<&'a [u8]> {
        let (l, r) = data.split_at_checked(4).ok_or_else(bad)?;
        let l = u32::from_le_bytes(l.try_into().map_err(|_| bad())?) as usize;
        let (v, r) = r.split_at_checked(l).ok_or_else(bad)?;
        *data = r;
        Ok(v)
    }
    while !data.is_empty() {
        let k = take(&mut data)?;
        let v = take(&mut data)?;
        f(k, v)?;
    }
    Ok(())
}

/// The applied index a read view holds.
fn view_applied(view: &ReadView) -> Result<u64> {
    Ok(match view.get(&layout::meta_key(APPLIED_INDEX))? {
        Some(b) => u64::from_be_bytes(
            b.try_into()
                .map_err(|_| Error::Corruption("bad applied_index".into()))?,
        ),
        None => 0,
    })
}

fn load_state(store: &Lsm) -> Result<(Catalog, WriterState)> {
    {
        let view = store.read();
        let mut catalog = Catalog::default();
        let p = layout::prefix(layout::SYSTEM_KS, layout::CATALOG_INDEX);
        let mut end = p.clone();
        end.push(0xFF);
        view.scan(Bound::Included(&p), Bound::Excluded(&end), false, |_, v| {
            let def = KeyspaceDef::decode(v)?;
            catalog.by_name.insert(def.name.clone(), Arc::new(def));
            Ok(true)
        })?;
        let meta_u64 = |name: &str| -> Result<u64> {
            match view.get(&layout::meta_key(name))? {
                Some(b) => Ok(u64::from_be_bytes(
                    b.try_into()
                        .map_err(|_| Error::Corruption(format!("bad {name}")))?,
                )),
                None => Ok(0),
            }
        };
        let mut sessions = Sessions::default();
        sessions.clock = meta_u64(SESSION_CLOCK)?;
        let p = layout::prefix(layout::SYSTEM_KS, layout::SESSION_INDEX);
        let mut end = p.clone();
        end.push(0xFF);
        view.scan(Bound::Included(&p), Bound::Excluded(&end), false, |k, v| {
            let id = k[PREFIX_LEN..]
                .try_into()
                .map(u128::from_be_bytes)
                .map_err(|_| Error::Corruption("bad session key".into()))?;
            sessions.touch(id, session::decode_header(v)?);
            Ok(true)
        })?;
        let state = WriterState {
            sessions,
            last_version: meta_u64(LAST_VERSION)?,
            applied: meta_u64(APPLIED_INDEX)?,
        };
        Ok((catalog, state))
    }
}

impl Db {
    /// The last version assigned to any write. Versions come from one
    /// counter, so this is the database's logical write clock.
    pub fn last_version(&self) -> u64 {
        self.lock_writer().last_version
    }

    /// The last replicated log index applied. After a crash this is the last
    /// index made durable by a [`Db::checkpoint`].
    pub fn applied_index(&self) -> u64 {
        self.lock_writer().applied
    }

    /// Start making every write so far durable, in the background. Returns
    /// the newest applied index that is already durable: a crash never
    /// loses state up to it.
    pub fn checkpoint(&self) -> Result<u64> {
        let w = self.lock_writer();
        // While an earlier freeze still waits for its flush, another would
        // only add a small memtable: let the flush finish.
        if self.store.frozen() == 0 && w.applied <= self.freeze_limit() {
            self.store.freeze(w.applied);
        }
        Ok(self.store.durable_tag())
    }

    /// Note that the state now reflects log index `i`: freeze the memtable
    /// once it is full. Infallible, so a write that succeeded is never
    /// reported as failed.
    fn written(&self, i: u64) {
        if self.store.active_bytes() >= self.store.memtable_bytes() && i <= self.freeze_limit() {
            self.store.freeze(i);
        }
    }

    /// Never let state past log index `index` become durable, until the
    /// limit is raised: a replica applies entries before its own copy of
    /// the log is durable, and after a crash the state must not be ahead
    /// of the log. The memtable may grow past its size meanwhile, by as
    /// much as the log is behind.
    pub fn limit_freezes_to(&self, index: u64) {
        self.freeze_limit
            .store(index, std::sync::atomic::Ordering::Relaxed);
    }

    fn freeze_limit(&self) -> u64 {
        self.freeze_limit.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// One unit of the storage engine's background work (flushing and
    /// merging). Returns whether there was any. Callers run it on a thread
    /// of their own, or in the simulator at chosen moments.
    pub fn background_work(&self) -> Result<bool> {
        self.store.background_work()
    }

    pub fn catalog(&self) -> Arc<Catalog> {
        self.catalog.read().expect("catalog lock poisoned").clone()
    }

    fn lock_writer(&self) -> std::sync::MutexGuard<'_, WriterState> {
        self.writer.lock().expect("writer lock poisoned")
    }

    // ---- keyspaces and indexes -------------------------------------------

    /// Create a keyspace. Idempotent if a keyspace with exactly these
    /// indexes already exists.
    pub fn create_keyspace(&self, name: &str, indexes: &[IndexDef]) -> Result<()> {
        self.create_keyspace_at(name, indexes, None)
    }

    /// [`Db::create_keyspace`] as the command at replicated log index `at`.
    pub fn create_keyspace_at(
        &self,
        name: &str,
        indexes: &[IndexDef],
        at: Option<u64>,
    ) -> Result<()> {
        validate_name(name)?;
        if indexes.len() > MAX_INDEXES_PER_KEYSPACE {
            return Err(Error::LimitExceeded("indexes per keyspace"));
        }
        for (i, d) in indexes.iter().enumerate() {
            validate_name(&d.name)?;
            if indexes[..i].iter().any(|o| o.name == d.name) {
                return Err(Error::InvalidArgument(format!(
                    "duplicate index name {}",
                    d.name
                )));
            }
        }
        let mut w = self.lock_writer();
        let cat = self.catalog();
        if let Some(existing) = cat.by_name.get(name) {
            let same = existing.indexes.len() == indexes.len()
                && existing
                    .indexes
                    .iter()
                    .zip(indexes)
                    .all(|(a, b)| a.name == b.name && a.unique == b.unique);
            return if same {
                Ok(())
            } else {
                Err(Error::AlreadyExists(name.to_string()))
            };
        }
        let def = KeyspaceDef {
            id: cat.next_keyspace_id(),
            name: name.to_string(),
            indexes: indexes
                .iter()
                .enumerate()
                .map(|(i, d)| IndexMeta {
                    id: i as u16 + 1,
                    name: d.name.clone(),
                    unique: d.unique,
                })
                .collect(),
        };
        self.store.make_room()?;
        self.store.write(|tx| {
            tx.insert(&layout::catalog_key(name), &def.encode())?;
            record_applied(tx, at)
        })?;
        if let Some(i) = at {
            w.applied = i;
            self.written(i);
        }
        self.publish(cat, def);
        Ok(())
    }

    /// Add an index to a keyspace. Metadata only: the index starts empty and
    /// clients populate it with `add_keys` (R-DATA-7). Idempotent if an
    /// identical index exists.
    pub fn create_index(&self, keyspace: &str, index: &IndexDef) -> Result<()> {
        self.create_index_at(keyspace, index, None)
    }

    /// [`Db::create_index`] as the command at replicated log index `at`.
    pub fn create_index_at(&self, keyspace: &str, index: &IndexDef, at: Option<u64>) -> Result<()> {
        validate_name(&index.name)?;
        let mut w = self.lock_writer();
        let cat = self.catalog();
        let ks = cat.get(keyspace)?;
        if let Some(i) = ks.indexes.iter().find(|i| i.name == index.name) {
            return if i.unique == index.unique {
                Ok(())
            } else {
                Err(Error::AlreadyExists(index.name.clone()))
            };
        }
        if ks.indexes.len() >= MAX_INDEXES_PER_KEYSPACE {
            return Err(Error::LimitExceeded("indexes per keyspace"));
        }
        let mut def = (**ks).clone();
        let id = def.indexes.iter().map(|i| i.id).max().unwrap_or(0) + 1;
        def.indexes.push(IndexMeta {
            id,
            name: index.name.clone(),
            unique: index.unique,
        });
        self.store.make_room()?;
        self.store.write(|tx| {
            tx.insert(&layout::catalog_key(keyspace), &def.encode())?;
            record_applied(tx, at)
        })?;
        if let Some(i) = at {
            w.applied = i;
            self.written(i);
        }
        self.publish(cat, def);
        Ok(())
    }

    fn publish(&self, old: Arc<Catalog>, def: KeyspaceDef) {
        let mut cat = (*old).clone();
        cat.by_name.insert(def.name.clone(), Arc::new(def));
        *self.catalog.write().expect("catalog lock poisoned") = Arc::new(cat);
    }

    // ---- writes -----------------------------------------------------------

    /// Apply `ops` in order in one durable commit. Each op succeeds or fails
    /// on its own and sees the effects of earlier ops in the batch. The outer
    /// `Err` means the commit itself failed and nothing was applied.
    pub fn write_batch(&self, ops: &[WriteOp]) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_at(ops, None)
    }

    /// [`Db::write_batch`] as the command at replicated log index `at`.
    pub fn write_batch_at(
        &self,
        ops: &[WriteOp],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_from_at(ops, &[], at)
    }

    /// [`Db::write_batch_at`] for requests sent in client sessions
    /// (R-API-6): `origins` holds one entry per op, or none at all. An op in
    /// a session is executed once; a retry gets the reply it had.
    pub fn write_batch_from_at(
        &self,
        ops: &[WriteOp],
        origins: &[Option<Origin>],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        assert!(
            origins.is_empty() || origins.len() == ops.len(),
            "one origin per op, or none"
        );
        let mut guard = self.lock_writer();
        let cat = self.catalog();
        let mut version = guard.last_version;
        let mut clock = guard.sessions.clock;
        let mut touched = Vec::new();
        self.store.make_room()?;
        let results = self.store.write(|w| {
            let results: Vec<_> = ops
                .iter()
                .enumerate()
                .map(|(i, op)| {
                    let Some(o) = origins.get(i).copied().flatten() else {
                        return apply(w, &cat, op, &mut version);
                    };
                    if !guard.sessions.contains(o.session) {
                        return Err(Error::SessionExpired);
                    }
                    clock += 1;
                    touched.push((o.session, clock));
                    w.insert(
                        &layout::session_key(o.session),
                        &session::encode_header(clock),
                    )?;
                    match session::admit(true, o, read_slot(w, o)?) {
                        Admission::Answer(Remembered::Write(r)) => r,
                        Admission::Answer(Remembered::Txn(_)) => Err(reused()),
                        Admission::Refuse(e) => Err(e),
                        Admission::Execute => {
                            let r = apply(w, &cat, op, &mut version);
                            if !r.as_ref().is_err_and(fatal) {
                                remember(w, o, &Remembered::Write(r.clone()))?;
                            }
                            r
                        }
                    }
                })
                .collect();
            // A storage error inside an op poisons the whole batch.
            if let Some(Err(e @ (Error::Storage(_) | Error::Corruption(_)))) = results
                .iter()
                .find(|r| matches!(r, Err(Error::Storage(_) | Error::Corruption(_))))
            {
                return Err(e.clone());
            }
            if version != guard.last_version {
                w.insert(&layout::meta_key(LAST_VERSION), &version.to_be_bytes())?;
            }
            if clock != guard.sessions.clock {
                w.insert(&layout::meta_key(SESSION_CLOCK), &clock.to_be_bytes())?;
            }
            record_applied(w, at)?;
            Ok(results)
        })?;
        guard.last_version = version;
        guard.sessions.clock = clock;
        for (id, at) in touched {
            guard.sessions.touch(id, at);
        }
        if let Some(i) = at {
            guard.applied = i;
            self.written(i);
        }
        Ok(results)
    }

    /// Apply a transaction (R-TXN-1) in one durable commit: if every
    /// condition holds, its operations in order, all or nothing. The outer
    /// `Err` means the commit itself failed.
    pub fn write_txn(&self, txn: &Txn) -> Result<TxnOutcome> {
        self.write_txn_at(txn, None)?
    }

    /// [`Db::write_txn`] as the command at replicated log index `at`. The
    /// outer error is a storage failure; the inner result is the request's.
    /// A transaction that is aborted, or malformed (empty or over the size
    /// limit), still records `at`.
    pub fn write_txn_at(&self, txn: &Txn, at: Option<u64>) -> Result<Result<TxnOutcome>> {
        self.write_txn_from_at(txn, None, at)
    }

    /// [`Db::write_txn_at`] for a transaction sent in a client session
    /// (R-API-6): executed once; a retry gets the reply it had.
    pub fn write_txn_from_at(
        &self,
        txn: &Txn,
        origin: Option<Origin>,
        at: Option<u64>,
    ) -> Result<Result<TxnOutcome>> {
        let mut guard = self.lock_writer();
        let cat = self.catalog();
        let mut version = guard.last_version;
        let mut clock = guard.sessions.clock;
        self.store.make_room()?;
        let result = self.store.write(|w| {
            let admission = match origin {
                None => Admission::Execute,
                Some(o) if !guard.sessions.contains(o.session) => {
                    Admission::Refuse(Error::SessionExpired)
                }
                Some(o) => session::admit(true, o, read_slot(w, o)?),
            };
            let result = match admission {
                Admission::Answer(Remembered::Txn(r)) => r,
                Admission::Answer(Remembered::Write(_)) => Err(reused()),
                Admission::Refuse(e) => Err(e),
                Admission::Execute => {
                    let r = match crate::model::check_txn(txn) {
                        Err(e) => Err(e),
                        Ok(()) => Ok(txn_in(w, &cat, txn, &mut version)?),
                    };
                    if let Ok(TxnOutcome::Aborted(_)) = r {
                        w.discard();
                        version = guard.last_version;
                    }
                    if let Some(o) = origin {
                        remember(w, o, &Remembered::Txn(r.clone()))?;
                    }
                    r
                }
            };
            if let Some(o) = origin.filter(|o| guard.sessions.contains(o.session)) {
                clock += 1;
                w.insert(
                    &layout::session_key(o.session),
                    &session::encode_header(clock),
                )?;
                w.insert(&layout::meta_key(SESSION_CLOCK), &clock.to_be_bytes())?;
            }
            if version != guard.last_version {
                w.insert(&layout::meta_key(LAST_VERSION), &version.to_be_bytes())?;
            }
            record_applied(w, at)?;
            Ok(result)
        })?;
        guard.last_version = version;
        if clock != guard.sessions.clock {
            let id = origin
                .expect("the clock moves only for a request in a session")
                .session;
            guard.sessions.clock = clock;
            guard.sessions.touch(id, clock);
        }
        if let Some(i) = at {
            guard.applied = i;
            self.written(i);
        }
        Ok(result)
    }

    /// Register a client session (R-API-6), as the command at log index
    /// `at`. Registering a known session only marks it used. When the table
    /// is full, the session used least recently is evicted with its replies.
    pub fn register_session_at(&self, id: u128, at: Option<u64>) -> Result<()> {
        let mut guard = self.lock_writer();
        let clock = guard.sessions.clock + 1;
        let evict = if !guard.sessions.contains(id) && guard.sessions.len() >= MAX_SESSIONS {
            guard.sessions.oldest()
        } else {
            None
        };
        self.store.make_room()?;
        self.store.write(|w| {
            if let Some(old) = evict {
                w.remove(&layout::session_key(old))?;
                let (lo, hi) = (layout::reply_key(old, 0), layout::reply_key(old, u16::MAX));
                let mut slots = Vec::new();
                w.base()
                    .scan(Bound::Included(&lo), Bound::Included(&hi), false, |k, _| {
                        slots.push(k.to_vec());
                        Ok(true)
                    })?;
                for k in slots {
                    w.remove(&k)?;
                }
            }
            w.insert(&layout::session_key(id), &session::encode_header(clock))?;
            w.insert(&layout::meta_key(SESSION_CLOCK), &clock.to_be_bytes())?;
            record_applied(w, at)
        })?;
        if let Some(old) = evict {
            guard.sessions.remove(old);
        }
        guard.sessions.clock = clock;
        guard.sessions.touch(id, clock);
        if let Some(i) = at {
            guard.applied = i;
            self.written(i);
        }
        Ok(())
    }

    /// How many client sessions are registered.
    pub fn sessions(&self) -> usize {
        self.lock_writer().sessions.len()
    }

    /// Convenience: one op in its own commit.
    pub fn write(&self, op: WriteOp) -> Result<WriteOutcome> {
        self.write_batch(std::slice::from_ref(&op))?
            .pop()
            .expect("one result per op")
    }

    // ---- reads ------------------------------------------------------------

    pub fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>> {
        let cat = self.catalog();
        let ks = cat.get(keyspace)?;
        let pk_enc = encode_key(pk)?;
        let view = self.store.read();
        read_record(&view, ks, &pk_enc)
    }

    /// Exact lookup on a unique index.
    pub fn get_by(&self, keyspace: &str, index: &str, key: &Tuple) -> Result<Option<Record>> {
        let cat = self.catalog();
        let ks = cat.get(keyspace)?;
        let idx = ks.index(index)?;
        if !idx.unique {
            return Err(Error::InvalidArgument(format!(
                "get_by needs a unique index; {index} is not unique"
            )));
        }
        let key_enc = key.encode();
        if key_enc.len() > MAX_KEY_BYTES {
            return Err(Error::LimitExceeded("key size"));
        }
        let view = self.store.read();
        match view.get(&layout::unique_entry_key(ks.id, idx.id, &key_enc))? {
            None => Ok(None),
            Some(pk_enc) => match read_record(&view, ks, &pk_enc)? {
                Some(r) => Ok(Some(r)),
                None => Err(Error::Corruption(format!(
                    "index {index} points to a missing record"
                ))),
            },
        }
    }

    pub fn scan(&self, req: &ScanRequest) -> Result<ScanPage> {
        let cat = self.catalog();
        let ks = cat.get(&req.keyspace)?;
        let idx: Option<&IndexMeta> = req.index.as_deref().map(|i| ks.index(i)).transpose()?;
        if req.limit == 0 {
            return Err(Error::InvalidArgument(
                "scan limit must be at least 1".into(),
            ));
        }
        if req.limit > MAX_SCAN_LIMIT {
            return Err(Error::LimitExceeded("scan limit"));
        }
        let index_id = idx.map_or(PRIMARY_INDEX, |i| i.id);
        let (mut lo, mut hi) = layout::storage_bounds(ks.id, index_id, &req.start, &req.end);
        if let Some(c) = &req.cursor {
            if !c.starts_with(&layout::prefix(ks.id, index_id)) {
                return Err(Error::InvalidArgument(
                    "cursor does not belong to this scan".into(),
                ));
            }
            if req.reverse {
                hi = Bound::Excluded(c.clone());
            } else {
                lo = Bound::Excluded(c.clone());
            }
        }
        let view = self.store.read();
        let mut items = Vec::new();
        let mut bytes = 0usize;
        let mut last_key: Option<Vec<u8>> = None;
        let limit = req.limit as usize;
        view.scan(as_ref(&lo), as_ref(&hi), req.reverse, |k, v| {
            let rest = &k[PREFIX_LEN..];
            let item = match idx {
                None => {
                    let pk_enc = &rest[..rest.len() - 1];
                    let pk = Tuple::decode(pk_enc)?;
                    ScanItem {
                        key: pk.clone(),
                        record: to_record(ks, pk, StoredRecord::decode(v)?)?,
                    }
                }
                Some(i) => {
                    let (ikey, used) = Tuple::decode_prefix(rest)?;
                    if rest.get(used) != Some(&SEP) {
                        return Err(Error::Corruption("malformed index entry".into()));
                    }
                    let pk_enc = if i.unique { v } else { &rest[used + 1..] };
                    let record = read_record(&view, ks, pk_enc)?.ok_or_else(|| {
                        Error::Corruption(format!("index {} points to a missing record", i.name))
                    })?;
                    ScanItem { key: ikey, record }
                }
            };
            bytes += item.record.value.len();
            items.push(item);
            last_key = Some(k.to_vec());
            Ok(items.len() < limit && bytes < MAX_SCAN_BYTES)
        })?;
        let full = items.len() >= limit || bytes >= MAX_SCAN_BYTES;
        Ok(ScanPage {
            items,
            cursor: if full { last_key } else { None },
        })
    }
}

fn as_ref(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Included(v) => Bound::Included(v.as_slice()),
        Bound::Excluded(v) => Bound::Excluded(v.as_slice()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn fatal(e: &Error) -> bool {
    matches!(e, Error::Storage(_) | Error::Corruption(_))
}

fn reused() -> Error {
    Error::InvalidArgument("sequence number already used by another kind of request".into())
}

/// The reply in `o`'s slot, with the sequence number it answered.
fn read_slot(w: &WriteView, o: Origin) -> Result<Option<(u64, Remembered)>> {
    w.get(&layout::reply_key(o.session, session::slot(o.seq)))?
        .map(|v| session::decode_reply(&v))
        .transpose()
}

fn remember(w: &mut WriteView, o: Origin, r: &Remembered) -> Result<()> {
    w.insert(
        &layout::reply_key(o.session, session::slot(o.seq)),
        &session::encode_reply(o.seq, r),
    )
}

/// A well-formed transaction within one write. Storage errors are `Err`;
/// everything else is an outcome, and an aborted one leaves writes in `w`
/// for the caller to discard.
fn txn_in(w: &mut WriteView, cat: &Catalog, txn: &Txn, version: &mut u64) -> Result<TxnOutcome> {
    let fatal = |e: &Error| matches!(e, Error::Storage(_) | Error::Corruption(_));
    let mut failed = Vec::new();
    for (i, c) in txn.conditions.iter().enumerate() {
        match condition_version(w, cat, c) {
            Ok(current_version) => {
                if !c.cond.holds(current_version) {
                    failed.push((
                        TxnPart::Condition(i),
                        Error::ConditionFailed { current_version },
                    ));
                }
            }
            Err(e) if fatal(&e) => return Err(e),
            Err(e) => failed.push((TxnPart::Condition(i), e)),
        }
    }
    if !failed.is_empty() {
        return Ok(TxnOutcome::Aborted(failed));
    }
    let mut outcomes = Vec::with_capacity(txn.ops.len());
    for (i, op) in txn.ops.iter().enumerate() {
        match apply(w, cat, op, version) {
            Ok(o) => outcomes.push(o),
            Err(e) if fatal(&e) => return Err(e),
            Err(e) => return Ok(TxnOutcome::Aborted(vec![(TxnPart::Op(i), e)])),
        }
    }
    Ok(TxnOutcome::Committed(outcomes))
}

/// The current version of the record a transaction condition names.
fn condition_version(w: &WriteView, cat: &Catalog, c: &TxnCondition) -> Result<Option<u64>> {
    let ks = cat.get(&c.keyspace)?;
    let pk_enc = match &c.target {
        Target::Pk(pk) => encode_key(pk)?,
        Target::Unique { index, key } => {
            let idx = ks.index(index)?;
            if !idx.unique {
                return Err(Error::InvalidArgument(format!(
                    "a condition by index needs a unique index; {index} is not unique"
                )));
            }
            let key_enc = key.encode();
            if key_enc.len() > MAX_KEY_BYTES {
                return Err(Error::LimitExceeded("key size"));
            }
            match w.get(&layout::unique_entry_key(ks.id, idx.id, &key_enc))? {
                None => return Ok(None),
                Some(pk) => pk,
            }
        }
    };
    match w.get(&layout::record_key(ks.id, &pk_enc))? {
        Some(b) => Ok(Some(StoredRecord::decode(&b)?.version)),
        None if matches!(c.target, Target::Unique { .. }) => Err(Error::Corruption(
            "a unique index entry points to a missing record".into(),
        )),
        None => Ok(None),
    }
}

fn record_applied(w: &mut WriteView, at: Option<u64>) -> Result<()> {
    match at {
        Some(i) => w.insert(&layout::meta_key(APPLIED_INDEX), &i.to_be_bytes()),
        None => Ok(()),
    }
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::InvalidArgument("names must not be empty".into()));
    }
    if name.len() > MAX_NAME_BYTES {
        return Err(Error::LimitExceeded("name length"));
    }
    Ok(())
}

/// Validate and encode a primary or secondary key.
fn encode_key(t: &Tuple) -> Result<Vec<u8>> {
    if t.is_empty() {
        return Err(Error::InvalidArgument(
            "keys need at least one component".into(),
        ));
    }
    let enc = t.encode();
    if enc.len() > MAX_KEY_BYTES {
        return Err(Error::LimitExceeded("key size"));
    }
    Ok(enc)
}

fn read_record(view: &ReadView, ks: &KeyspaceDef, pk_enc: &[u8]) -> Result<Option<Record>> {
    match view.get(&layout::record_key(ks.id, pk_enc))? {
        None => Ok(None),
        Some(b) => Ok(Some(to_record(
            ks,
            Tuple::decode(pk_enc)?,
            StoredRecord::decode(&b)?,
        )?)),
    }
}

fn to_record(ks: &KeyspaceDef, pk: Tuple, s: StoredRecord) -> Result<Record> {
    let mut keys = Vec::with_capacity(s.keys.len());
    for (id, k) in &s.keys {
        keys.push((ks.index_by_id(*id)?.name.clone(), k));
    }
    keys.sort();
    let keys = keys
        .into_iter()
        .map(|(index, k)| {
            Ok(IndexKey {
                index,
                key: Tuple::decode(k)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Record {
        pk,
        value: s.value,
        version: s.version,
        keys,
        counters: s.counters,
    })
}

type KeySet = Vec<(u16, Vec<u8>)>;

/// Validate keys and convert them into a sorted, duplicate-free key set.
fn resolve_keys(ks: &KeyspaceDef, keys: &[IndexKey]) -> Result<KeySet> {
    let mut out = Vec::with_capacity(keys.len());
    for k in keys {
        let idx = ks.index(&k.index)?;
        out.push((idx.id, encode_key(&k.key)?));
    }
    out.sort();
    out.dedup();
    if out.len() > MAX_KEYS_PER_RECORD {
        return Err(Error::LimitExceeded("keys per record"));
    }
    Ok(out)
}

/// Apply one op inside a write transaction. All validation happens before
/// the first mutation, so a failed op leaves no trace.
fn apply(
    w: &mut WriteView,
    cat: &Catalog,
    op: &WriteOp,
    version: &mut u64,
) -> Result<WriteOutcome> {
    let ks = cat.get(op.keyspace())?;
    let (pk, cond) = match op {
        WriteOp::Put { pk, cond, .. }
        | WriteOp::AddKeys { pk, cond, .. }
        | WriteOp::RemoveKeys { pk, cond, .. }
        | WriteOp::Delete { pk, cond, .. }
        | WriteOp::Add { pk, cond, .. } => (pk, cond),
    };
    let pk_enc = encode_key(pk)?;
    // Stateless validation.
    let request_keys = match op {
        WriteOp::Put { value, keys, .. } => {
            if value.len() > MAX_VALUE_BYTES {
                return Err(Error::LimitExceeded("value size"));
            }
            keys.as_ref().map(|k| resolve_keys(ks, k)).transpose()?
        }
        WriteOp::AddKeys { keys, .. } | WriteOp::RemoveKeys { keys, .. } => {
            Some(resolve_keys(ks, keys)?)
        }
        WriteOp::Add { changes, .. } => {
            check_changes(changes)?;
            None
        }
        WriteOp::Delete { .. } => None,
    };
    // Stateful checks.
    let rkey = layout::record_key(ks.id, &pk_enc);
    let current = w
        .get(&rkey)?
        .map(|b| StoredRecord::decode(&b))
        .transpose()?;
    let current_version = current.as_ref().map(|r| r.version);
    if let Some(c) = cond
        && !c.holds(current_version)
    {
        return Err(Error::ConditionFailed { current_version });
    }
    let old_keys: KeySet = current.as_ref().map(|r| r.keys.clone()).unwrap_or_default();
    let counters = current.as_ref().map(|r| r.counters).unwrap_or_default();
    let (new_keys, value, counters) = match op {
        WriteOp::Put { value, .. } => (
            request_keys.unwrap_or_else(|| old_keys.clone()),
            value.clone(),
            counters,
        ),
        WriteOp::Add { changes, .. } => {
            let cur = current.ok_or(Error::NotFound)?;
            let counters = apply_changes(&cur.counters, changes)?;
            *version += 1;
            w.insert(
                &rkey,
                &StoredRecord {
                    version: *version,
                    keys: cur.keys,
                    value: cur.value,
                    counters,
                }
                .encode(),
            )?;
            return Ok(WriteOutcome::Added {
                version: *version,
                counters,
            });
        }
        WriteOp::AddKeys { .. } | WriteOp::RemoveKeys { .. } => {
            let cur = current.ok_or(Error::NotFound)?;
            let req = request_keys.expect("validated above");
            let mut merged: KeySet = if matches!(op, WriteOp::AddKeys { .. }) {
                old_keys.iter().chain(req.iter()).cloned().collect()
            } else {
                old_keys
                    .iter()
                    .filter(|k| !req.contains(k))
                    .cloned()
                    .collect()
            };
            merged.sort();
            merged.dedup();
            if merged.len() > MAX_KEYS_PER_RECORD {
                return Err(Error::LimitExceeded("keys per record"));
            }
            (merged, cur.value, counters)
        }
        WriteOp::Delete { .. } => {
            if current.is_none() {
                return Ok(WriteOutcome::Deleted { existed: false });
            }
            update_index_entries(w, ks, &pk_enc, &old_keys, &Vec::new())?;
            w.remove(&rkey)?;
            return Ok(WriteOutcome::Deleted { existed: true });
        }
    };
    update_index_entries(w, ks, &pk_enc, &old_keys, &new_keys)?;
    *version += 1;
    w.insert(
        &rkey,
        &StoredRecord {
            version: *version,
            keys: new_keys,
            value,
            counters,
        }
        .encode(),
    )?;
    Ok(WriteOutcome::Written { version: *version })
}

/// Move the record's index entries from `old` to `new`. Checks unique
/// constraints before mutating anything.
fn update_index_entries(
    w: &mut WriteView,
    ks: &KeyspaceDef,
    pk_enc: &[u8],
    old: &KeySet,
    new: &KeySet,
) -> Result<()> {
    let added: Vec<_> = new.iter().filter(|k| !old.contains(k)).collect();
    let removed: Vec<_> = old.iter().filter(|k| !new.contains(k)).collect();
    for (id, key) in &added {
        let idx = ks.index_by_id(*id)?;
        if idx.unique
            && let Some(owner) = w.get(&layout::unique_entry_key(ks.id, *id, key))?
            && owner != pk_enc
        {
            return Err(Error::UniqueViolation {
                index: idx.name.clone(),
            });
        }
    }
    for (id, key) in removed {
        let unique = ks.index_by_id(*id)?.unique;
        let k = if unique {
            layout::unique_entry_key(ks.id, *id, key)
        } else {
            layout::nonunique_entry_key(ks.id, *id, key, pk_enc)
        };
        w.remove(&k)?;
    }
    for (id, key) in added {
        if ks.index_by_id(*id)?.unique {
            w.insert(&layout::unique_entry_key(ks.id, *id, key), pk_enc)?;
        } else {
            w.insert(&layout::nonunique_entry_key(ks.id, *id, key, pk_enc), &[])?;
        }
    }
    Ok(())
}
