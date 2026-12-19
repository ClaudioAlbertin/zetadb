//! API-level types shared by the engine, the reference model, the wire protocol
//! and the clients (SPEC §2, §3.1).

use std::ops::Bound;

use crate::error::Error;
use crate::tuple::Tuple;

/// An index definition (R-DATA-7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexDef {
    pub name: String,
    pub unique: bool,
}

impl IndexDef {
    pub fn new(name: impl Into<String>, unique: bool) -> Self {
        IndexDef {
            name: name.into(),
            unique,
        }
    }
}

/// A secondary key: a tuple in a named index.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct IndexKey {
    pub index: String,
    pub key: Tuple,
}

impl IndexKey {
    pub fn new(index: impl Into<String>, key: Tuple) -> Self {
        IndexKey {
            index: index.into(),
            key,
        }
    }
}

/// A precondition on a record (R-API-1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    VersionIs(u64),
    Exists,
    NotExists,
}

impl Condition {
    pub fn holds(&self, current_version: Option<u64>) -> bool {
        match self {
            Condition::VersionIs(v) => current_version == Some(*v),
            Condition::Exists => current_version.is_some(),
            Condition::NotExists => current_version.is_none(),
        }
    }
}

/// The record a transaction condition checks: by primary key, or by a key
/// of a unique index (R-TXN-1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Pk(Tuple),
    Unique { index: String, key: Tuple },
}

/// A condition of a transaction on any record (R-API-1, R-TXN-1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnCondition {
    pub keyspace: String,
    pub target: Target,
    pub cond: Condition,
}

/// A non-interactive transaction (R-TXN-1): if every condition holds, the
/// operations are applied in order, all or nothing.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Txn {
    pub conditions: Vec<TxnCondition>,
    pub ops: Vec<WriteOp>,
}

/// One request in a replicated batch (see `Db::apply_batch_from_at`): a
/// single write, or a transaction.
#[derive(Clone, Debug, PartialEq)]
pub enum BatchOp {
    Write(WriteOp),
    Txn(Txn),
    Cross(CrossOp),
}

/// One step of a cross-range transaction at one of its ranges (R-TXN-6).
/// `id` names one attempt of the transaction.
#[derive(Clone, Debug, PartialEq)]
pub enum CrossOp {
    /// Check this range's part of the transaction and lock every key it
    /// reads or writes. `anchor` is the range that decides the outcome;
    /// there, `participants` lists every range taking part. `age` orders
    /// transactions for wait-die.
    Prepare {
        id: u128,
        anchor: u32,
        age: u64,
        part: Txn,
        participants: Vec<u32>,
    },
    /// Apply the part (`commit`) or drop it, and remember the outcome.
    /// `at` is the proposer's clock in milliseconds, for forgetting it. A
    /// commit writes the part at `ts`, the transaction's commit timestamp:
    /// the highest of its parts' prepare timestamps (R-TXN-10).
    Resolve {
        id: u128,
        commit: bool,
        at: u64,
        ts: u64,
    },
    /// For recovery: what this range knows of the transaction. If it has
    /// not prepared, it never will: it is aborted here.
    Recover { id: u128, at: u64 },
    /// Forget decided transactions.
    Forget { ids: Vec<u128> },
}

/// What became of a [`CrossOp`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CrossOutcome {
    /// Prepared, or was already: the part's outcomes, with their versions.
    /// At the anchor, `participants` as prepared. `ts` is the prepare's
    /// commit timestamp.
    Prepared {
        outcomes: Vec<WriteOutcome>,
        participants: Vec<u32>,
        ts: u64,
    },
    /// A condition or an operation of the part failed; nothing was locked.
    Aborted(Vec<(TxnPart, Error)>),
    /// A key is locked by another transaction; nothing was locked.
    Locked { anchor: u32, id: u128, age: u64 },
    /// Decided here already: committed, with the part's outcomes and the
    /// transaction's commit timestamp `ts`, or aborted (resolved, refused
    /// by a recovery, or never prepared; `ts` is 0).
    Decided {
        committed: bool,
        outcomes: Vec<WriteOutcome>,
        ts: u64,
    },
    /// Done (resolve, forget).
    Done,
}

/// What became of a [`BatchOp`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchResult {
    Write(Result<WriteOutcome, Error>),
    Txn(Result<TxnOutcome, Error>),
    Cross(Result<CrossOutcome, Error>),
}

/// Which part of a transaction failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnPart {
    Condition(usize),
    Op(usize),
}

/// A request's place in its client's session (R-API-6): the session's id
/// and the request's sequence number in it. A retry carries the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Origin {
    pub session: u128,
    pub seq: u64,
}

/// What a transaction did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxnOutcome {
    /// Every operation was applied; their outcomes, in order.
    Committed(Vec<WriteOutcome>),
    /// Nothing was applied. Lists every condition that failed (each as
    /// `ConditionFailed` with the record's current version); if they all
    /// held, the operation that failed first, with its error (R-TXN-4).
    Aborted(Vec<(TxnPart, Error)>),
}

/// A single write operation. Each is atomic, including all of its index entry
/// changes (R-API-2).
#[derive(Clone, Debug, PartialEq)]
pub enum WriteOp {
    /// Insert or replace the value. `keys: Some(..)` replaces the whole key
    /// set; `None` leaves it unchanged (empty for a new record).
    Put {
        keyspace: String,
        pk: Tuple,
        value: Vec<u8>,
        keys: Option<Vec<IndexKey>>,
        cond: Option<Condition>,
    },
    /// Add secondary keys to an existing record (R-DATA-9).
    AddKeys {
        keyspace: String,
        pk: Tuple,
        keys: Vec<IndexKey>,
        cond: Option<Condition>,
    },
    /// Remove secondary keys from an existing record (R-DATA-9).
    RemoveKeys {
        keyspace: String,
        pk: Tuple,
        keys: Vec<IndexKey>,
        cond: Option<Condition>,
    },
    /// Remove the record and all its index entries.
    Delete {
        keyspace: String,
        pk: Tuple,
        cond: Option<Condition>,
    },
    /// Add to an existing record's counters, within bounds (R-API-7).
    Add {
        keyspace: String,
        pk: Tuple,
        changes: Vec<CounterChange>,
        cond: Option<Condition>,
    },
}

/// A record's counters (R-DATA-2).
pub type Counters = [i64; crate::limits::COUNTERS];

/// One change of an `add` (R-API-7): `delta` added to counter `counter`,
/// whose new value must lie in `[min, max]`; a missing bound is the end of
/// the 64-bit range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CounterChange {
    pub counter: u32,
    pub delta: i64,
    pub min: Option<i64>,
    pub max: Option<i64>,
}

impl CounterChange {
    /// Add `delta` to `counter`, with no bounds but the 64-bit range.
    pub fn new(counter: u32, delta: i64) -> CounterChange {
        CounterChange {
            counter,
            delta,
            min: None,
            max: None,
        }
    }

    pub fn min(self, min: i64) -> CounterChange {
        CounterChange {
            min: Some(min),
            ..self
        }
    }

    pub fn max(self, max: i64) -> CounterChange {
        CounterChange {
            max: Some(max),
            ..self
        }
    }
}

/// Check an `add`'s changes without the record: how many, which counters,
/// and bounds that can hold.
pub fn check_changes(changes: &[CounterChange]) -> crate::error::Result<()> {
    use crate::error::Error;
    if changes.is_empty() {
        return Err(Error::InvalidArgument("an add without changes".into()));
    }
    if changes.len() > crate::limits::MAX_ADD_CHANGES {
        return Err(Error::LimitExceeded("changes per add"));
    }
    for c in changes {
        if c.counter as usize >= crate::limits::COUNTERS {
            return Err(Error::InvalidArgument(format!(
                "no counter {}: counters are numbered 0 to {}",
                c.counter,
                crate::limits::COUNTERS - 1
            )));
        }
        if c.min.unwrap_or(i64::MIN) > c.max.unwrap_or(i64::MAX) {
            return Err(Error::InvalidArgument(
                "a change's minimum exceeds its maximum".into(),
            ));
        }
    }
    Ok(())
}

/// Apply an `add`'s checked changes to `counters` (R-API-7), all or none.
pub fn apply_changes(
    counters: &Counters,
    changes: &[CounterChange],
) -> crate::error::Result<Counters> {
    let mut out = *counters;
    for (i, c) in changes.iter().enumerate() {
        let slot = &mut out[c.counter as usize];
        let value = *slot;
        match value.checked_add(c.delta) {
            Some(v) if v >= c.min.unwrap_or(i64::MIN) && v <= c.max.unwrap_or(i64::MAX) => {
                *slot = v
            }
            _ => {
                return Err(crate::error::Error::OutOfRange {
                    change: i as u32,
                    value,
                });
            }
        }
    }
    Ok(out)
}

impl WriteOp {
    pub fn keyspace(&self) -> &str {
        match self {
            WriteOp::Put { keyspace, .. }
            | WriteOp::AddKeys { keyspace, .. }
            | WriteOp::RemoveKeys { keyspace, .. }
            | WriteOp::Delete { keyspace, .. }
            | WriteOp::Add { keyspace, .. } => keyspace,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The record was written and now has this version.
    Written { version: u64 },
    /// A delete completed; `existed` says whether there was a record.
    Deleted { existed: bool },
    /// An `add` completed: the record's new version and counters.
    Added { version: u64, counters: Counters },
}

/// A record as returned by reads. `keys` is sorted by (index name, key) and
/// free of duplicates.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub pk: Tuple,
    pub value: Vec<u8>,
    pub version: u64,
    pub keys: Vec<IndexKey>,
    pub counters: Counters,
}

/// An ordered range over the primary key or a secondary index (R-DATA-6).
///
/// Bounds are tuples, possibly shorter than the keys they bound, with prefix
/// semantics: `start: Included(t)` admits every key `>= t`, including keys
/// that extend `t`; `end: Included(t)` admits every key `<= t` and every key
/// that extends `t`; `Excluded(t)` excludes `t` and all of its extensions.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanRequest {
    pub keyspace: String,
    /// `None` scans the primary key.
    pub index: Option<String>,
    pub start: Bound<Tuple>,
    pub end: Bound<Tuple>,
    pub reverse: bool,
    pub limit: u32,
    /// Opaque cursor from a previous page.
    pub cursor: Option<Vec<u8>>,
}

impl ScanRequest {
    /// All keys that start with `prefix`.
    pub fn prefix(
        keyspace: impl Into<String>,
        index: Option<&str>,
        prefix: Tuple,
        limit: u32,
    ) -> Self {
        ScanRequest {
            keyspace: keyspace.into(),
            index: index.map(str::to_string),
            start: Bound::Included(prefix.clone()),
            end: Bound::Included(prefix),
            reverse: false,
            limit,
            cursor: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScanItem {
    /// The key that matched: the index key for an index scan, else the
    /// primary key.
    pub key: Tuple,
    pub record: Record,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScanPage {
    pub items: Vec<ScanItem>,
    /// The commit timestamp of the state read (R-CONS-4).
    pub ts: u64,
    /// Present when more results may follow; pass it back to continue.
    pub cursor: Option<Vec<u8>>,
}

/// Where a change feed read starts (R-CDC-1).
///
/// A round's pages read at one timestamp; a round that outlives the
/// history window goes on at the oldest one kept, re-sending some
/// changes, and may then fail with `SnapshotExpired`, to be retried. A
/// cursor does not record the key bounds: changing them mid-stream needs
/// a new start. A replica behind the cursor answers `NotResolved`, to be
/// retried.
#[derive(Clone, Debug, PartialEq)]
pub enum ChangesFrom {
    /// Every live record, then the changes after them.
    Beginning,
    /// Only changes after the current resolved timestamp.
    Now,
    /// Every record whose state changed after this commit timestamp.
    Timestamp(u64),
    /// Where an earlier page ended.
    Cursor(Vec<u8>),
}

/// One page of a keyspace's change feed (R-CDC-1..4).
#[derive(Clone, Debug, PartialEq)]
pub struct ChangesRequest {
    pub keyspace: String,
    /// Primary-key bounds, with the prefix semantics of [`ScanRequest`].
    pub start: Bound<Tuple>,
    pub end: Bound<Tuple>,
    pub from: ChangesFrom,
    /// Feed entries to visit at most; a page may hold fewer changes.
    pub limit: u32,
    /// Where a round that starts with this page ends: its watermark. At
    /// most the range's resolved timestamp; unset, that timestamp; below
    /// the history kept, the oldest timestamp kept instead. A
    /// consumer of several ranges ends their rounds at one timestamp, so
    /// that its state is exact there across all of them (R-CDC-3). A
    /// round under way keeps its own.
    pub upto: Option<u64>,
}

/// A record's latest state, as of its commit timestamp `ts`: `record` is
/// `None` for a deletion (R-CDC-2).
#[derive(Clone, Debug, PartialEq)]
pub struct Change {
    pub pk: Tuple,
    pub ts: u64,
    pub record: Option<Record>,
    /// Where to continue from just after this change (R-CDC-4).
    pub cursor: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChangesPage {
    /// In commit order within each record (R-CDC-3).
    pub changes: Vec<Change>,
    /// Set when the page ends a round: once a consumer has applied every
    /// change so far, its state equals the database's at this timestamp.
    pub watermark: Option<u64>,
    /// Where to continue; always present, as the feed has no end.
    pub cursor: Vec<u8>,
    /// The serving replica's resolved timestamp: how far a round could
    /// reach there now.
    pub resolved: u64,
}

/// Does `key` fall within `[start, end]` under the prefix semantics of
/// [`ScanRequest`]? Structural, independent of the byte encoding.
pub fn in_bounds(key: &Tuple, start: &Bound<Tuple>, end: &Bound<Tuple>) -> bool {
    let after_start = match start {
        Bound::Unbounded => true,
        Bound::Included(t) => key >= t,
        Bound::Excluded(t) => key > t && !key.starts_with(t),
    };
    let before_end = match end {
        Bound::Unbounded => true,
        Bound::Included(t) => key <= t || key.starts_with(t),
        Bound::Excluded(t) => key < t,
    };
    after_start && before_end
}
