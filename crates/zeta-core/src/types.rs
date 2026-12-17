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
}

impl WriteOp {
    pub fn keyspace(&self) -> &str {
        match self {
            WriteOp::Put { keyspace, .. }
            | WriteOp::AddKeys { keyspace, .. }
            | WriteOp::RemoveKeys { keyspace, .. }
            | WriteOp::Delete { keyspace, .. } => keyspace,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The record was written and now has this version.
    Written { version: u64 },
    /// A delete completed; `existed` says whether there was a record.
    Deleted { existed: bool },
}

/// A record as returned by reads. `keys` is sorted by (index name, key) and
/// free of duplicates.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub pk: Tuple,
    pub value: Vec<u8>,
    pub version: u64,
    pub keys: Vec<IndexKey>,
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
    /// Present when more results may follow; pass it back to continue.
    pub cursor: Option<Vec<u8>>,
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
