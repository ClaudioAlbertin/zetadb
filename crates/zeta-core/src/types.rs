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
    /// The record exists and its whole value is exactly these bytes.
    ValueIs(Vec<u8>),
    Exists,
    NotExists,
}

impl Condition {
    /// Whether it holds for the record with this version and value, or for
    /// no record.
    pub fn holds(&self, current: Option<(u64, &[u8])>) -> bool {
        match self {
            Condition::VersionIs(v) => current.is_some_and(|(version, _)| version == *v),
            Condition::ValueIs(v) => current.is_some_and(|(_, value)| value == v),
            Condition::Exists => current.is_some(),
            Condition::NotExists => current.is_none(),
        }
    }

    /// The length of the value it compares with, if any.
    pub fn value_len(&self) -> usize {
        match self {
            Condition::ValueIs(v) => v.len(),
            _ => 0,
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

/// One attempt of a transaction across ranges (R-TXN-6). The older one is
/// the lesser.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Holder {
    pub age: u64,
    pub id: u128,
    pub anchor: u32,
}

impl From<Holder> for CrossOutcome {
    fn from(Holder { age, id, anchor }: Holder) -> Self {
        CrossOutcome::Locked { anchor, id, age }
    }
}

/// A storage key that a transaction across ranges has locked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldLock {
    pub key: Vec<u8>,
    pub holder: Holder,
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
    /// commit timestamp. `until_ms` is the first expiry among the records
    /// the part found, `u64::MAX` if none expires: a transaction that
    /// would commit at or after it aborts (R-API-9).
    Prepared {
        outcomes: Vec<WriteOutcome>,
        participants: Vec<u32>,
        ts: u64,
        until_ms: u64,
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
        /// Delete the record this many milliseconds from now (R-API-9);
        /// `None`: never.
        ttl_ms: Option<u64>,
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
    /// Add `delta` to a record whose value is a 64-bit integer, within
    /// `[min, max]`; a missing record counts as zero (R-API-7).
    Add {
        keyspace: String,
        pk: Tuple,
        delta: i64,
        min: Option<i64>,
        max: Option<i64>,
        cond: Option<Condition>,
        /// If this creates the record, delete it this many milliseconds
        /// from now (R-API-9).
        ttl_ms: Option<u64>,
    },
    /// Set when an existing record expires, and change nothing else, its
    /// version included (R-API-10).
    SetTtl {
        keyspace: String,
        pk: Tuple,
        /// Delete the record this many milliseconds from now; `None`: never.
        ttl_ms: Option<u64>,
        cond: Option<Condition>,
    },
}

/// A number as `add` reads and writes it in a record's value (R-API-7):
/// eight bytes, little-endian.
pub fn encode_number(n: i64) -> [u8; 8] {
    n.to_le_bytes()
}

/// The number a value holds, or `None` if it is not exactly eight bytes.
pub fn decode_number(value: &[u8]) -> Option<i64> {
    value.try_into().ok().map(i64::from_le_bytes)
}

/// Refuse a time to live of zero (R-API-9).
pub fn check_ttl(ttl_ms: Option<u64>) -> crate::error::Result<()> {
    match ttl_ms {
        Some(0) => Err(Error::InvalidArgument("a time to live of zero".into())),
        _ => Ok(()),
    }
}

/// Check an `add`'s bounds without the record: `min` must not exceed `max`.
pub fn check_add(min: Option<i64>, max: Option<i64>) -> crate::error::Result<()> {
    if min.unwrap_or(i64::MIN) > max.unwrap_or(i64::MAX) {
        return Err(crate::error::Error::InvalidArgument(
            "an add's minimum exceeds its maximum".into(),
        ));
    }
    Ok(())
}

/// The sum an `add` writes (R-API-7), given the record's current value
/// (`None`: no record, which counts as zero).
pub fn apply_add(
    value: Option<&[u8]>,
    delta: i64,
    min: Option<i64>,
    max: Option<i64>,
) -> crate::error::Result<i64> {
    let before = match value {
        None => 0,
        Some(v) => decode_number(v).ok_or_else(|| {
            crate::error::Error::InvalidArgument(
                "the record's value is not a 64-bit integer (eight bytes)".into(),
            )
        })?,
    };
    match before.checked_add(delta) {
        Some(v) if v >= min.unwrap_or(i64::MIN) && v <= max.unwrap_or(i64::MAX) => Ok(v),
        _ => Err(crate::error::Error::OutOfRange { value: before }),
    }
}

/// So that whoever has one in something else can lend it.
impl AsRef<Txn> for Txn {
    fn as_ref(&self) -> &Txn {
        self
    }
}

impl Txn {
    /// About how long the values in it are, to write or to compare.
    pub fn values_len(&self) -> usize {
        let ops = self.ops.iter().map(WriteOp::longest_value);
        let conditions = self.conditions.iter().map(|c| c.cond.value_len());
        ops.chain(conditions).sum()
    }
}

impl WriteOp {
    pub fn keyspace(&self) -> &str {
        match self {
            WriteOp::Put { keyspace, .. }
            | WriteOp::AddKeys { keyspace, .. }
            | WriteOp::RemoveKeys { keyspace, .. }
            | WriteOp::Delete { keyspace, .. }
            | WriteOp::Add { keyspace, .. }
            | WriteOp::SetTtl { keyspace, .. } => keyspace,
        }
    }

    /// The record it names.
    pub fn pk(&self) -> &Tuple {
        match self {
            WriteOp::Put { pk, .. }
            | WriteOp::AddKeys { pk, .. }
            | WriteOp::RemoveKeys { pk, .. }
            | WriteOp::Delete { pk, .. }
            | WriteOp::Add { pk, .. }
            | WriteOp::SetTtl { pk, .. } => pk,
        }
    }

    /// The index keys it names.
    pub fn index_keys(&self) -> &[IndexKey] {
        match self {
            WriteOp::Put { keys, .. } => keys.as_deref().unwrap_or_default(),
            WriteOp::AddKeys { keys, .. } | WriteOp::RemoveKeys { keys, .. } => keys,
            WriteOp::Delete { .. } | WriteOp::Add { .. } | WriteOp::SetTtl { .. } => &[],
        }
    }

    /// The length of the longest value it carries, to write or to compare.
    pub fn longest_value(&self) -> usize {
        let (value, cond) = match self {
            WriteOp::Put { value, cond, .. } => (value.len(), cond),
            WriteOp::AddKeys { cond, .. }
            | WriteOp::RemoveKeys { cond, .. }
            | WriteOp::Delete { cond, .. }
            | WriteOp::Add { cond, .. }
            | WriteOp::SetTtl { cond, .. } => (0, cond),
        };
        value.max(cond.as_ref().map_or(0, Condition::value_len))
    }

    /// The encoded length of the longest key it names and may store,
    /// primary or index. Each index entry repeats the primary key.
    pub fn longest_key(&self) -> usize {
        let (pk, keys) = match self {
            WriteOp::Put { pk, keys, .. } => (Some(pk), keys.as_deref().unwrap_or_default()),
            WriteOp::AddKeys { pk, keys, .. } => (Some(pk), &keys[..]),
            WriteOp::Add { pk, .. } => (Some(pk), &[][..]),
            WriteOp::RemoveKeys { .. } | WriteOp::Delete { .. } | WriteOp::SetTtl { .. } => {
                (None, &[][..])
            }
        };
        let keys = keys.iter().map(|k| &k.key);
        keys.chain(pk).map(Tuple::encoded_len).max().unwrap_or(0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The record was written and now has this version, after a `SetTtl`
    /// the one it had before.
    Written { version: u64 },
    /// A delete completed; `existed` says whether there was a record.
    Deleted { existed: bool },
    /// An `add` completed: the record's new version and value.
    Added { version: u64, value: i64 },
}

/// A record as returned by reads. `keys` is sorted by (index name, key) and
/// free of duplicates.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub pk: Tuple,
    pub value: Vec<u8>,
    pub version: u64,
    pub keys: Vec<IndexKey>,
    /// When the record is deleted, in milliseconds since the Unix epoch
    /// (R-API-9); `None`: never.
    pub expires_at_ms: Option<u64>,
}

impl Record {
    /// About how many bytes it takes in a response, not less, for pages
    /// to stay within a frame (R-WIRE-1).
    pub(crate) fn size(&self) -> usize {
        let key = |k: &IndexKey| 16 + k.index.len() + k.key.size();
        64 + self.pk.size() + self.value.len() + self.keys.iter().map(key).sum::<usize>()
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;

    /// `add` reads eight little-endian bytes, counts a missing record as
    /// zero, refuses any other value, and never wraps or leaves its bounds.
    // spec: R-API-7
    #[test]
    fn add_reads_the_value_as_a_number() {
        assert_eq!(
            encode_number(-2),
            [0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]
        );
        assert_eq!(decode_number(&encode_number(i64::MIN)), Some(i64::MIN));
        assert_eq!(decode_number(b"seven"), None);
        assert_eq!(apply_add(None, 5, None, None), Ok(5));
        assert_eq!(apply_add(Some(&encode_number(7)), -3, Some(0), None), Ok(4));
        assert!(matches!(
            apply_add(Some(b""), 1, None, None),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            apply_add(Some(&[0; 9]), 1, None, None),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(
            apply_add(Some(&encode_number(2)), -3, Some(0), None),
            Err(Error::OutOfRange { value: 2 })
        );
        assert_eq!(
            apply_add(Some(&encode_number(i64::MAX)), 1, None, None),
            Err(Error::OutOfRange { value: i64::MAX })
        );
        assert_eq!(
            apply_add(None, 3, None, Some(2)),
            Err(Error::OutOfRange { value: 0 })
        );
        assert!(check_add(Some(1), Some(0)).is_err());
        assert!(check_add(Some(0), Some(0)).is_ok());
    }
}
