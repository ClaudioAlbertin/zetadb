//! What calls fail with.

use std::fmt;
use std::time::Duration;

use zeta_core::Error as Core;

/// Why a call failed.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    KeyspaceNotFound(String),
    IndexNotFound(String),
    /// A keyspace or index of that name exists with another definition, or
    /// the record to insert exists.
    AlreadyExists(String),
    /// There is no such record, for a write that needs one: an update, a
    /// change to index keys or to the time to live.
    NotFound,
    /// A condition did not hold; nothing changed. The record's version now,
    /// or `None` if it does not exist.
    ConditionFailed {
        current_version: Option<u64>,
    },
    /// Another record has the key in a unique index; nothing changed.
    UniqueViolation {
        index: String,
    },
    /// Names the limit.
    LimitExceeded(&'static str),
    InvalidArgument(String),
    /// The server is over capacity and did not run the request; retry later,
    /// after about `retry_after` if the server could tell.
    Overloaded {
        retry_after: Option<Duration>,
    },
    /// The deadline passed. A write was not applied.
    DeadlineExceeded,
    /// The cluster could not be reached in time. A write was not applied.
    Unavailable(String),
    /// A write may or may not have been applied: it was sent, and no answer
    /// came. After any other error it was not, except in part by
    /// [`Client::write_all`](crate::Client::write_all) and range deletes.
    UnknownOutcome(String),
    Storage(String),
    Corruption(String),
    /// An increment would leave its bounds; nothing changed. The number,
    /// which has not changed.
    OutOfRange {
        value: i64,
    },
    /// A transaction gave way to another one and did nothing; retrying is
    /// safe.
    Conflict,
    /// A read at a timestamp older than the history kept.
    SnapshotExpired,
    /// A change feed cursor or start older than the deletions kept:
    /// subscribe again from the beginning.
    CursorExpired,
    /// A transaction was aborted: nothing of it was applied. Lists every
    /// requirement that failed; if they all held, the operation that failed
    /// first.
    Aborted(Vec<TxnFailure>),
}

/// A part of a transaction that failed, and why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnFailure {
    pub part: TxnPart,
    pub error: Error,
}

/// A part of a transaction, by its place among those of its kind, from 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnPart {
    Requirement(usize),
    Op(usize),
}

/// What [`Client::write_all`](crate::Client::write_all) fails with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteAllError {
    /// The failed write's place among those given, from 0.
    pub position: u64,
    pub error: Error,
    /// How many writes are known to have been applied.
    pub written: u64,
}

/// What a range delete fails with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteError {
    pub error: Error,
    /// How many records are known to have been deleted.
    pub deleted: u64,
}

impl From<Core> for Error {
    fn from(e: Core) -> Error {
        match e {
            Core::KeyspaceNotFound(k) => Error::KeyspaceNotFound(k),
            Core::IndexNotFound(i) => Error::IndexNotFound(i),
            Core::AlreadyExists(n) => Error::AlreadyExists(n),
            Core::NotFound => Error::NotFound,
            Core::ConditionFailed { current_version } => Error::ConditionFailed { current_version },
            Core::UniqueViolation { index } => Error::UniqueViolation { index },
            Core::LimitExceeded(what) => Error::LimitExceeded(what),
            Core::InvalidArgument(m) => Error::InvalidArgument(m),
            Core::Overloaded { retry_after_ms } => Error::Overloaded {
                retry_after: retry_after_ms.map(|ms| Duration::from_millis(ms.into())),
            },
            Core::DeadlineExceeded => Error::DeadlineExceeded,
            Core::Unavailable(m) => Error::Unavailable(m),
            Core::UnknownOutcome(m) => Error::UnknownOutcome(m),
            Core::Storage(m) => Error::Storage(m),
            Core::Corruption(m) => Error::Corruption(m),
            Core::OutOfRange { value } => Error::OutOfRange { value },
            Core::Conflict => Error::Conflict,
            Core::SnapshotExpired => Error::SnapshotExpired,
            Core::CursorExpired => Error::CursorExpired,
            // Handled within the client, or sent between nodes only. After
            // each of them, the request did not run.
            e @ (Core::NotLeader { .. }
            | Core::SessionExpired
            | Core::Locked { .. }
            | Core::NotResolved { .. }) => Error::Unavailable(e.to_string()),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::KeyspaceNotFound(k) => write!(f, "keyspace not found: {k}"),
            Error::IndexNotFound(i) => write!(f, "index not found: {i}"),
            Error::AlreadyExists(n) => write!(f, "already exists: {n}"),
            Error::NotFound => write!(f, "record not found"),
            Error::ConditionFailed {
                current_version: Some(v),
            } => write!(f, "condition failed (current version: {v})"),
            Error::ConditionFailed { .. } => write!(f, "condition failed (no such record)"),
            Error::UniqueViolation { index } => write!(f, "unique index violation: {index}"),
            Error::LimitExceeded(what) => write!(f, "limit exceeded: {what}"),
            Error::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            Error::Overloaded {
                retry_after: Some(d),
            } => write!(f, "overloaded (retry after {d:?})"),
            Error::Overloaded { .. } => write!(f, "overloaded"),
            Error::DeadlineExceeded => write!(f, "deadline exceeded"),
            Error::Unavailable(m) => write!(f, "unavailable: {m}"),
            Error::UnknownOutcome(m) => write!(
                f,
                "outcome unknown: the write may or may not have been applied: {m}"
            ),
            Error::Storage(m) => write!(f, "storage error: {m}"),
            Error::Corruption(m) => write!(f, "corruption: {m}"),
            Error::OutOfRange { value } => {
                write!(f, "increment out of range (the value is {value})")
            }
            Error::Conflict => write!(f, "conflict with another transaction"),
            Error::SnapshotExpired => write!(f, "snapshot expired"),
            Error::CursorExpired => write!(f, "change feed cursor expired"),
            Error::Aborted(failed) => {
                write!(f, "transaction aborted")?;
                for t in failed {
                    match t.part {
                        TxnPart::Requirement(i) => write!(f, "; requirement {i}: {}", t.error)?,
                        TxnPart::Op(i) => write!(f, "; operation {i}: {}", t.error)?,
                    }
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for Error {}

impl fmt::Display for WriteAllError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (write {})", self.error, self.position)
    }
}

impl std::error::Error for WriteAllError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<WriteAllError> for Error {
    fn from(e: WriteAllError) -> Error {
        e.error
    }
}

impl fmt::Display for DeleteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (after deleting {})", self.error, self.deleted)
    }
}

impl std::error::Error for DeleteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<DeleteError> for Error {
    fn from(e: DeleteError) -> Error {
        e.error
    }
}
