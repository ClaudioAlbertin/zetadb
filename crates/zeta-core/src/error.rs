use std::fmt;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Every error the API can return. Expected failures are values, never panics
/// (SPEC R-IMPL-3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    KeyspaceNotFound(String),
    IndexNotFound(String),
    /// A keyspace or index of that name exists with another definition, or
    /// the record a client was to insert exists.
    AlreadyExists(String),
    /// The record does not exist (for operations that need it to).
    NotFound,
    /// A precondition (R-API-1) did not hold. Carries the record's current
    /// version, or `None` if the record does not exist.
    ConditionFailed {
        current_version: Option<u64>,
    },
    UniqueViolation {
        index: String,
    },
    /// A hard limit (R-DATA-8) was exceeded. Names the limit.
    LimitExceeded(&'static str),
    InvalidArgument(String),
    /// The server is over capacity; retry later (R-LAT-2), after about
    /// `retry_after_ms` if the server could tell.
    Overloaded {
        retry_after_ms: Option<u32>,
    },
    /// The request's deadline passed before it was executed (R-API-3): a
    /// write was not applied.
    DeadlineExceeded,
    /// The server could not be reached or the connection failed. From the
    /// client library, a single write that fails with it was not applied; from a
    /// server, that is not known (R-API-5).
    Unavailable(String),
    /// A write may or may not have been applied: it was sent, and no answer
    /// came. Only the client library makes it (R-API-5).
    UnknownOutcome(String),
    Storage(String),
    Corruption(String),
    /// This node is not the leader, so it did not execute the request;
    /// retrying at the leader is safe. Carries the leader's client address
    /// if known.
    NotLeader {
        leader: Option<String>,
    },
    /// The request's client session is unknown or was evicted, so it was
    /// not executed; register a new session (R-API-6).
    SessionExpired,
    /// An `add` would leave its bounds (R-API-7). Carries the value
    /// before it.
    OutOfRange {
        value: i64,
    },
    /// A key is locked by cross-range transaction `id`, whose record is at
    /// range `anchor` and which began at `age` (R-TXN-6). Never reaches a
    /// client: the node waits for the lock, or recovers the transaction.
    Locked {
        anchor: u32,
        id: u128,
        age: u64,
    },
    /// A cross-range transaction met another one and gave way to it, so it
    /// did nothing; retrying is safe (R-TXN-6).
    Conflict,
    /// A read at a timestamp below the history this replica keeps
    /// (R-CONS-2, R-STOR-4).
    SnapshotExpired,
    /// A change feed cursor or start older than the delete markers kept
    /// (R-CDC-5): subscribe again from the beginning.
    CursorExpired,
    /// A read at a timestamp above what this replica has resolved: a change
    /// may still commit at or below it (R-CONS-4). Never reaches a client:
    /// the node waits or sends the read elsewhere (R-CONS-5).
    NotResolved {
        resolved: u64,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::KeyspaceNotFound(k) => write!(f, "keyspace not found: {k}"),
            Error::IndexNotFound(i) => write!(f, "index not found: {i}"),
            Error::AlreadyExists(n) => write!(f, "already exists: {n}"),
            Error::NotFound => write!(f, "record not found"),
            Error::ConditionFailed { current_version } => {
                write!(f, "condition failed (current version: {current_version:?})")
            }
            Error::UniqueViolation { index } => write!(f, "unique index violation: {index}"),
            Error::LimitExceeded(what) => write!(f, "limit exceeded: {what}"),
            Error::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            Error::Overloaded {
                retry_after_ms: Some(ms),
            } => write!(f, "overloaded; retry after {ms} ms"),
            Error::Overloaded { .. } => write!(f, "overloaded"),
            Error::DeadlineExceeded => write!(f, "deadline exceeded"),
            Error::Unavailable(m) => write!(f, "unavailable: {m}"),
            Error::UnknownOutcome(m) => {
                write!(
                    f,
                    "outcome unknown: the write may or may not have been applied: {m}"
                )
            }
            Error::Storage(m) => write!(f, "storage error: {m}"),
            Error::Corruption(m) => write!(f, "corruption: {m}"),
            Error::NotLeader { leader } => write!(f, "not the leader (leader: {leader:?})"),
            Error::SessionExpired => write!(f, "session expired"),
            Error::OutOfRange { value } => {
                write!(f, "add out of range: the value is {value}")
            }
            Error::Locked { anchor, id, age } => {
                write!(
                    f,
                    "locked by transaction {id:032x} (anchor {anchor}, age {age})"
                )
            }
            Error::Conflict => write!(f, "conflict with another transaction; retry"),
            Error::SnapshotExpired => write!(f, "snapshot expired"),
            Error::CursorExpired => write!(
                f,
                "change feed cursor older than the deletions kept; subscribe from the beginning"
            ),
            Error::NotResolved { resolved } => {
                write!(f, "timestamp not resolved yet (resolved up to {resolved})")
            }
        }
    }
}

impl std::error::Error for Error {}
