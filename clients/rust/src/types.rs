//! Keys, records, timestamps and read modes.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use zeta_core::{IndexKey, Tuple};

use crate::raw;

/// Which record: by its primary key, or by its key in a unique index.
/// A [`key!`](crate::key) and an [`index_key`] turn into one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordKey {
    Primary(Tuple),
    Index(IndexKey),
}

impl From<Tuple> for RecordKey {
    fn from(k: Tuple) -> RecordKey {
        RecordKey::Primary(k)
    }
}

impl From<&Tuple> for RecordKey {
    fn from(k: &Tuple) -> RecordKey {
        RecordKey::Primary(k.clone())
    }
}

impl From<IndexKey> for RecordKey {
    fn from(k: IndexKey) -> RecordKey {
        RecordKey::Index(k)
    }
}

/// The key `key` in the index `index`.
pub fn index_key(index: impl Into<String>, key: Tuple) -> IndexKey {
    IndexKey::new(index, key)
}

/// A record as reads return it.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub pk: Tuple,
    pub value: Vec<u8>,
    /// It changes with the value and the index keys, but not with the
    /// expiry.
    pub version: u64,
    /// Sorted by index name, then key.
    pub index_keys: Vec<IndexKey>,
    /// When the record is gone; `None`: never.
    pub expires_at: Option<SystemTime>,
}

impl From<zeta_core::Record> for Record {
    fn from(r: zeta_core::Record) -> Record {
        Record {
            pk: r.pk,
            value: r.value,
            version: r.version,
            index_keys: r.keys,
            expires_at: r
                .expires_at_ms
                .and_then(|ms| UNIX_EPOCH.checked_add(Duration::from_millis(ms))),
        }
    }
}

/// A point in the database's history: when a write was committed, or what a
/// read saw. It is a wall-clock time in milliseconds with a counter within
/// it, so timestamps compare in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(u64);

impl Timestamp {
    /// The first timestamp of `t`'s millisecond; for a time before 1970, the
    /// first of all.
    pub fn at(t: SystemTime) -> Timestamp {
        let ms = t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis());
        let most = zeta_core::hlc::millis(u64::MAX);
        Timestamp(zeta_core::hlc::from_millis(ms.min(most.into()) as u64))
    }

    /// The wall-clock time, to the millisecond.
    pub fn time(self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(zeta_core::hlc::millis(self.0))
    }
}

/// From the number it was stored as.
impl From<u64> for Timestamp {
    fn from(ts: u64) -> Timestamp {
        Timestamp(ts)
    }
}

/// To a number to store.
impl From<Timestamp> for u64 {
    fn from(ts: Timestamp) -> u64 {
        ts.0
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// How fresh a read must be. Every mode but `Strong` may be served by any
/// replica that is fresh enough, and otherwise by the leader: a read never
/// fails for freshness.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum ReadMode {
    /// Sees every write acknowledged before the read began.
    #[default]
    Strong,
    /// Sees this client's own writes, and never goes back in time from what
    /// it has read.
    Session,
    /// A consistent snapshot no older than this.
    Bounded(Duration),
    /// A consistent snapshot at exactly this timestamp.
    AsOf(Timestamp),
}

impl From<ReadMode> for raw::ReadMode {
    fn from(m: ReadMode) -> raw::ReadMode {
        match m {
            ReadMode::Strong => raw::ReadMode::Strong,
            ReadMode::Session => raw::ReadMode::Session,
            ReadMode::Bounded(d) => raw::ReadMode::Bounded(d),
            ReadMode::AsOf(t) => raw::ReadMode::AsOf(t.0),
        }
    }
}

/// Where a request belongs in the application's own tracing, as W3C Trace
/// Context and OpenTelemetry have it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TraceContext {
    pub trace_id: [u8; 16],
    /// The span that the request is made in.
    pub span_id: [u8; 8],
    /// Whether the application records this trace.
    pub sampled: bool,
}
