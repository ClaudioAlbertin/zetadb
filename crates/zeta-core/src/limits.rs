//! Limits (SPEC §2.3). Requests over a limit are rejected, never truncated.
//! What applications meet is limited only by what the formats can hold, but
//! for the sizes of a key and a value, which are settings.

use crate::error::{Error, Result};

/// The longest encoded key, primary or index: a record holds the length of
/// each of its index keys in two bytes. The limit in force is a setting,
/// checked on requests, as for [`MAX_VALUE_BYTES`].
pub const MAX_KEY_BYTES: usize = u16::MAX as usize;
pub const DEFAULT_MAX_KEY_BYTES: usize = 1 << 10;
/// The longest name, whose length a catalog entry holds in two bytes.
pub const MAX_NAME_BYTES: usize = u16::MAX as usize;
/// An index's id has two bytes, and 0 is the primary key.
pub const MAX_INDEXES_PER_KEYSPACE: usize = u16::MAX as usize;
/// A record holds how many index keys it has in two bytes.
pub const MAX_KEYS_PER_RECORD: usize = u16::MAX as usize;
/// The size of a record's index keys together, each with its index's name
/// and the primary key, which its index entry repeats. A key can take four
/// times as much in a message as encoded, and with the longest value a
/// record must still fit in one. Also the size of a keyspace's index names.
pub const MAX_KEY_SET_BYTES: usize = 256 << 20;
/// What a transaction may write besides the values it carries, and what it
/// may read, before it does more: a small request can rewrite many large
/// records, all of it in one commit, in memory, on each replica. A single
/// operation is always let through.
pub const MAX_TXN_WRITTEN_BYTES: usize = 512 << 20;
pub const MAX_TXN_READ_BYTES: usize = 2 << 30;
/// What a cross-range transaction may write in one range, values included:
/// until it is decided this is one stored value, which must fit in a
/// message along with the keys it holds locked.
pub(crate) const MAX_PART_BYTES: usize = 1500 << 20;
/// The longest value an operator may allow, 1000 MiB: a write of one that
/// expects another as long must fit in a protobuf message, which ends at
/// 2 GiB. The limit in force is a setting, which the server checks on
/// requests; replicas do not check it as they apply the log, as they may
/// differ in it.
pub const MAX_VALUE_BYTES: usize = 1000 << 20;
pub const DEFAULT_MAX_VALUE_BYTES: usize = 1 << 20;

/// A page of a scan, a `get_many` or a change feed ends once it holds this
/// much, whatever its limit: more would hold up what else the node does.
pub const MAX_SCAN_BYTES: usize = 4 << 20;
/// What a page counts for an entry it found nothing to return for.
pub(crate) const EMPTY_ENTRY_BYTES: usize = 64;
/// Expired records that a scan's page passes over at most.
pub(crate) const MAX_PASSED: u32 = 1000;
/// Records in one step of `delete_range`, and in one request of a
/// `get_many` (R-API-8): how large calls are split up.
pub const MAX_BATCH_OPS: usize = 1000;

/// Client sessions remembered at once (R-API-6, SPEC §2.3).
pub const MAX_SESSIONS: usize = 16_384;
/// Replies remembered per session, and so requests a client may have in
/// flight in one session (R-API-6).
pub const SESSION_WINDOW: u64 = 1024;

/// Every limit's name, as `Error::LimitExceeded` carries it.
pub const LIMIT_NAMES: &[&str] = &[
    "key size",
    "value size",
    "indexes per keyspace",
    "keys per record",
    "transaction size",
    "name length",
    "snapshot size",
    "changes per add",
    "batch size",
    "request size",
];

/// The static name of a limit given as text, so errors that crossed the
/// wire or were stored round-trip exactly.
pub fn limit_name(s: &str) -> &'static str {
    LIMIT_NAMES
        .iter()
        .find(|n| **n == s)
        .copied()
        .unwrap_or("unknown limit")
}

/// Refuse a record's index keys, or a keyspace's indexes, `what`, if they
/// are more than the formats can hold: `n` of them, of `sizes` bytes.
pub(crate) fn check_key_set(
    what: &'static str,
    n: usize,
    sizes: impl Iterator<Item = usize>,
) -> Result<()> {
    // Too few to reach the size, so usually nothing is added up.
    const FEW: usize = MAX_KEY_SET_BYTES / (2 * MAX_KEY_BYTES + MAX_NAME_BYTES);
    if n > MAX_KEYS_PER_RECORD || n > FEW && sizes.sum::<usize>() > MAX_KEY_SET_BYTES {
        return Err(Error::LimitExceeded(what));
    }
    Ok(())
}
