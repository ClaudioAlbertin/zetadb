//! Hard limits (SPEC §2.3). Requests over a limit are rejected, never truncated.

pub const MAX_KEY_BYTES: usize = 1024;
/// The longest value an operator may allow, 1000 MiB: a write of one that
/// expects another as long must fit in a protobuf message, which ends at
/// 2 GiB. The limit in force is a setting, which the server checks on
/// requests; replicas do not check it as they apply the log, as they may
/// differ in it.
pub const MAX_VALUE_BYTES: usize = 1000 << 20;
pub const DEFAULT_MAX_VALUE_BYTES: usize = 1 << 20;
pub const MAX_INDEXES_PER_KEYSPACE: usize = 32;
pub const MAX_KEYS_PER_RECORD: usize = 64;
pub const MAX_SCAN_LIMIT: u32 = 1000;
pub const MAX_SCAN_BYTES: usize = 4 << 20;
pub const MAX_NAME_BYTES: usize = 128;
/// Records in one `get_many`, and operations in one `write_many` or one
/// step of `delete_range` (R-API-8).
pub const MAX_BATCH_OPS: usize = 1000;
/// Conditions plus operations in one transaction (R-TXN-1, SPEC §2.3).
pub const MAX_TXN_PARTS: usize = 256;

/// The longest time to live of a record, 100 years (R-API-9, SPEC §2.3).
pub const MAX_TTL_MS: u64 = 100 * 365 * 24 * 60 * 60 * 1000;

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
    "scan limit",
    "name length",
    "transaction size",
    "snapshot size",
    "changes per add",
    "batch size",
    "request size",
    "time to live",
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
