//! Hard limits (SPEC §2.3). Requests over a limit are rejected, never truncated.

pub const MAX_KEY_BYTES: usize = 1024;
pub const MAX_VALUE_BYTES: usize = 1 << 20;
pub const MAX_INDEXES_PER_KEYSPACE: usize = 32;
pub const MAX_KEYS_PER_RECORD: usize = 64;
pub const MAX_SCAN_LIMIT: u32 = 1000;
pub const MAX_SCAN_BYTES: usize = 4 << 20;
pub const MAX_NAME_BYTES: usize = 128;
/// Conditions plus operations in one transaction (R-TXN-1, SPEC §2.3).
pub const MAX_TXN_PARTS: usize = 256;
