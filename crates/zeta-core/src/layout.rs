//! How records and index entries map onto the single ordered byte keyspace
//! (SPEC R-PART-1).
//!
//! Every storage key starts with a 6-byte prefix: keyspace id (u32 BE) then
//! index id (u16 BE). Index id 0 is the primary key.
//!
//! | Entry | Storage key | Value |
//! |---|---|---|
//! | Record | `prefix(ks, 0) · enc(pk) · SEP` | [`crate::record::StoredRecord`] |
//! | Unique index entry | `prefix(ks, i) · enc(key) · SEP` | `enc(pk)` |
//! | Non-unique index entry | `prefix(ks, i) · enc(key) · SEP · enc(pk)` | empty |
//!
//! `SEP` (0x02) is below every tuple tag, so an entry for tuple `t` sorts
//! before entries for tuples that extend `t`, and exact lookups never match
//! longer keys. Keyspace 0 is reserved for system data (the catalog and
//! metadata).

use std::ops::Bound;

use crate::tuple::Tuple;

pub const SEP: u8 = 0x02;
pub const PREFIX_LEN: usize = 6;
pub const SYSTEM_KS: u32 = 0;
pub const CATALOG_INDEX: u16 = 0;
pub const META_INDEX: u16 = 1;
/// Client sessions (R-API-6): one header per session, `id` (16 bytes,
/// big-endian) → when it was last used.
pub const SESSION_INDEX: u16 = 2;
/// Remembered replies: `id · slot` (u16, big-endian) → sequence number
/// and reply.
pub const REPLY_INDEX: u16 = 3;
pub const PRIMARY_INDEX: u16 = 0;

pub fn prefix(ks: u32, index: u16) -> Vec<u8> {
    let mut v = Vec::with_capacity(64);
    v.extend_from_slice(&ks.to_be_bytes());
    v.extend_from_slice(&index.to_be_bytes());
    v
}

pub fn record_key(ks: u32, pk_enc: &[u8]) -> Vec<u8> {
    let mut k = prefix(ks, PRIMARY_INDEX);
    k.extend_from_slice(pk_enc);
    k.push(SEP);
    k
}

pub fn unique_entry_key(ks: u32, index: u16, key_enc: &[u8]) -> Vec<u8> {
    let mut k = prefix(ks, index);
    k.extend_from_slice(key_enc);
    k.push(SEP);
    k
}

pub fn nonunique_entry_key(ks: u32, index: u16, key_enc: &[u8], pk_enc: &[u8]) -> Vec<u8> {
    let mut k = unique_entry_key(ks, index, key_enc);
    k.extend_from_slice(pk_enc);
    k
}

pub fn catalog_key(name: &str) -> Vec<u8> {
    let mut k = prefix(SYSTEM_KS, CATALOG_INDEX);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn session_key(id: u128) -> Vec<u8> {
    let mut k = prefix(SYSTEM_KS, SESSION_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

pub fn reply_key(id: u128, slot: u16) -> Vec<u8> {
    let mut k = prefix(SYSTEM_KS, REPLY_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k.extend_from_slice(&slot.to_be_bytes());
    k
}

pub fn meta_key(name: &str) -> Vec<u8> {
    let mut k = prefix(SYSTEM_KS, META_INDEX);
    k.extend_from_slice(name.as_bytes());
    k
}

/// Translate tuple bounds (with the prefix semantics of
/// [`crate::types::ScanRequest`]) into storage-key bounds within one index.
pub fn storage_bounds(
    ks: u32,
    index: u16,
    start: &Bound<Tuple>,
    end: &Bound<Tuple>,
) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let p = prefix(ks, index);
    let with = |t: &Tuple, ff: bool| {
        let mut k = p.clone();
        t.encode_into(&mut k);
        if ff {
            k.push(0xFF);
        }
        k
    };
    let lo = match start {
        Bound::Unbounded => Bound::Included(p.clone()),
        Bound::Included(t) => Bound::Included(with(t, false)),
        Bound::Excluded(t) => Bound::Included(with(t, true)),
    };
    let hi = match end {
        Bound::Unbounded => Bound::Excluded(with(&Tuple::default(), true)),
        Bound::Included(t) => Bound::Excluded(with(t, true)),
        Bound::Excluded(t) => Bound::Excluded(with(t, false)),
    };
    (lo, hi)
}
