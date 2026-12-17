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
//! longer keys.
//!
//! Each range owns a block of [`KEYSPACES_PER_RANGE`] keyspace ids, so its
//! keys form one contiguous span ([`range_span`]). The first keyspace of
//! the block holds the range's system data: its catalog, metadata and
//! client sessions. The range's own keyspaces take the ids after it. Range
//! 0 is keyspace 0 and up, the layout from before ranges existed.

use std::ops::Bound;

use crate::tuple::Tuple;

pub const SEP: u8 = 0x02;
pub const PREFIX_LEN: usize = 6;
/// Keyspace ids per range: range `r` owns `[r << 16, (r + 1) << 16)`.
pub const RANGE_SHIFT: u32 = 16;
pub const KEYSPACES_PER_RANGE: u32 = 1 << RANGE_SHIFT;
/// The most ranges the layout can name.
pub const MAX_RANGES: u32 = 1 << (32 - RANGE_SHIFT);

/// Range `range`'s system keyspace: the first of its block. The caller
/// checks `range < MAX_RANGES`.
pub fn system_ks(range: u32) -> u32 {
    assert!(range < MAX_RANGES, "range id {range} out of bounds");
    range << RANGE_SHIFT
}

/// The range that owns keyspace `ks`.
pub fn range_of(ks: u32) -> u32 {
    ks >> RANGE_SHIFT
}

/// Every storage key of range `range`: `[lo, hi)`, or to the end of the
/// keyspace for the last range (`hi` is `None`).
pub fn range_span(range: u32) -> (Vec<u8>, Option<Vec<u8>>) {
    let lo = system_ks(range).to_be_bytes().to_vec();
    let hi = (range + 1 < MAX_RANGES).then(|| system_ks(range + 1).to_be_bytes().to_vec());
    (lo, hi)
}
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

pub fn catalog_key(sys: u32, name: &str) -> Vec<u8> {
    let mut k = prefix(sys, CATALOG_INDEX);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn session_key(sys: u32, id: u128) -> Vec<u8> {
    let mut k = prefix(sys, SESSION_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

pub fn reply_key(sys: u32, id: u128, slot: u16) -> Vec<u8> {
    let mut k = prefix(sys, REPLY_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k.extend_from_slice(&slot.to_be_bytes());
    k
}

pub fn meta_key(sys: u32, name: &str) -> Vec<u8> {
    let mut k = prefix(sys, META_INDEX);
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
