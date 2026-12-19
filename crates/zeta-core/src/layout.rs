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
//! | Change feed entry | `prefix(sys, 8) · ks · commit_ts · enc(pk)` | kind: live or deleted |
//! | Delete marker | `prefix(sys, 9) · ks · enc(pk)` | commit_ts |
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

/// The range that holds keyspace `name` in a cluster of `ranges` fixed
/// ranges (step M2 of the multi-range plan): a keyspace lives wholly in one
/// range, picked by a hash of its name. FNV-1a, so every client and server
/// agrees on it forever.
pub fn keyspace_range(name: &str, ranges: u32) -> u32 {
    assert!(ranges > 0, "a cluster has at least one range");
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h % u64::from(ranges)) as u32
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
/// Cross-range transactions (R-TXN-6), in a range's system keyspace:
/// locks by the storage key they hold, intents and markers by transaction
/// id, records at the anchor.
pub const LOCK_INDEX: u16 = 4;
pub const INTENT_INDEX: u16 = 5;
pub const RECORD_INDEX: u16 = 6;
pub const DONE_INDEX: u16 = 7;
/// Change feeds (R-CDC-1..6), in a range's system keyspace: one entry per
/// record of each keyspace that keeps a feed, `ks · commit_ts · enc(pk)`
/// → [`CHANGE_LIVE`] or [`CHANGE_DELETED`], at the commit timestamp of
/// the record's latest state.
pub const CHANGES_INDEX: u16 = 8;
/// Delete markers' timestamps, `ks · enc(pk)` → commit timestamp (u64
/// BE), so that a later write of the key finds its marker.
pub const DELETED_INDEX: u16 = 9;
/// How far each keyspace's old delete markers are purged (R-CDC-5),
/// `ks` → `E` (u64 BE), then the encoded primary key of the last feed
/// entry visited at `E` if the purge stopped there: every marker above
/// `E` is still kept.
pub const PURGED_INDEX: u16 = 10;
pub const PRIMARY_INDEX: u16 = 0;
pub const CHANGE_LIVE: u8 = 0;
pub const CHANGE_DELETED: u8 = 1;

pub fn prefix(ks: u32, index: u16) -> Vec<u8> {
    let mut v = Vec::with_capacity(64);
    v.extend_from_slice(&ks.to_be_bytes());
    v.extend_from_slice(&index.to_be_bytes());
    v
}

/// The bounds of every key that starts with `p`, whatever bytes follow
/// it. (`p` followed by 0xFF is not such a bound: a key may continue with
/// 0xFF, as a session id's first byte may be.)
pub fn prefix_range(p: &[u8]) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let mut end = p.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return (Bound::Included(p.to_vec()), Bound::Excluded(end));
        }
    }
    (Bound::Included(p.to_vec()), Bound::Unbounded)
}

pub fn record_key(ks: u32, pk_enc: &[u8]) -> Vec<u8> {
    let mut k = prefix(ks, PRIMARY_INDEX);
    k.extend_from_slice(pk_enc);
    k.push(SEP);
    k
}

/// The keyspace and encoded primary key of a record's storage key, or
/// `None` for any other key.
pub fn parse_record_key(key: &[u8]) -> Option<(u32, &[u8])> {
    let ks = u32::from_be_bytes(key.get(..4)?.try_into().ok()?);
    let index = u16::from_be_bytes(key.get(4..PREFIX_LEN)?.try_into().ok()?);
    let is_system = ks & ((1 << RANGE_SHIFT) - 1) == 0;
    if is_system || index != PRIMARY_INDEX || key.last() != Some(&SEP) {
        return None;
    }
    Some((ks, &key[PREFIX_LEN..key.len() - 1]))
}

/// A record's change feed entry (R-CDC-1): in its range's system
/// keyspace, by keyspace, then commit timestamp, then primary key.
pub fn change_key(ks: u32, ts: u64, pk_enc: &[u8]) -> Vec<u8> {
    let mut k = change_prefix(ks);
    k.extend_from_slice(&ts.to_be_bytes());
    k.extend_from_slice(pk_enc);
    k
}

/// Every change feed entry of keyspace `ks` starts with this.
pub fn change_prefix(ks: u32) -> Vec<u8> {
    let mut k = prefix(system_ks(range_of(ks)), CHANGES_INDEX);
    k.extend_from_slice(&ks.to_be_bytes());
    k
}

/// Where keyspace `ks`'s marker purge stands.
pub fn purged_key(ks: u32) -> Vec<u8> {
    let mut k = prefix(system_ks(range_of(ks)), PURGED_INDEX);
    k.extend_from_slice(&ks.to_be_bytes());
    k
}

/// Where a deleted record's marker timestamp is kept.
pub fn deleted_key(ks: u32, pk_enc: &[u8]) -> Vec<u8> {
    let mut k = prefix(system_ks(range_of(ks)), DELETED_INDEX);
    k.extend_from_slice(&ks.to_be_bytes());
    k.extend_from_slice(pk_enc);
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

/// The lock on storage key `key` (R-TXN-6).
pub fn lock_key(sys: u32, key: &[u8]) -> Vec<u8> {
    let mut k = prefix(sys, LOCK_INDEX);
    k.extend_from_slice(key);
    k
}

/// A cross-range transaction's entry in index `index` of the system
/// keyspace, by its id.
pub fn xtxn_key(sys: u32, index: u16, id: u128) -> Vec<u8> {
    let mut k = prefix(sys, index);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prefix_range_holds_every_key_with_the_prefix() {
        let p = prefix(7, 3);
        let (lo, hi) = prefix_range(&p);
        let inside = |k: &[u8]| {
            let above = matches!(&lo, Bound::Included(l) if k >= l.as_slice());
            let below = match &hi {
                Bound::Excluded(h) => k < h.as_slice(),
                Bound::Unbounded => true,
                Bound::Included(_) => unreachable!("never inclusive"),
            };
            above && below
        };
        for tail in [&[][..], &[0x00], &[0xFF], &[0xFF, 0xFF, 0x01]] {
            let k = [p.as_slice(), tail].concat();
            assert!(inside(&k), "{k:?}");
        }
        assert!(!inside(&prefix(7, 4)));
        assert!(!inside(&prefix(7, 2)));
        assert_eq!(prefix_range(&[0xFF, 0xFF]).1, Bound::Unbounded);
        assert_eq!(prefix_range(&[1, 0xFF]).1, Bound::Excluded(vec![2]));
    }

    #[test]
    fn keyspace_ranges_are_stable_and_spread() {
        // Fixed forever: clients and servers of any version must agree.
        assert_eq!(super::keyspace_range("accounts", 1), 0);
        let fnv = super::keyspace_range("a", u32::MAX);
        assert_eq!(
            fnv,
            (0xaf63_dc4c_8601_ec8c_u64 % u64::from(u32::MAX)) as u32
        );
        let mut seen = [0u32; 8];
        for i in 0..800 {
            seen[super::keyspace_range(&format!("ks{i}"), 8) as usize] += 1;
        }
        assert!(seen.iter().all(|&n| n > 50), "{seen:?}");
    }
}
