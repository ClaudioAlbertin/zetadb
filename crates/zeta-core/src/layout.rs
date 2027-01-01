//! How records and index entries map onto the single ordered byte keyspace
//! (SPEC R-PART-1).
//!
//! Every storage key starts with a 6-byte prefix: a number (u32 BE), then an
//! index id (u16 BE). The number is a group's or a shard's:
//!
//! - **A group's own things** lie under its number, which is below
//!   [`FIRST_SHARD`]: how far it has applied its log, its time, the
//!   transactions that wait, and which shards it owns.
//! - **All that belongs to a shard** lies under the shard's number and nowhere
//!   else, client sessions included. Only its definition says which group owns
//!   it. So it changes hands without being copied ([`crate::db::shard`]). A
//!   shard is a keyspace, and the number its id.
//!
//! So a group's state is its own stretch of keys and one for each of its
//! shards ([`span`]).
//!
//! | Entry of a shard | Storage key | Value |
//! |---|---|---|
//! | Record | `prefix(ks, 0) · enc(pk) · SEP` | [`crate::record::StoredRecord`] |
//! | Unique index entry | `prefix(ks, i) · enc(key) · SEP` | `enc(pk)` |
//! | Non-unique index entry | `prefix(ks, i) · enc(key) · SEP · enc(pk)` | empty |
//! | Change feed entry | `prefix(ks, CHANGES) · commit_ts · enc(pk)` | kind: live or deleted |
//! | Delete marker | `prefix(ks, DELETED) · enc(pk)` | commit_ts |
//! | Expiry | `prefix(ks, EXPIRY) · expires_at_ms · enc(pk)` | empty |
//! | Definition | `prefix(ks, DEFINITION)` | [`crate::catalog::KeyspaceDef`] |
//!
//! `SEP` (0x02) is below every tuple tag, so an entry for tuple `t` sorts
//! before entries for tuples that extend `t`, and exact lookups never match
//! longer keys.

use std::ops::Bound;

use crate::tuple::Tuple;

pub const SEP: u8 = 0x02;
pub const PREFIX_LEN: usize = 6;
/// The first number of a shard. Those below are the groups'.
pub const FIRST_SHARD: u32 = 1 << 16;
/// The most groups the layout can name.
pub const MAX_GROUPS: u32 = FIRST_SHARD;

/// The number that group `group`'s own things lie under. The caller checks
/// `group < MAX_GROUPS`.
pub fn system_ks(group: u32) -> u32 {
    assert!(group < MAX_GROUPS, "group id {group} out of bounds");
    group
}

/// Every storage key under number `id`: `[lo, hi)`.
pub fn span(id: u32) -> ([u8; 4], [u8; 4]) {
    // Invariant: no shard gets the last number.
    let next = id.checked_add(1).expect("a number after it");
    (id.to_be_bytes(), next.to_be_bytes())
}

/// The number, the index id and the rest of a storage key.
pub fn parse(key: &[u8]) -> Option<(u32, u16, &[u8])> {
    let (id, rest) = key.split_first_chunk()?;
    let (index, rest) = rest.split_first_chunk()?;
    Some((u32::from_be_bytes(*id), u16::from_be_bytes(*index), rest))
}

/// The shards that a group owns, under its own number: shard (u32 BE) → the
/// term of its definition (u32 BE). It sorts before all else of the group, so whoever reads a snapshot
/// knows them first.
pub const SHARDS_INDEX: u16 = 0;
pub const META_INDEX: u16 = 1;
/// The meta group's directory (R-PART-6): in group [`META_GROUP`]'s
/// system keyspace, each keyspace's name → its definition, which names
/// the group that owns it.
pub const DIRECTORY_INDEX: u16 = 11;
/// The cluster's nodes (R-REPL-4b): in group [`META_GROUP`]'s system
/// keyspace, each node's slot → whether it was removed, its zone
/// and its region.
pub const NODES_INDEX: u16 = 12;
/// Where each group's replicas are to be (R-PART-7): in group
/// [`META_GROUP`]'s system keyspace, group (u32 BE) → its replicas; under
/// the meta group's own number, the table's version and the factor.
pub const PLACEMENT_INDEX: u16 = 15;
/// The transactions that an ordered group has in its log and remembers
/// ([`crate::db::Db::begin_order`]), in its system keyspace: the caller's key
/// and row.
pub const ORDER_INDEX: u16 = 16;
/// The shards that a group gave to another, under its own number: shard (u32
/// BE) → [`crate::catalog::Given`]. It goes once the group has the shard again.
pub const GIVEN_INDEX: u16 = 17;
/// The group that holds the directory and the catalog of every keyspace
/// (R-PART-6). In a cluster it holds no keyspace itself (E-0250).
pub const META_GROUP: u32 = 0;
pub const PRIMARY_INDEX: u16 = 0;
/// The index ids from here on are not those of indexes, but of what else
/// belongs to a shard.
pub const FIRST_OTHER: u16 = 0xFFF0;
/// The shard's definition.
pub const DEFINITION_INDEX: u16 = FIRST_OTHER;
/// Change feeds (R-CDC-1..6): one entry per record of a keyspace that keeps
/// a feed, `commit_ts · enc(pk)` → [`CHANGE_LIVE`] or [`CHANGE_DELETED`], at
/// the commit timestamp of the record's latest state.
pub const CHANGES_INDEX: u16 = FIRST_OTHER + 1;
/// Delete markers' timestamps, `enc(pk)` → commit timestamp (u64 BE), so
/// that a later write of the key finds its marker.
pub const DELETED_INDEX: u16 = FIRST_OTHER + 2;
/// How far old delete markers are purged (R-CDC-5): `E` (u64 BE), then the
/// encoded primary key of the last feed entry visited at `E` if the purge
/// stopped there: every marker above `E` is still kept.
pub const PURGED_INDEX: u16 = FIRST_OTHER + 3;
/// How much the delete markers of each minute take (R-CDC-5): the minute of
/// their commit timestamps (u64 BE) → bytes (u64 BE), about, before
/// compression.
pub const MARKER_SIZE_INDEX: u16 = FIRST_OTHER + 4;
/// When records expire (R-API-9): one entry per record that does,
/// `expires_at_ms · enc(pk)`, so the earliest come first.
pub const EXPIRY_INDEX: u16 = FIRST_OTHER + 5;
/// Client sessions (R-API-6): one header per session, `id` (16 bytes,
/// big-endian) → when it was last used.
pub const SESSION_INDEX: u16 = FIRST_OTHER + 6;
/// Remembered replies: `id · slot` (u16, big-endian) → sequence number
/// and reply.
pub const REPLY_INDEX: u16 = FIRST_OTHER + 7;
/// Of a shard that changed hands: this replica has no history of it below this
/// timestamp (u64 BE).
pub const HISTORY_INDEX: u16 = FIRST_OTHER + 8;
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
    let (ks, index, rest) = parse(key)?;
    if ks < FIRST_SHARD || index != PRIMARY_INDEX || rest.last() != Some(&SEP) {
        return None;
    }
    Some((ks, &rest[..rest.len() - 1]))
}

/// A record's change feed entry (R-CDC-1): by commit timestamp, then
/// primary key.
pub fn change_key(ks: u32, ts: u64, pk_enc: &[u8]) -> Vec<u8> {
    let mut k = change_prefix(ks);
    k.extend_from_slice(&ts.to_be_bytes());
    k.extend_from_slice(pk_enc);
    k
}

/// Every change feed entry of keyspace `ks` starts with this.
pub fn change_prefix(ks: u32) -> Vec<u8> {
    prefix(ks, CHANGES_INDEX)
}

/// A record's entry in its keyspace's index of expiries (R-API-9).
pub fn expiry_key(ks: u32, expires_at_ms: u64, pk_enc: &[u8]) -> Vec<u8> {
    let mut k = expiry_from(ks, expires_at_ms);
    k.extend_from_slice(pk_enc);
    k
}

/// Where the entries of keyspace `ks` that expire at `expires_at_ms` or
/// later start in its index of expiries.
pub fn expiry_from(ks: u32, expires_at_ms: u64) -> Vec<u8> {
    let mut k = prefix(ks, EXPIRY_INDEX);
    k.extend_from_slice(&expires_at_ms.to_be_bytes());
    k
}

/// The expiry and encoded primary key an entry of an index of expiries
/// names, or `None` for any other key.
pub fn parse_expiry_key(key: &[u8]) -> Option<(u64, &[u8])> {
    let (_, index, rest) = parse(key)?;
    let (t, pk_enc) = rest.split_first_chunk()?;
    (index == EXPIRY_INDEX).then_some((u64::from_be_bytes(*t), pk_enc))
}

/// That group `sys` owns shard `id`.
pub fn shard_key(sys: u32, id: u32) -> Vec<u8> {
    let mut k = prefix(sys, SHARDS_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// The shard that such a key names, or `None` for any other key.
pub fn parse_shard_key(key: &[u8]) -> Option<u32> {
    let (sys, index, rest) = parse(key)?;
    let own = sys < FIRST_SHARD && index == SHARDS_INDEX;
    own.then(|| rest.try_into().ok().map(u32::from_be_bytes))?
}

/// That group `sys` gave shard `id` away.
pub fn given_key(sys: u32, id: u32) -> Vec<u8> {
    let mut k = prefix(sys, GIVEN_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// The shard that [`given_key`] is about, whichever group gave it.
pub fn parse_given_key(key: &[u8]) -> Option<u32> {
    let (_, index, rest) = parse(key)?;
    let id = rest.try_into().ok().filter(|_| index == GIVEN_INDEX)?;
    Some(u32::from_be_bytes(id))
}

/// From when on this replica has the history of shard `id`.
pub fn history_key(id: u32) -> Vec<u8> {
    prefix(id, HISTORY_INDEX)
}

/// Where the definition of shard `id` is.
pub fn definition_key(id: u32) -> Vec<u8> {
    prefix(id, DEFINITION_INDEX)
}

/// Keyspace `name`'s entry in the meta group's directory.
pub fn directory_key(name: &str) -> Vec<u8> {
    let mut k = prefix(system_ks(META_GROUP), DIRECTORY_INDEX);
    k.extend_from_slice(name.as_bytes());
    k
}

/// Node `slot`'s entry in the meta group's table of nodes.
pub fn node_key(slot: u64) -> Vec<u8> {
    let mut k = prefix(system_ks(META_GROUP), NODES_INDEX);
    k.extend_from_slice(&slot.to_be_bytes());
    k
}

/// Group `group`'s entry in the meta group's table of placements.
pub fn placement_key(group: u32) -> Vec<u8> {
    let mut k = prefix(system_ks(META_GROUP), PLACEMENT_INDEX);
    k.extend_from_slice(&group.to_be_bytes());
    k
}

/// Where keyspace `ks`'s marker purge stands.
pub fn purged_key(ks: u32) -> Vec<u8> {
    prefix(ks, PURGED_INDEX)
}

/// Where a deleted record's marker timestamp is kept.
pub fn deleted_key(ks: u32, pk_enc: &[u8]) -> Vec<u8> {
    let mut k = prefix(ks, DELETED_INDEX);
    k.extend_from_slice(pk_enc);
    k
}

/// Where the size of keyspace `ks`'s delete markers of a minute is kept.
pub fn marker_size_key(ks: u32, minute: u64) -> Vec<u8> {
    let mut k = prefix(ks, MARKER_SIZE_INDEX);
    k.extend_from_slice(&minute.to_be_bytes());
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

pub fn session_key(shard: u32, id: u128) -> Vec<u8> {
    let mut k = prefix(shard, SESSION_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

pub fn reply_key(shard: u32, id: u128, slot: u16) -> Vec<u8> {
    let mut k = prefix(shard, REPLY_INDEX);
    k.extend_from_slice(&id.to_be_bytes());
    k.extend_from_slice(&slot.to_be_bytes());
    k
}

pub fn order_key(sys: u32, key: &[u8]) -> Vec<u8> {
    let mut k = prefix(sys, ORDER_INDEX);
    k.extend_from_slice(key);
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
    let (from, to) = key_bounds(start, end);
    let with = |k: Vec<u8>| [prefix(ks, index), k].concat();
    (Bound::Included(with(from)), Bound::Excluded(with(to)))
}

/// The same bounds for the encoded keys alone: the first, included, and the end,
/// excluded.
pub fn key_bounds(start: &Bound<Tuple>, end: &Bound<Tuple>) -> (Vec<u8>, Vec<u8>) {
    // After every key that begins with `k`: no component begins with it.
    let after = |mut k: Vec<u8>| {
        k.push(0xFF);
        k
    };
    let from = match start {
        Bound::Unbounded => Vec::new(),
        Bound::Included(t) => t.encode(),
        Bound::Excluded(t) => after(t.encode()),
    };
    let to = match end {
        Bound::Unbounded => after(Vec::new()),
        Bound::Included(t) => after(t.encode()),
        Bound::Excluded(t) => t.encode(),
    };
    (from, to)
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
}
