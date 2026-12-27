//! Reading a keyspace's change feed (R-CDC-1..4, E-0131).
//!
//! A round reads, as of the range's resolved timestamp `W`, every feed
//! entry committed after the cursor's timestamp `c` and at or before `W`,
//! with each record's state at `W`, and ends with the watermark `W`. A
//! record changed again after `W` still has its entry at or below `W` in
//! the view at `W`, so a round misses nothing, and the next one starts
//! from `W`. Pages of one round share `W`, unless it expires:
//!
//! A round whose `W` falls out of the history window moves on to the
//! oldest timestamp still kept, `W'`, and goes on past the last entry
//! sent; the oldest, so the round takes on as little new work as it can.
//! It may still fail if `W'` is unresolved or expires as it is read.
//! Entries are in commit order, so every record not yet sent has its
//! entry at `W'` past that point, and every record changed after `W`
//! is sent again in its state at `W'`; the round then ends exact at
//! `W'`, re-sending some changes as at-least-once delivery allows. A
//! bootstrap round skips delete markers only up to its first `W`
//! (`quiet`): a record sent from it and deleted later needs its delete.

use std::ops::Bound;

use crate::db::{Db, read_record};
use crate::error::{Error, Result};
use crate::layout;
use crate::limits::{EMPTY_ENTRY_BYTES, MAX_SCAN_BYTES};
use crate::lsm::WriteView;
use crate::tuple::Tuple;
use crate::types::{Change, ChangesFrom, ChangesPage, ChangesRequest, Record, in_bounds};

const CURSOR_FORMAT: u8 = 2;
const CURSOR_HEAD: usize = 29;

/// Where a feed read stands: changes after `from`, up to `upto` (the
/// round's watermark, 0 before a round starts), past feed entry `after`.
/// Delete markers at or below `quiet` are left out (a bootstrap's).
struct Position {
    ks: u32,
    from: u64,
    upto: u64,
    quiet: u64,
    after: Option<Vec<u8>>,
}

impl Position {
    fn encode(&self) -> Vec<u8> {
        let mut v = vec![CURSOR_FORMAT];
        v.extend_from_slice(&self.ks.to_be_bytes());
        v.extend_from_slice(&self.from.to_be_bytes());
        v.extend_from_slice(&self.upto.to_be_bytes());
        v.extend_from_slice(&self.quiet.to_be_bytes());
        if let Some(a) = &self.after {
            v.extend_from_slice(a);
        }
        v
    }

    fn decode(b: &[u8]) -> Result<Position> {
        let bad = || Error::InvalidArgument("bad change feed cursor".into());
        if b.len() < CURSOR_HEAD || b[0] != CURSOR_FORMAT {
            return Err(bad());
        }
        let u64_at = |i: usize| u64::from_be_bytes(b[i..i + 8].try_into().expect("8 bytes"));
        let p = Position {
            ks: u32::from_be_bytes(b[1..5].try_into().expect("4 bytes")),
            from: u64_at(5),
            upto: u64_at(13),
            quiet: u64_at(21),
            after: (b.len() > CURSOR_HEAD).then(|| b[CURSOR_HEAD..].to_vec()),
        };
        // A position inside a round lies within the round's span, and
        // only a bootstrap round leaves markers out.
        if p.upto != 0 && p.from > p.upto || p.quiet > p.upto || p.from != 0 && p.quiet != 0 {
            return Err(bad());
        }
        if let Some(a) = &p.after {
            // The last entry read lies within the round: after `from`.
            let prefix = layout::change_prefix(p.ks);
            let ts = a
                .strip_prefix(prefix.as_slice())
                .and_then(|r| r.get(..8))
                .map(|t| u64::from_be_bytes(t.try_into().expect("8 bytes")));
            if p.upto == 0 || !ts.is_some_and(|t| p.from < t && t <= p.upto) {
                return Err(bad());
            }
        }
        Ok(p)
    }
}

impl Db {
    /// One page of keyspace `req.keyspace`'s change feed (R-CDC-1..4).
    pub fn changes(&self, req: &ChangesRequest) -> Result<ChangesPage> {
        if req.limit == 0 {
            return Err(Error::InvalidArgument(
                "change feed page limit must be at least 1".into(),
            ));
        }
        // Before the catalog, which is empty without a replica.
        let resolved = self.resolved_ts()?;
        if resolved == 0 {
            return Err(Error::NotResolved { resolved });
        }
        let cat = self.catalog();
        let ks = cat.get(&req.keyspace)?.clone();
        if !ks.changes {
            return Err(Error::InvalidArgument(format!(
                "keyspace {} keeps no change feed",
                ks.name
            )));
        }
        let pos = match &req.from {
            ChangesFrom::Beginning => Position {
                ks: ks.id,
                from: 0,
                upto: 0,
                quiet: 0,
                after: None,
            },
            ChangesFrom::Timestamp(t) => Position {
                ks: ks.id,
                from: *t,
                upto: 0,
                quiet: 0,
                after: None,
            },
            ChangesFrom::Now => {
                let w = resolved;
                return Ok(ChangesPage {
                    resolved,
                    changes: Vec::new(),
                    watermark: Some(w),
                    cursor: Position {
                        ks: ks.id,
                        from: w,
                        upto: 0,
                        quiet: 0,
                        after: None,
                    }
                    .encode(),
                });
            }
            ChangesFrom::Cursor(c) => {
                let p = Position::decode(c)?;
                if p.ks != ks.id {
                    return Err(Error::InvalidArgument(
                        "change feed cursor of another keyspace".into(),
                    ));
                }
                p
            }
        };
        // A new round reads up to the resolved timestamp; a round under
        // way keeps its own.
        let upto = match pos.upto {
            0 => {
                // A start or an end this replica has not resolved (a
                // timestamp from the future, or a cursor from a replica
                // ahead of this one) cannot be answered with a watermark
                // yet.
                let upto = req.upto.unwrap_or(resolved);
                if pos.from > resolved || upto > resolved {
                    return Err(Error::NotResolved { resolved });
                }
                upto
            }
            w => w,
        };
        if upto <= pos.from {
            // Nothing committed since: the consumer is exact at `from`.
            return Ok(ChangesPage {
                resolved,
                changes: Vec::new(),
                watermark: Some(pos.from),
                cursor: Position {
                    upto: 0,
                    quiet: 0,
                    after: None,
                    ..pos
                }
                .encode(),
            });
        }
        let (upto, at) = match self.at(upto) {
            // The round outlived the history, or was asked to end below
            // it: go on at the oldest state kept, which is above `upto`.
            Err(Error::SnapshotExpired) if pos.upto != 0 || req.upto.is_some() => {
                let floor = self.history_floor()?;
                if floor <= upto {
                    return Err(Error::SnapshotExpired);
                }
                (floor, self.at(floor)?)
            }
            r => (upto, r?),
        };
        // A bootstrap leaves out the deletions up to its first watermark.
        let quiet = match (pos.from, pos.upto) {
            (0, 0) => upto,
            _ => pos.quiet,
        };
        // The round needs every delete marker above `from`, or above
        // `quiet` in a bootstrap; those up to the purge's `E` may be gone
        // (R-CDC-5).
        let needs = if pos.from != 0 { pos.from } else { quiet };
        if needs < purged_in(&at.view, ks.id)?.0 {
            return Err(Error::CursorExpired);
        }
        let prefix = layout::change_prefix(ks.id);
        let bound = |ts: u64| {
            let mut k = prefix.clone();
            k.extend_from_slice(&ts.to_be_bytes());
            k
        };
        // Invariant: from < upto, so from + 1 does not overflow.
        let lo_key = bound(pos.from + 1);
        let hi_key = upto.checked_add(1).map(bound);
        let lo = match &pos.after {
            Some(a) => Bound::Excluded(a.as_slice()),
            None => Bound::Included(lo_key.as_slice()),
        };
        let hi = match &hi_key {
            Some(h) => Bound::Excluded(h.as_slice()),
            None => Bound::Excluded(&prefix_end(&prefix)[..]),
        };
        let mut changes = Vec::new();
        let mut visited = 0u32;
        // A page fits in a response, whatever the records' size.
        let mut bytes = 0;
        let mut last = None;
        // Whether an entry follows the last one visited.
        let mut more = false;
        at.view.scan(lo, hi, false, |k, v| {
            if visited == req.limit || bytes >= MAX_SCAN_BYTES {
                more = true;
                return Ok(false);
            }
            visited += 1;
            // Whether or not it is one the page returns.
            bytes += EMPTY_ENTRY_BYTES + k.len();
            last = Some(k.to_vec());
            let rest = &k[prefix.len()..];
            let (ts, pk_enc) = rest.split_at(8);
            let ts = u64::from_be_bytes(ts.try_into().expect("8 bytes"));
            if v == [layout::CHANGE_DELETED] && ts <= quiet {
                return Ok(true);
            }
            let pk = Tuple::decode(pk_enc)?;
            if !in_bounds(&pk, &req.start, &req.end) {
                return Ok(true);
            }
            let record = match v {
                [layout::CHANGE_LIVE] => {
                    // Invariant: an entry visible at `upto` names a record
                    // live at `upto` (Db::check_changes).
                    let r = read_record(&at.view, &ks, pk_enc)?;
                    Some(r.ok_or_else(|| {
                        Error::Corruption("a change feed entry names a missing record".into())
                    })?)
                }
                [layout::CHANGE_DELETED] => None,
                _ => return Err(Error::Corruption("bad change feed entry".into())),
            };
            let cursor = Position {
                ks: ks.id,
                from: pos.from,
                upto,
                quiet,
                after: Some(k.to_vec()),
            }
            .encode();
            bytes += 64 + pk.size() + cursor.len() + record.as_ref().map_or(0, Record::size);
            changes.push(Change {
                pk,
                ts,
                record,
                cursor,
            });
            Ok(true)
        })?;
        Ok(if more {
            ChangesPage {
                resolved,
                changes,
                watermark: None,
                cursor: Position {
                    ks: ks.id,
                    from: pos.from,
                    upto,
                    quiet,
                    after: last,
                }
                .encode(),
            }
        } else {
            ChangesPage {
                resolved,
                changes,
                watermark: Some(upto),
                cursor: Position {
                    ks: ks.id,
                    from: upto,
                    upto: 0,
                    quiet: 0,
                    after: None,
                }
                .encode(),
            }
        })
    }
}

/// How long delete markers are kept (R-CDC-5).
pub const CDC_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;
/// Feed entries a range visits at least in the purge that starts about once
/// a second (R-LAT-3). While that leaves some, each entry goes on with
/// at least twice what it added, so the purge keeps up with any rate of
/// deletions.
pub(crate) const PURGE_VISITS: usize = 1024;
/// The most bytes of keys one purge visits: several times what an entry's
/// worth of requests adds.
const PURGE_MOST_BYTES: usize = 16 << 20;

/// Keyspace `ks`'s purge state in `view`: every delete marker above `E`
/// is kept, and the purge goes on after the entry at `E` with this key.
fn purged_in(view: &crate::lsm::ReadView, ks: u32) -> Result<(u64, Option<Vec<u8>>)> {
    match view.get(&layout::purged_key(ks))? {
        None => Ok((0, None)),
        Some(v) if v.len() >= 8 => {
            let e = u64::from_be_bytes(v[..8].try_into().expect("8 bytes"));
            Ok((e, (v.len() > 8).then(|| v[8..].to_vec())))
        }
        Some(_) => Err(Error::Corruption("bad marker purge state".into())),
    }
}

/// Whether a commit at `ts`, after one at `prev`, purges delete markers:
/// the first in each second. Replicas commit the same entries at the
/// same timestamps, so they purge alike.
pub(crate) fn purge_due(prev: u64, ts: u64) -> bool {
    crate::hlc::millis(prev) / 1000 != crate::hlc::millis(ts) / 1000
}

/// Remove, within this commit, delete markers at or below `cutoff` from
/// the feeds of range `sys`'s keyspaces, visiting at most `budget` feed
/// entries (R-CDC-5). Each keyspace goes on from where its last purge
/// stopped, so live records' entries are passed once. Whether that was all
/// there is to purge.
pub(crate) fn purge_markers(
    w: &mut WriteView,
    sys: u32,
    cat: &crate::catalog::Catalog,
    cutoff: u64,
    mut budget: usize,
) -> Result<bool> {
    if cutoff == 0 {
        return Ok(true);
    }
    let range = layout::range_of(sys);
    let mut ids: Vec<u32> = cat
        .by_name
        .values()
        .filter(|d| d.changes && layout::range_of(d.id) == range)
        .map(|d| d.id)
        .collect();
    ids.sort_unstable();
    // Start at a different keyspace each second, so that one with a
    // backlog does not hold the others back.
    let first = if ids.is_empty() {
        0
    } else {
        (crate::hlc::millis(cutoff) / 1000) as usize % ids.len()
    };
    let mut bytes = 0;
    for i in 0..ids.len() {
        if budget == 0 || bytes >= PURGE_MOST_BYTES {
            break;
        }
        let ks = ids[(first + i) % ids.len()];
        let (e, resume) = purged_in(w.base(), ks)?;
        if e >= cutoff {
            continue;
        }
        let prefix = layout::change_prefix(ks);
        let lo_key = match &resume {
            Some(pk) => layout::change_key(ks, e, pk),
            // Invariant: e < cutoff, so e + 1 does not overflow.
            None => layout::change_key(ks, e + 1, &[]),
        };
        let lo = match resume {
            Some(_) => Bound::Excluded(lo_key.as_slice()),
            None => Bound::Included(lo_key.as_slice()),
        };
        // Invariant: cutoff is a resolved timestamp, below u64::MAX.
        let hi_key = layout::change_key(ks, cutoff + 1, &[]);
        let mut seen: Vec<(u64, Vec<u8>, bool)> = Vec::new();
        // Whether it stopped with an entry left.
        let mut full = false;
        w.base()
            .scan(lo, Bound::Excluded(hi_key.as_slice()), false, |k, v| {
                if seen.len() == budget || bytes >= PURGE_MOST_BYTES {
                    full = true;
                    return Ok(false);
                }
                bytes += k.len();
                let (ts, pk) = k[prefix.len()..].split_at(8);
                let ts = u64::from_be_bytes(ts.try_into().expect("8 bytes"));
                seen.push((ts, pk.to_vec(), v == [layout::CHANGE_DELETED]));
                Ok(true)
            })?;
        // Nothing to visit: leave `E` where it is, sound and unwritten,
        // so an idle range adds no write a second per keyspace.
        if seen.is_empty() {
            continue;
        }
        let done = !full;
        budget -= seen.len();
        for (ts, pk, deleted) in &seen {
            if !*deleted {
                continue;
            }
            w.remove(&layout::change_key(ks, *ts, pk))?;
            // A write in this commit may have re-created the record and
            // taken its marker already.
            let dk = layout::deleted_key(ks, pk);
            if w.get_untracked(&dk)?.as_deref() == Some(&ts.to_be_bytes()[..]) {
                w.remove(&dk)?;
            }
        }
        let state = match (done, seen.last()) {
            (true, _) | (false, None) => cutoff.to_be_bytes().to_vec(),
            (false, Some((ts, pk, _))) => [&ts.to_be_bytes()[..], pk].concat(),
        };
        w.insert(&layout::purged_key(ks), &state)?;
    }
    Ok(budget > 0 && bytes < PURGE_MOST_BYTES)
}

/// About how much a delete marker takes, its feed entry included, from its
/// key's length.
pub(crate) fn marker_size(deleted_key: &[u8]) -> u64 {
    2 * deleted_key.len() as u64 + 32
}

/// The minute a marker's size counts for, from its timestamp.
pub(crate) fn marker_minute(marker: &[u8]) -> Result<u64> {
    let ts = marker
        .try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| Error::Corruption("bad delete marker".into()))?;
    Ok(crate::hlc::millis(ts) / MINUTE_MS)
}

pub const MINUTE_MS: u64 = 60_000;

/// How much more or less delete markers take, by the minute.
pub(crate) type MarkerSizes = std::collections::BTreeMap<u64, i64>;

/// Add what the delete markers written so far take, and what those removed
/// took.
pub(crate) fn count_markers(w: &WriteView, sys: u32, change: &mut MarkerSizes) -> Result<()> {
    for (k, new) in w.writes_under(&layout::prefix(sys, layout::DELETED_INDEX)) {
        let size = marker_size(k) as i64;
        if let Some(old) = w.base().get(k)? {
            *change.entry(marker_minute(&old)?).or_default() -= size;
        }
        if let Some(new) = new {
            *change.entry(marker_minute(new)?).or_default() += size;
        }
    }
    Ok(())
}

/// At the end of a commit: note how much the delete markers it added and
/// removed take (R-CDC-5).
pub(crate) fn note_markers(w: &mut WriteView, sys: u32) -> Result<()> {
    let mut change = MarkerSizes::new();
    count_markers(w, sys, &mut change)?;
    store_markers(w, sys, change)
}

pub(crate) fn store_markers(w: &mut WriteView, sys: u32, change: MarkerSizes) -> Result<()> {
    for (minute, by) in change {
        if by == 0 {
            continue;
        }
        let key = layout::marker_size_key(sys, minute);
        let had = w.base().get(&key)?.map_or(Ok(0), |v| marker_bytes(&v))?;
        // Every marker was counted when it was added, unless by a version
        // before this was: a size to go by must not stop the replica.
        let has = had.saturating_add_signed(by);
        if has == 0 {
            w.remove(&key)?;
        } else {
            w.insert(&key, &has.to_be_bytes())?;
        }
    }
    Ok(())
}

pub(crate) fn marker_bytes(v: &[u8]) -> Result<u64> {
    v.try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| Error::Corruption("bad size of delete markers".into()))
}

/// The first key after every key that starts with `p`.
fn prefix_end(p: &[u8]) -> Vec<u8> {
    match layout::prefix_range(p).1 {
        Bound::Excluded(e) => e,
        // Invariant: a change prefix starts with a system keyspace id
        // below the last, so it has a successor.
        _ => unreachable!("a change prefix has a successor"),
    }
}
