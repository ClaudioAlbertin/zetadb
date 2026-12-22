//! Records that expire (R-API-9). An expiry is a deletion made by the log:
//! an entry starts by deleting the records due at its own commit
//! timestamp, on every replica alike, so nothing that reads has to know
//! about expiry.

use std::ops::Bound;

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::hlc;
use crate::layout;
use crate::limits::MAX_SCAN_BYTES;
use crate::lsm::{ReadView, WriteView};
use crate::record::StoredRecord;
use crate::types::BatchOp;

use super::Db;
use super::ops::{Counters, delete_record};

/// The most expired records an entry that carries writes deletes, besides
/// one for each operation: what it creates, a later one can delete, so
/// expiry keeps up with any rate of writes (R-LAT-3).
const EXPIRE_PER_ENTRY: usize = 64;

/// The most an entry with nothing else to do deletes: as many records as a
/// batch may write.
pub(super) const EXPIRE_WHEN_IDLE: usize = crate::limits::MAX_BATCH_OPS;

/// How many expired records an entry of `ops` deletes at most.
pub(super) fn budget(ops: &[BatchOp]) -> usize {
    let carried: usize = ops
        .iter()
        .map(|op| match op {
            BatchOp::Write(_) => 1,
            BatchOp::Txn(t) => t.ops.len(),
            BatchOp::Cross(crate::types::CrossOp::Prepare { part, .. }) => part.ops.len(),
            BatchOp::Cross(_) => 0,
        })
        .sum();
    EXPIRE_PER_ENTRY + carried
}

/// Delete, at the start of a commit at `ts` and before it writes anything,
/// up to `budget` of range `sys`'s records that are due, the earliest
/// first, reading at most [`MAX_SCAN_BYTES`] of them, keys included. One
/// that a cross-range transaction holds locked is passed over, at no cost
/// to the others, until [`released`]; `locks` says whether there are any.
pub(super) fn expire(
    w: &mut WriteView,
    sys: u32,
    cat: &Catalog,
    ts: u64,
    budget: usize,
    locks: bool,
    n: &mut Counters,
) -> Result<()> {
    if !locks {
        n.expiry_passed_locked = false;
    }
    let now = hlc::millis(ts);
    if n.next_expiry_ms > now {
        return Ok(());
    }
    let bad =
        |what: &str, ks, pk: &[u8]| Error::Corruption(format!("expiry: {what} {ks}/{pk:02x?}"));
    let mut due = Vec::new();
    let mut read = 0;
    // The earliest record this commit has not looked at.
    let mut next = u64::MAX;
    let view = w.base();
    // From the bound, not from the index's start: that is where the
    // tombstones of all the records expired before are.
    scan_expiries(view, sys, n.next_expiry_ms, |t, ks, pk_enc| {
        // Neither limit counts the locked: replicas whose bounds differ
        // may differ in which of those they still come across.
        if t > now || due.len() == budget || read >= MAX_SCAN_BYTES {
            next = t;
            return Ok(false);
        }
        let rkey = layout::record_key(ks, pk_enc);
        let (len, at, current) = view
            .get_ts_with(&rkey, |b| {
                b.map(|(at, b)| (b.len(), at, StoredRecord::decode(b)))
            })?
            .ok_or_else(|| bad("an entry of no record", ks, pk_enc))?;
        let current = current?;
        if current.expires_at_ms != Some(t) {
            let what = "an entry of another time than its record's";
            return Err(bad(what, ks, pk_enc));
        }
        if locks && is_locked(view, sys, ks, &rkey, &current)? {
            n.expiry_passed_locked = true;
        } else {
            read += len;
            due.push((ks, pk_enc.to_vec(), at, current));
        }
        Ok(true)
    })?;
    n.next_expiry_ms = next;
    for (ks, pk_enc, at, current) in due {
        let def = cat
            .by_id(ks)
            .ok_or_else(|| bad("an entry of no keyspace", ks, &pk_enc))?;
        let feed = def.changes.then_some(ts);
        delete_record(w, def, &pk_enc, &current, Some(at), feed, n)?;
    }
    Ok(())
}

/// Whether a cross-range transaction holds the record, or a unique key it
/// has, locked (R-TXN-6).
fn is_locked(view: &ReadView, sys: u32, ks: u32, rkey: &[u8], r: &StoredRecord) -> Result<bool> {
    let held = |k: &[u8]| Ok(view.get(&layout::lock_key(sys, k))?.is_some());
    if held(rkey)? {
        return Ok(true);
    }
    for (index, key) in &r.keys {
        if held(&layout::unique_entry_key(ks, *index, key))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A cross-range transaction has let go of the storage keys `keys`: the
/// next commit looks again at the records among them, and those whose
/// unique keys are, that [`expire`] may have passed over.
pub(crate) fn released(w: &WriteView, keys: &[Vec<u8>], n: &mut Counters) -> Result<()> {
    if !n.expiry_passed_locked {
        return Ok(());
    }
    for k in keys {
        let owner;
        let rkey = if layout::parse_record_key(k).is_some() {
            k
        } else {
            // A unique index entry holds its record's key, a non-unique
            // one nothing.
            let Some(pk_enc) = w.get(k)?.filter(|pk| !pk.is_empty()) else {
                continue;
            };
            let ks = u32::from_be_bytes(k[..4].try_into().expect("a user's key has a keyspace"));
            owner = layout::record_key(ks, &pk_enc);
            &owner
        };
        let r = w
            .get_with(rkey, |b| b.map(StoredRecord::decode))?
            .transpose()?;
        if let Some(t) = r.and_then(|r| r.expires_at_ms) {
            n.next_expiry_ms = n.next_expiry_ms.min(t);
        }
    }
    Ok(())
}

/// Call `f` with each entry of range `sys`'s index of expiries from
/// `from_ms` on, the earliest first, until it returns false.
fn scan_expiries(
    view: &ReadView,
    sys: u32,
    from_ms: u64,
    mut f: impl FnMut(u64, u32, &[u8]) -> Result<bool>,
) -> Result<()> {
    let lo = layout::expiry_from(sys, from_ms);
    let (_, hi) = layout::prefix_range(&layout::prefix(sys, layout::EXPIRY_INDEX));
    let hi = hi.as_ref().map(Vec::as_slice);
    view.scan(Bound::Included(&lo), hi, false, |k, _| {
        let (t, ks, pk_enc) = layout::parse_expiry_key(sys, k)
            .ok_or_else(|| Error::Corruption("bad expiry entry".into()))?;
        f(t, ks, pk_enc)
    })
}

/// When the first of range `sys`'s records expires: `u64::MAX` if none
/// does.
pub(super) fn first_expiry(view: &ReadView, sys: u32) -> Result<u64> {
    let mut first = u64::MAX;
    scan_expiries(view, sys, 0, |t, _, _| {
        first = t;
        Ok(false)
    })?;
    Ok(first)
}

impl Db {
    /// No record of this range expires before this, in milliseconds since
    /// the Unix epoch (R-API-9), except ones that a cross-range transaction
    /// holds locked past their expiry; `u64::MAX` if none does. The first
    /// may expire later than it says, until a commit at that time has
    /// looked.
    pub fn next_expiry_ms(&self) -> u64 {
        self.lock_writer().next_expiry_ms
    }

    /// Check the index of expiries against the records, reading the whole
    /// range (for tests and the simulator): each record that expires has
    /// its one entry, there are no others, and those before
    /// [`Db::next_expiry_ms`] are locked (R-API-9).
    pub fn check_expiries(&self) -> Result<()> {
        let guard = self.lock_writer();
        let view = self.store.read();
        let mut records = std::collections::BTreeSet::new();
        self.scan_span(&view, None, |k, _, v| {
            if let Some((ks, pk_enc)) = layout::parse_record_key(k)
                && let Some(t) = StoredRecord::decode(v)?.expires_at_ms
            {
                records.insert((t, ks, pk_enc.to_vec()));
            }
            Ok(true)
        })?;
        let bad = |m: String| Error::Corruption(format!("expiry: {m}"));
        let mut entries = std::collections::BTreeSet::new();
        scan_expiries(&view, self.sys, 0, |t, ks, pk_enc| {
            entries.insert((t, ks, pk_enc.to_vec()));
            if t < guard.next_expiry_ms {
                let rkey = layout::record_key(ks, pk_enc);
                let r = view.get_with(&rkey, |b| b.map(StoredRecord::decode))?;
                let locked = match r.transpose()? {
                    Some(r) => is_locked(&view, self.sys, ks, &rkey, &r)?,
                    None => false,
                };
                if !(locked && guard.expiry_passed_locked) {
                    return Err(bad(format!(
                        "{ks}/{pk_enc:02x?} expires at {t}, before the bound {}",
                        guard.next_expiry_ms
                    )));
                }
            }
            Ok(true)
        })?;
        if let Some(e) = records.symmetric_difference(&entries).next() {
            return Err(bad(format!("{e:02x?} is in only one of records and index")));
        }
        Ok(())
    }
}
