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

/// Delete, at the start of a commit at `ts`, up to `budget` of range
/// `sys`'s records that are due, the earliest first, reading at most
/// [`MAX_SCAN_BYTES`] of them. One that a cross-range transaction holds
/// locked stays for a later commit; `locks` says whether there are any.
pub(super) fn expire(
    w: &mut WriteView,
    sys: u32,
    cat: &Catalog,
    ts: u64,
    budget: usize,
    locks: bool,
    n: &mut Counters,
) -> Result<()> {
    let now = hlc::millis(ts);
    if n.next_expiry_ms > now {
        return Ok(());
    }
    let mut due = Vec::new();
    // The earliest record this commit leaves in the index.
    let mut next = u64::MAX;
    // From the bound, not from the index's start: that is where the
    // tombstones of all the records expired before are.
    scan_expiries(w.base(), sys, n.next_expiry_ms, |t, ks, pk_enc| {
        if t > now || due.len() == budget {
            next = t;
            return false;
        }
        due.push((t, ks, pk_enc.to_vec()));
        true
    })?;
    let mut read = 0;
    for (t, ks, pk_enc) in due {
        if read >= MAX_SCAN_BYTES {
            next = next.min(t);
            break;
        }
        let bad = |what: &str| Error::Corruption(format!("expiry: {what} {ks}/{pk_enc:02x?}"));
        let def = cat
            .by_id(ks)
            .ok_or_else(|| bad("an entry of no keyspace"))?;
        let rkey = layout::record_key(ks, &pk_enc);
        let (current, current_ts) = w
            .get_ts_with(&rkey, |b| b.map(|(ts, b)| (StoredRecord::decode(b), ts)))?
            .ok_or_else(|| bad("an entry of no record"))?;
        let current = current?;
        if current.expires_at_ms != Some(t) {
            return Err(bad("an entry of another time than its record's"));
        }
        read += current.value.len();
        if locks && is_locked(w, sys, ks, &rkey, &current)? {
            next = next.min(t);
            continue;
        }
        let feed = def.changes.then_some(ts);
        delete_record(w, def, &pk_enc, &current, current_ts, feed, n)?;
    }
    n.next_expiry_ms = next;
    Ok(())
}

/// Whether a cross-range transaction holds the record, or a unique key it
/// has, locked (R-TXN-6).
fn is_locked(w: &WriteView, sys: u32, ks: u32, rkey: &[u8], r: &StoredRecord) -> Result<bool> {
    let entries: Vec<_> = r
        .keys
        .iter()
        .map(|(index, key)| layout::unique_entry_key(ks, *index, key))
        .collect();
    let keys = std::iter::once(rkey).chain(entries.iter().map(Vec::as_slice));
    Ok(crate::cross::first_lock(w, sys, keys, None)?.is_some())
}

/// Call `f` with each entry of range `sys`'s index of expiries from
/// `from_ms` on, the earliest first, until it returns false.
fn scan_expiries(
    view: &ReadView,
    sys: u32,
    from_ms: u64,
    mut f: impl FnMut(u64, u32, &[u8]) -> bool,
) -> Result<()> {
    let lo = layout::expiry_from(sys, from_ms);
    let (_, hi) = layout::prefix_range(&layout::prefix(sys, layout::EXPIRY_INDEX));
    let hi = hi.as_ref().map(Vec::as_slice);
    view.scan(Bound::Included(&lo), hi, false, |k, _| {
        let (t, ks, pk_enc) = layout::parse_expiry_key(sys, k)
            .ok_or_else(|| Error::Corruption("bad expiry entry".into()))?;
        Ok(f(t, ks, pk_enc))
    })
}

/// When the first of range `sys`'s records expires: `u64::MAX` if none
/// does.
pub(super) fn first_expiry(view: &ReadView, sys: u32) -> Result<u64> {
    let mut first = u64::MAX;
    scan_expiries(view, sys, 0, |t, _, _| {
        first = t;
        false
    })?;
    Ok(first)
}

impl Db {
    /// No record of this range expires before this, in milliseconds since
    /// the Unix epoch (R-API-9); `u64::MAX` if none does. The first may
    /// expire later than it says, until a commit at that time has looked.
    pub fn next_expiry_ms(&self) -> u64 {
        self.lock_writer().next_expiry_ms
    }

    /// Check the index of expiries against the records, reading the whole
    /// range (for tests and the simulator): each record that expires has
    /// its one entry, there are no others, and none is due before
    /// [`Db::next_expiry_ms`] (R-API-9).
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
        let mut entries = std::collections::BTreeSet::new();
        scan_expiries(&view, self.sys, 0, |t, ks, pk_enc| {
            entries.insert((t, ks, pk_enc.to_vec()));
            true
        })?;
        let bad = |m: String| Err(Error::Corruption(format!("expiry: {m}")));
        if let Some(e) = records.symmetric_difference(&entries).next() {
            return bad(format!("{e:02x?} is in only one of records and index"));
        }
        match entries.first() {
            Some((t, ..)) if *t < guard.next_expiry_ms => bad(format!(
                "a record expires at {t}, before the bound {}",
                guard.next_expiry_ms
            )),
            _ => Ok(()),
        }
    }
}
