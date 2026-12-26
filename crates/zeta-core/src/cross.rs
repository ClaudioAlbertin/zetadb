//! A range's side of cross-range transactions (R-TXN-6): prepare, resolve
//! and recover, applied through the range's log, so every replica reaches
//! the same state.
//!
//! Prepare runs the range's part of the transaction on a savepoint to see
//! what it reads and writes, then rolls it back and locks every one of
//! those keys: an entry in the lock index, keyed by the locked storage key.
//! The intent keeps the writes themselves, as storage keys and values
//! (those of the index of expiries included, R-API-9), so
//! a commit applies exactly what the prepare saw: nothing can change the
//! locked keys in between. A marker remembers each decided transaction, so
//! that a prepare arriving late cannot lock anything again.

use std::collections::BTreeSet;

use crate::catalog::Catalog;
use crate::db::Counters;
use crate::error::{Error, Result};
use crate::layout::{self, DONE_INDEX, INTENT_INDEX};
use crate::limits::MAX_PART_BYTES;
use crate::lsm::WriteView;
use crate::record::StoredRecord;
use crate::session::{self, Remembered};
use crate::types::{
    CrossOp, CrossOutcome, HeldLock, Holder, Txn, TxnOutcome, TxnPart, WriteOutcome,
};

/// Apply one step of a cross-range transaction, in a log entry committed
/// at `ts`. `n` counts on from the range's last assigned version; a prepare
/// reserves the versions of its part. `locks` counts the locks the range
/// holds.
pub(crate) fn apply(
    w: &mut WriteView,
    sys: u32,
    cat: &Catalog,
    op: &CrossOp,
    ts: u64,
    n: &mut Counters,
    locks: &mut u64,
) -> Result<CrossOutcome> {
    match op {
        CrossOp::Prepare {
            id,
            anchor,
            age,
            part,
            participants,
        } => {
            let p = Prepare {
                id: *id,
                anchor: *anchor,
                age: *age,
                part,
                participants,
            };
            prepare(w, sys, cat, &p, ts, n, locks)
        }
        CrossOp::Resolve {
            id,
            commit,
            at,
            ts: commit_ts,
        } => resolve(
            w,
            sys,
            cat,
            ts,
            *id,
            (*commit).then_some(*commit_ts),
            *at,
            n,
            locks,
        ),
        CrossOp::Recover { id, at } => recover(w, sys, *id, *at),
        CrossOp::Forget { ids } => {
            for id in ids {
                w.remove(&layout::xtxn_key(sys, DONE_INDEX, *id))?;
            }
            Ok(CrossOutcome::Done)
        }
    }
}

struct Prepare<'a> {
    id: u128,
    anchor: u32,
    age: u64,
    part: &'a Txn,
    participants: &'a [u32],
}

fn prepare(
    w: &mut WriteView,
    sys: u32,
    cat: &Catalog,
    p: &Prepare,
    ts: u64,
    n: &mut Counters,
    locks: &mut u64,
) -> Result<CrossOutcome> {
    if let Some(m) = w.get_untracked(&layout::xtxn_key(sys, DONE_INDEX, p.id))? {
        return decided(&m);
    }
    if let Some(i) = w.get_untracked(&layout::xtxn_key(sys, INTENT_INDEX, p.id))? {
        let i = Intent::decode(&i)?;
        return Ok(CrossOutcome::Prepared {
            outcomes: i.outcomes,
            participants: i.participants,
            ts: i.ts,
            until_ms: i.until_ms,
        });
    }
    crate::model::check_txn(p.part)?;
    let before = n.version;
    w.track_reads();
    let sp = w.savepoint();
    // The part's writes reach the change feed at its resolve.
    let mut r = crate::db::txn_in(w, cat, p.part, n, ts, false);
    if matches!(r, Ok(TxnOutcome::Committed(_))) && w.work().written > MAX_PART_BYTES {
        let last = match p.part.ops.len().checked_sub(1) {
            Some(i) => TxnPart::Op(i),
            None => TxnPart::Condition(0),
        };
        let e = Error::LimitExceeded("transaction size");
        r = Ok(TxnOutcome::Aborted(vec![(last, e)]));
    }
    let reads = w.take_reads();
    let outcomes = match r {
        Ok(TxnOutcome::Committed(o)) => o,
        Ok(TxnOutcome::Aborted(f)) => {
            w.rollback(sp);
            n.version = before;
            // A failure read from a key another transaction holds may
            // change once that one resolves: give way to it, as single-range
            // writes do, rather than refuse for good on a stale read.
            let read = reads.iter().filter(|k| is_user(sys, k));
            if let Some(l) = first_lock(w, sys, read.map(Vec::as_slice), Some(p.id))? {
                return Ok(l.holder.into());
            }
            // Refused for good: a late copy of this prepare must not lock
            // anything, or a recovery could find every part prepared after
            // the coordinator aborted. The transaction's age stands in for
            // the clock, for forgetting the marker.
            w.insert(
                &layout::xtxn_key(sys, DONE_INDEX, p.id),
                &encode_marker(None, p.age, Vec::new()),
            )?;
            return Ok(CrossOutcome::Aborted(f));
        }
        Err(e) => {
            w.rollback(sp);
            n.version = before;
            return Err(e);
        }
    };
    let writes = w.written();
    w.rollback(sp);
    let keys: BTreeSet<Vec<u8>> = reads
        .into_iter()
        .chain(writes.iter().map(|(k, _)| k.to_vec()))
        .filter(|k| is_user(sys, k))
        .collect();
    if let Some(l) = first_lock(w, sys, keys.iter().map(Vec::as_slice), Some(p.id))? {
        n.version = before;
        return Ok(l.holder.into());
    }
    // What the part found must still be there when the transaction commits
    // (R-API-9): the first expiry among the records it read. The state is
    // the one before the part's own writes again.
    let mut until_ms = u64::MAX;
    for k in keys
        .iter()
        .filter(|k| layout::parse_record_key(k).is_some())
    {
        let t = w.get_with(k, |b| b.map(StoredRecord::decode_expiry))?;
        if let Some(t) = t.transpose()?.flatten()
            && !crate::db::expired(Some(t), ts)
        {
            until_ms = until_ms.min(t);
        }
    }
    let lock = encode_lock(p.anchor, p.id, p.age);
    for k in &keys {
        w.insert(&layout::lock_key(sys, k), &lock)?;
    }
    *locks += keys.len() as u64;
    let intent = Intent {
        ts,
        until_ms,
        participants: p.participants.to_vec(),
        locks: keys.into_iter().collect(),
        writes: writes
            .into_iter()
            .filter(|(k, _)| is_user(sys, k) || layout::parse_expiry_key(sys, k).is_some())
            .map(|(k, v)| (k.to_vec(), v.map(|v| v.to_vec())))
            .collect(),
        outcomes: outcomes.clone(),
    };
    w.insert(&layout::xtxn_key(sys, INTENT_INDEX, p.id), &intent.encode())?;
    Ok(CrossOutcome::Prepared {
        outcomes,
        participants: p.participants.to_vec(),
        ts,
        until_ms,
    })
}

/// Commit the part at timestamp `commit` (`Some`), or drop it.
/// `batch_ts` is the commit's own timestamp.
#[allow(clippy::too_many_arguments)]
fn resolve(
    w: &mut WriteView,
    sys: u32,
    cat: &Catalog,
    batch_ts: u64,
    id: u128,
    commit: Option<u64>,
    at: u64,
    n: &mut Counters,
    locks: &mut u64,
) -> Result<CrossOutcome> {
    let done = layout::xtxn_key(sys, DONE_INDEX, id);
    if let Some(m) = w.get_untracked(&done)? {
        let CrossOutcome::Decided { committed, ts, .. } = decided(&m)? else {
            unreachable!("a marker decodes as decided");
        };
        // Invariant: a transaction has one outcome, at one timestamp. A
        // recovery never decides against what a participant resolved.
        assert_eq!(
            committed.then_some(ts),
            commit,
            "transaction {id:032x} decided twice"
        );
        return Ok(CrossOutcome::Done);
    }
    let ik = layout::xtxn_key(sys, INTENT_INDEX, id);
    let mut outcomes = Vec::new();
    if let Some(i) = w.get_untracked(&ik)? {
        let i = Intent::decode(&i)?;
        if let Some(ts) = commit {
            // The highest prepare timestamp is at least this one's: a
            // lower one would put the part below versions it replaced.
            if ts < i.ts {
                return Err(Error::InvalidArgument(format!(
                    "commit timestamp {ts} below the prepare's {}",
                    i.ts
                )));
            }
            if crate::db::expired(Some(i.until_ms), ts) {
                return Err(Error::InvalidArgument(format!(
                    "a record the part found expires by commit timestamp {ts}"
                )));
            }
            // Every part at the one timestamp (R-TXN-10). The entry
            // commits at or above it, so later writes are above it too.
            w.write_ts(Some(ts));
            for (k, v) in &i.writes {
                // Each record the part changes moves in its keyspace's
                // change feed, at the one timestamp (R-CDC-1).
                if let Some((ks, pk_enc)) = layout::parse_record_key(k)
                    && cat.by_id(ks).is_some_and(|d| d.changes)
                {
                    // A key this commit wrote is at the commit's timestamp.
                    let prev = w.get_ts_with(k, |b| b.map(|(t, _)| t.unwrap_or(batch_ts)))?;
                    // Removing a record that is not there changes nothing.
                    if v.is_some() || prev.is_some() {
                        let c = crate::db::ChangeAt { ts, prev };
                        crate::db::note_change(w, ks, pk_enc, &c, v.is_some())?;
                    }
                }
                match v {
                    Some(v) => {
                        // The record is in the index of expiries from here
                        // on (R-API-9).
                        if let Some((t, ..)) = layout::parse_expiry_key(sys, k) {
                            n.next_expiry_ms = n.next_expiry_ms.min(t);
                        }
                        w.insert(k, v)?
                    }
                    None => w.remove(k)?,
                }
            }
            w.write_ts(None);
            outcomes = i.outcomes;
        }
        for k in &i.locks {
            w.remove(&layout::lock_key(sys, k))?;
        }
        crate::db::released(w, &i.locks, n)?;
        // Invariant: the count covers every lock laid.
        *locks = locks
            .checked_sub(i.locks.len() as u64)
            .expect("lock count covers the intent's locks");
        w.remove(&ik)?;
    }
    w.insert(&done, &encode_marker(commit, at, outcomes))?;
    Ok(CrossOutcome::Done)
}

fn recover(w: &mut WriteView, sys: u32, id: u128, at: u64) -> Result<CrossOutcome> {
    let done = layout::xtxn_key(sys, DONE_INDEX, id);
    if let Some(m) = w.get_untracked(&done)? {
        return decided(&m);
    }
    if let Some(i) = w.get_untracked(&layout::xtxn_key(sys, INTENT_INDEX, id))? {
        let i = Intent::decode(&i)?;
        return Ok(CrossOutcome::Prepared {
            outcomes: i.outcomes,
            participants: i.participants,
            ts: i.ts,
            until_ms: i.until_ms,
        });
    }
    w.insert(&done, &encode_marker(None, at, Vec::new()))?;
    Ok(CrossOutcome::Decided {
        committed: false,
        outcomes: Vec::new(),
        ts: 0,
    })
}

/// The first of `keys` locked by a transaction other than `own`.
pub(crate) fn first_lock<'k>(
    w: &WriteView,
    sys: u32,
    keys: impl IntoIterator<Item = &'k [u8]>,
    own: Option<u128>,
) -> Result<Option<HeldLock>> {
    for k in keys {
        if let Some(l) = w.get_untracked(&layout::lock_key(sys, k))? {
            let holder = decode_lock(&l)?;
            if Some(holder.id) != own {
                let key = k.to_vec();
                return Ok(Some(HeldLock { key, holder }));
            }
        }
    }
    Ok(None)
}

/// Whether storage key `k` is a user's, not the range's system keyspace.
pub(crate) fn is_user(sys: u32, k: &[u8]) -> bool {
    k.len() >= 4 && k[..4] != sys.to_be_bytes()
}

pub(crate) fn encode_lock(anchor: u32, id: u128, age: u64) -> [u8; 28] {
    let mut b = [0; 28];
    b[..4].copy_from_slice(&anchor.to_be_bytes());
    b[4..20].copy_from_slice(&id.to_be_bytes());
    b[20..].copy_from_slice(&age.to_be_bytes());
    b
}

pub(crate) fn decode_lock(b: &[u8]) -> Result<Holder> {
    let b: &[u8; 28] = b.try_into().map_err(|_| bad("lock"))?;
    Ok(Holder {
        anchor: u32::from_be_bytes(b[..4].try_into().expect("4 bytes")),
        id: u128::from_be_bytes(b[4..20].try_into().expect("16 bytes")),
        age: u64::from_be_bytes(b[20..].try_into().expect("8 bytes")),
    })
}

fn bad(what: &str) -> Error {
    Error::Corruption(format!("bad cross-range transaction {what}"))
}

fn encode_outcomes(out: &mut Vec<u8>, outcomes: Vec<WriteOutcome>) {
    let r = session::encode_reply(0, &Remembered::Txn(Ok(TxnOutcome::Committed(outcomes))));
    put_bytes(out, &r);
}

fn decode_outcomes(r: &mut Reader) -> Result<Vec<WriteOutcome>> {
    match session::decode_reply(r.bytes()?)? {
        (_, Remembered::Txn(Ok(TxnOutcome::Committed(o)))) => Ok(o),
        _ => Err(bad("outcomes")),
    }
}

/// A decided transaction's marker: committed at a timestamp (`Some`) or
/// aborted, `at` for forgetting it, and the part's outcomes.
fn encode_marker(commit: Option<u64>, at: u64, outcomes: Vec<WriteOutcome>) -> Vec<u8> {
    let mut b = vec![commit.is_some() as u8];
    b.extend_from_slice(&at.to_be_bytes());
    b.extend_from_slice(&commit.unwrap_or(0).to_be_bytes());
    encode_outcomes(&mut b, outcomes);
    b
}

fn decided(m: &[u8]) -> Result<CrossOutcome> {
    let mut r = Reader(m);
    let committed = r.u8()? == 1;
    r.u64()?;
    let ts = r.u64()?;
    Ok(CrossOutcome::Decided {
        committed,
        outcomes: decode_outcomes(&mut r)?,
        ts,
    })
}

/// What became of a transaction that had prepared in this range.
pub(crate) enum Fate {
    /// It still holds its locks.
    Open,
    /// At this timestamp.
    Committed(u64),
    Aborted,
    /// It ended, too long ago to tell how.
    Forgotten,
}

/// What became of transaction `id`, which had prepared, by `view`.
pub(crate) fn outcome(view: &crate::lsm::ReadView, sys: u32, id: u128) -> Result<Fate> {
    if let Some(m) = view.get(&layout::xtxn_key(sys, DONE_INDEX, id))? {
        return Ok(match decided(&m)? {
            CrossOutcome::Decided {
                committed: true,
                ts,
                ..
            } => Fate::Committed(ts),
            _ => Fate::Aborted,
        });
    }
    let open = view.get_with(&layout::xtxn_key(sys, INTENT_INDEX, id), |i| i.is_some())?;
    Ok(if open { Fate::Open } else { Fate::Forgotten })
}

/// The prepare's commit timestamp in a stored intent.
pub(crate) fn intent_ts(b: &[u8]) -> Result<u64> {
    Reader(b).u64()
}

/// The first lock that a stored intent holds in `view`, if any.
pub(crate) fn intent_lock(
    view: &crate::lsm::ReadView,
    sys: u32,
    intent: &[u8],
) -> Result<Option<HeldLock>> {
    let i = Intent::decode(intent)?;
    let Some(key) = i.locks.into_iter().next() else {
        return Ok(None);
    };
    let lock = view.get(&layout::lock_key(sys, &key))?;
    let holder = lock.map(|l| decode_lock(&l)).transpose()?;
    Ok(holder.map(|holder| HeldLock { key, holder }))
}

/// A prepared part, as stored until it is resolved: `ts` is the prepare's
/// commit timestamp, and `until_ms` the first expiry among the records the
/// part found (R-API-9), `u64::MAX` if none expires.
struct Intent {
    ts: u64,
    until_ms: u64,
    participants: Vec<u32>,
    locks: Vec<Vec<u8>>,
    writes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    outcomes: Vec<WriteOutcome>,
}

impl Intent {
    fn encode(self) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&self.ts.to_be_bytes());
        b.extend_from_slice(&self.until_ms.to_be_bytes());
        b.extend_from_slice(&(self.participants.len() as u32).to_be_bytes());
        for p in &self.participants {
            b.extend_from_slice(&p.to_be_bytes());
        }
        b.extend_from_slice(&(self.locks.len() as u32).to_be_bytes());
        for k in &self.locks {
            put_bytes(&mut b, k);
        }
        b.extend_from_slice(&(self.writes.len() as u32).to_be_bytes());
        for (k, v) in &self.writes {
            put_bytes(&mut b, k);
            match v {
                Some(v) => {
                    b.push(1);
                    put_bytes(&mut b, v);
                }
                None => b.push(0),
            }
        }
        encode_outcomes(&mut b, self.outcomes);
        b
    }

    fn decode(b: &[u8]) -> Result<Intent> {
        let mut r = Reader(b);
        let ts = r.u64()?;
        let until_ms = r.u64()?;
        let n = r.u32()?;
        let participants = (0..n).map(|_| r.u32()).collect::<Result<_>>()?;
        let n = r.u32()?;
        let locks = (0..n)
            .map(|_| r.bytes().map(<[u8]>::to_vec))
            .collect::<Result<_>>()?;
        let n = r.u32()?;
        let mut writes = Vec::new();
        for _ in 0..n {
            let k = r.bytes()?.to_vec();
            let v = match r.u8()? {
                0 => None,
                _ => Some(r.bytes()?.to_vec()),
            };
            writes.push((k, v));
        }
        let outcomes = decode_outcomes(&mut r)?;
        Ok(Intent {
            ts,
            until_ms,
            participants,
            locks,
            writes,
            outcomes,
        })
    }
}

fn put_bytes(b: &mut Vec<u8>, v: &[u8]) {
    b.extend_from_slice(&(v.len() as u32).to_be_bytes());
    b.extend_from_slice(v);
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (h, t) = self.0.split_at_checked(n).ok_or_else(|| bad("encoding"))?;
        self.0 = t;
        Ok(h)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().expect("4 bytes"),
        ))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().expect("8 bytes"),
        ))
    }
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.u32()? as usize;
        self.take(n)
    }
}
