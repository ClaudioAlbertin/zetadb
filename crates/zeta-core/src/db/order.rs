//! What an ordered group (`zeta_replica::order`, which a server uses only if
//! told to) needs of the engine: to run a transaction as of its place
//! in the order, whatever ran before it with a later place.
//!
//! Every change is written at a timestamp that all replicas agree on, however
//! they come to it: a transaction's at its place, which it also has as its
//! records' version, and the deletion of an expired record at the moment it
//! expired. The commit timestamp of the group is where nothing can change any
//! more. Whatever ran above it is stored and not yet to be read
//! ([`Db::at`]), except by a leader that knows better ([`Db::as_of`]).

use std::ops::Bound;

use crate::error::{Error, Result};
use crate::layout;
use crate::limits::MAX_SCAN_BYTES;
use crate::lsm::{ReadView, WriteView};
use crate::record::StoredRecord;
use crate::session::{self, Admission, Remembered};
use crate::tuple::Tuple;
use crate::types::{Origin, TxnOutcome};

use super::expiry::{EXPIRE_WHEN_IDLE, first_expiry, scan_expiries};
use super::ops::delete_record;
use super::{At, Db, ORDERED, SESSION_CLOCK, WriterState, record_applied};

/// An expired record that is still stored.
struct Due {
    ks: u32,
    pk_enc: Vec<u8>,
    /// The commit timestamp of its version.
    at: u64,
    /// How large it is as stored.
    len: usize,
    record: StoredRecord,
}

impl Due {
    /// Where its deletion goes.
    fn expiry(&self) -> u64 {
        crate::hlc::from_millis(self.record.expires_at_ms.unwrap_or(0))
    }
}

/// A caller's row of [`Db::order_rows`], and what it is now.
pub type OrderRow = (Vec<u8>, Option<Vec<u8>>);

impl Db {
    /// From here on the group's changes go through [`Db::run_batch`] and its
    /// commit timestamp through [`Db::settle`], as the command at log index
    /// `at`. Every place must be above the commit timestamp now. Not while a
    /// record is stored that expired before that, as it can no longer be
    /// deleted at the moment it expired, nor while a transaction holds locks:
    /// whether it was begun.
    pub fn begin_order(&self, at: Option<u64>) -> Result<bool> {
        let mut g = self.lock_writer();
        let ts = g.commit_ts;
        // Not `next_expiry_ms`, which replicas may differ in.
        let first = first_expiry(&self.store.read(), self.sys, 0)?;
        if first <= crate::hlc::millis(ts) || g.locks > 0 {
            drop(g);
            self.write_batch_at(&[], at)?;
            return Ok(false);
        }
        self.store.make_room()?;
        self.commit(ts, |w| {
            w.insert(&layout::meta_key(self.sys, ORDERED), &1u64.to_be_bytes())?;
            record_applied(self.sys, w, at, ts)
        })?;
        g.ordered = true;
        self.committed(&mut g, at, ts);
        Ok(true)
    }

    /// Whether [`Db::begin_order`] was applied.
    pub fn ordered(&self) -> bool {
        self.lock_writer().ordered
    }

    /// The rows that [`Db::keep_order`] left.
    pub fn order_rows(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let prefix = layout::order_key(self.sys, &[]);
        let (lo, hi) = layout::prefix_range(&prefix);
        let mut rows = Vec::new();
        self.store
            .read()
            .scan(super::as_ref(&lo), super::as_ref(&hi), false, |k, v| {
                rows.push((k[prefix.len()..].to_vec(), v.to_vec()));
                Ok(true)
            })?;
        Ok(rows)
    }

    /// Delete expired records, each at the moment it expired: nothing before
    /// that can still concern it.
    fn delete_due(&self, g: &mut WriterState, due: &[Due]) -> Result<()> {
        let Some(last) = due.iter().map(Due::expiry).max() else {
            return Ok(());
        };
        let cat = self.catalog();
        let mut n = g.counters();
        let settled = g.commit_ts;
        assert!(due.iter().all(|d| d.expiry() > settled), "expired unseen");
        self.commit(last, |w| {
            for d in due {
                let ks = cat
                    .by_id(d.ks)
                    .ok_or_else(|| Error::Corruption("expiry: no such keyspace".into()))?;
                w.write_ts(Some(d.expiry()));
                let feed = ks.changes.then_some(d.expiry());
                delete_record(w, ks, &d.pk_enc, &d.record, Some(d.at), feed, &mut n)?;
            }
            w.write_ts(Some(settled));
            crate::feed::note_markers(w, self.sys)
        })?;
        self.count_expired(due.len() as u64);
        Ok(())
    }

    /// Record the caller's rows that changed. They belong to the state as it is,
    /// so nothing may become durable or be sent elsewhere without them. It never
    /// waits for the disk.
    pub fn keep_order(&self, rows: &[OrderRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let g = self.lock_writer();
        assert!(g.ordered, "an ordered group");
        self.commit(g.commit_ts, |w| {
            for (k, v) in rows {
                let k = layout::order_key(self.sys, k);
                match v {
                    Some(v) => w.insert(&k, v)?,
                    None => w.remove(&k)?,
                }
            }
            Ok(())
        })
    }

    /// Record, if there is one, the log entry `at`, and move the commit timestamp up to `resolved`, at and below
    /// which nothing will run any more. It stops before the first record that
    /// has expired and is still stored: some are deleted now, the rest next
    /// time.
    pub fn settle(&self, resolved: u64, at: Option<u64>) -> Result<()> {
        let mut g = self.lock_writer();
        assert!(g.ordered, "an ordered group");
        self.store.make_room()?;
        let now = crate::hlc::millis(resolved);
        if g.next_expiry_ms <= now {
            let (mut found, mut next) = (Vec::new(), u64::MAX);
            let view = self.store.read();
            scan_expiries(&view, self.sys, g.next_expiry_ms, |t, ks, pk_enc| {
                if t > now || found.len() == EXPIRE_WHEN_IDLE {
                    next = t;
                    return Ok(false);
                }
                found.push((t, ks, pk_enc.to_vec()));
                Ok(true)
            })?;
            let mut due = Vec::with_capacity(found.len());
            let mut read = 0;
            for (t, ks, pk_enc) in found {
                if read >= MAX_SCAN_BYTES {
                    next = t;
                    break;
                }
                let d = stored(&view, ks, pk_enc)?;
                let d = d.ok_or_else(|| Error::Corruption("expiry: no such record".into()))?;
                read += d.pk_enc.len() + d.len;
                due.push(d);
            }
            self.delete_due(&mut g, &due)?;
            g.next_expiry_ms = next;
        }
        let prev = g.commit_ts;
        let unseen = crate::hlc::from_millis(g.next_expiry_ms).saturating_sub(1);
        let ts = resolved.min(unseen).max(prev);
        if at.is_none() && ts == prev {
            return Ok(());
        }
        let cat = self.catalog();
        let mut left = g.purge_behind;
        self.commit(ts, |w| {
            if ts > prev {
                let least = 2 * EXPIRE_WHEN_IDLE;
                left = self.tend_markers(w, &cat, (prev, ts), least, left)?;
            }
            record_applied(self.sys, w, at, ts)
        })?;
        g.purge_behind = left;
        self.committed(&mut g, at, ts);
        Ok(())
    }

    /// The record that has key `key` of a unique index as of `ts`, expired or
    /// not.
    pub fn holder_at(
        &self,
        ts: u64,
        keyspace: &str,
        index: &str,
        key: &Tuple,
    ) -> Result<Option<Tuple>> {
        let cat = self.catalog();
        // What does not exist nobody holds.
        let Ok(ks) = cat.get(keyspace) else {
            return Ok(None);
        };
        let Ok(idx) = ks.index(index) else {
            return Ok(None);
        };
        let entry = layout::unique_entry_key(ks.id, idx.id, &key.encode());
        let pk = self.store.read().at(ts).get(&entry)?;
        pk.map(|pk| Tuple::decode(&pk)).transpose()
    }

    /// The state at `ts`, which may be above the commit timestamp. The caller
    /// knows that all the transactions on what it reads have run up to there.
    pub fn as_of(&self, ts: u64) -> Result<At<'_>> {
        let view = self.store.read();
        if self.holds_nothing(&view)? {
            return Err(Error::NotLeader { leader: None });
        }
        if ts < self.floor_in(&view)? {
            return Err(Error::SnapshotExpired);
        }
        Ok(self.at_view(view.at(ts), ts))
    }

    pub fn knows_session(&self, id: u128) -> bool {
        self.lock_writer().sessions.contains(id)
    }

    /// The highest number of a session's requests that has a reply.
    pub fn newest_reply(&self, session: u128) -> Result<Option<u64>> {
        let mut newest = None;
        let ends = [0, u16::MAX].map(|slot| layout::reply_key(self.sys, session, slot));
        let [lo, hi] = [&ends[0][..], &ends[1][..]].map(Bound::Included);
        self.store.read().scan(lo, hi, false, |_, v| {
            let seq = Tuple::first_u64(v).ok_or_else(|| Error::Corruption("a reply".into()))?;
            newest = newest.max(Some(seq));
            Ok(true)
        })?;
        Ok(newest)
    }

    /// What a request sent in a session gets instead of being run (R-API-6),
    /// if it is not to be run.
    pub fn replied(&self, o: Origin) -> Result<Option<Result<TxnOutcome>>> {
        let known = self.lock_writer().sessions.contains(o.session);
        let key = layout::reply_key(self.sys, o.session, session::slot(o.seq));
        let view = self.store.read();
        Ok(
            match view.get_with(&key, |slot| session::admit(known, o, slot))?? {
                Admission::Execute => None,
                Admission::Answer(Remembered::Txn(r)) => Some(r),
                Admission::Answer(_) => Some(Err(super::write::reused())),
                Admission::Refuse(e) => Some(Err(e)),
            },
        )
    }

    /// Requests of these sessions are in the log now, in this order.
    pub fn touch_sessions(&self, ids: &[u128]) -> Result<()> {
        let mut g = self.lock_writer();
        let known = ids.iter().filter(|id| g.sessions.contains(**id));
        let first = g.sessions.clock + 1;
        let known: Vec<(u64, u128)> = (first..).zip(known.copied()).collect();
        let Some((last, _)) = known.last().copied() else {
            return Ok(());
        };
        self.commit(g.commit_ts, |w| {
            for (clock, id) in &known {
                let header = session::encode_header(*clock);
                w.insert(&layout::session_key(self.sys, *id), &header)?;
            }
            let key = layout::meta_key(self.sys, SESSION_CLOCK);
            w.insert(&key, &last.to_be_bytes())
        })?;
        g.sessions.clock = last;
        for (clock, id) in known {
            g.sessions.touch(id, clock);
        }
        Ok(())
    }

    /// Keep the reply to a request for its retries, unless the slot has that
    /// of a later one: requests of a session may finish in any order.
    pub fn remember(&self, o: Origin, outcome: &TxnOutcome) -> Result<()> {
        let g = self.lock_writer();
        if !g.sessions.contains(o.session) {
            return Ok(());
        }
        self.commit(g.commit_ts, |w| remember_in(w, self.sys, o, outcome))
    }
}

pub(super) fn remember_in(
    w: &mut WriteView,
    sys: u32,
    o: Origin,
    outcome: &TxnOutcome,
) -> Result<()> {
    let key = layout::reply_key(sys, o.session, session::slot(o.seq));
    let has = w.get_with(&key, |slot| slot.and_then(Tuple::first_u64))?;
    if has.is_some_and(|seq| seq > o.seq) {
        return Ok(());
    }
    let reply = Remembered::Txn(Ok(outcome.clone()));
    w.insert(&key, &session::encode_reply(o.seq, &reply))
}

fn stored(view: &ReadView, ks: u32, pk_enc: Vec<u8>) -> Result<Option<Due>> {
    let found = view.get_ts_with(&layout::record_key(ks, &pk_enc), |b| {
        b.map(|(at, b)| StoredRecord::decode(b).map(|record| (at, b.len(), record)))
    })?;
    Ok(found.transpose()?.map(|(at, len, record)| Due {
        ks,
        pk_enc,
        at,
        len,
        record,
    }))
}
