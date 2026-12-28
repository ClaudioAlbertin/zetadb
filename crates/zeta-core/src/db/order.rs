//! What an ordered group (`zeta_replica::order`, which every group but the
//! meta group is) needs of the engine: to run a transaction as of its place
//! in the order, whatever ran before it with a later place.
//!
//! Every change is written at a timestamp that all replicas agree on, however
//! they come to it: a transaction's at its place, which it also has as its
//! records' version, and the deletion of an expired record at the moment it
//! expired. The commit timestamp of the group is where nothing can change any
//! more. Whatever ran above it is stored and not yet to be read
//! ([`Db::at`]), except by a leader that knows better ([`Db::as_of`]).

use std::ops::Bound;
use std::sync::Arc;

use crate::catalog::{Catalog, KeyspaceDef};
use crate::error::{Error, Result};
use crate::layout;
use crate::limits::MAX_SCAN_BYTES;
use crate::lsm::{ReadView, WriteView};
use crate::record::StoredRecord;
use crate::session::{self, Admission, Remembered};
use crate::tuple::Tuple;
use crate::types::{Origin, Target, Txn, TxnOutcome};

use super::batch::Keep;
use super::expiry::{EXPIRE_WHEN_IDLE, first_expiry, visit_due};
use super::ops::delete_record;
use super::{At, Db, ORDERED, WriterState, record_applied};

/// An expired record that is still stored.
pub(super) struct Due {
    ks: Arc<KeyspaceDef>,
    pk_enc: Vec<u8>,
    /// The commit timestamp of its version.
    at: u64,
    /// How large it is as stored.
    pub len: usize,
    pub record: StoredRecord,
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
    /// deleted at the moment it expired: whether it was begun.
    pub fn begin_order(&self, at: Option<u64>) -> Result<bool> {
        let mut g = self.lock_writer();
        let ts = g.commit_ts;
        // Not `next_expiry_ms`, which replicas may differ in.
        let first = first_expiry(&self.store.read(), &self.catalog())?;
        if first <= crate::hlc::millis(ts) {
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
    pub(super) fn delete_due(&self, g: &mut WriterState, due: &[Due]) -> Result<()> {
        let Some(last) = due.iter().map(Due::expiry).max() else {
            return Ok(());
        };
        let mut n = g.counters();
        let settled = g.commit_ts;
        self.commit(last.max(settled), |w| {
            for d in due {
                w.write_ts(Some(d.expiry()));
                let feed = d.ks.changes.then_some(d.expiry());
                delete_record(w, &d.ks, &d.pk_enc, &d.record, Some(d.at), feed, &mut n)?;
            }
            w.write_ts(Some(settled));
            crate::feed::note_markers(w)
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
            let view = self.store.read();
            let (mut due, mut read) = (Vec::new(), 0);
            let next = visit_due(
                &view,
                &self.catalog(),
                g.next_expiry_ms,
                now,
                |_, ks, pk_enc| {
                    if due.len() == EXPIRE_WHEN_IDLE || read >= MAX_SCAN_BYTES {
                        return Ok(false);
                    }
                    let d = stored(&view, ks, pk_enc)?;
                    let d = d.ok_or_else(|| Error::Corruption("expiry: no such record".into()))?;
                    read += d.pk_enc.len() + d.len;
                    due.push(d);
                    Ok(true)
                },
            )?;
            let settled = g.commit_ts;
            assert!(due.iter().all(|d| d.expiry() > settled), "expired unseen");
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
        holder(
            &self.catalog(),
            &self.store.read().at(ts),
            keyspace,
            index,
            key,
        )
    }

    /// The same for all unique keys that `txn` names, each with its keyspace.
    pub fn holders_at<'t>(&self, ts: u64, txn: &'t Txn) -> Result<Vec<(&'t str, Tuple)>> {
        let (cat, view) = (self.catalog(), self.store.read().at(ts));
        let mut found = Vec::new();
        let mut find = |keyspace: &'t str, index: &str, key: &Tuple| {
            let pk = holder(&cat, &view, keyspace, index, key)?;
            found.extend(pk.map(|pk| (keyspace, pk)));
            Ok::<_, Error>(())
        };
        for c in &txn.conditions {
            if let Target::Unique { index, key } = &c.target {
                find(&c.keyspace, index, key)?;
            }
        }
        for op in &txn.ops {
            for k in op.index_keys() {
                find(op.keyspace(), &k.index, &k.key)?;
            }
        }
        Ok(found)
    }

    /// The state at `ts`, which may be above the commit timestamp. The caller
    /// knows that all the transactions on what it reads have run up to there.
    pub fn as_of(&self, ts: u64) -> Result<At<'_>> {
        let (cat, view) = self.state();
        if self.holds_nothing(&view)? {
            return Err(Error::NotLeader { leader: None });
        }
        if ts < self.floor_in(&view)? {
            return Err(Error::SnapshotExpired);
        }
        Ok(self.at_view(cat, view.at(ts), ts))
    }

    /// Whether the session that `o` was sent in is known.
    pub fn knows_session(&self, o: Origin) -> bool {
        self.lock_writer().knows(&o)
    }

    /// The highest number that has a reply of the requests of a session of a
    /// shard.
    pub fn newest_reply(&self, shard: u32, session: u128) -> Result<Option<u64>> {
        let mut newest = None;
        let ends = [0, u16::MAX].map(|slot| layout::reply_key(shard, session, slot));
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
        let known = self.lock_writer().knows(&o);
        let key = layout::reply_key(o.shard, o.session, session::slot(o.seq));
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

    /// These requests of sessions are in the log now, in this order.
    pub fn touch_sessions(&self, sent: &[Origin]) -> Result<()> {
        let mut g = self.lock_writer();
        let mut known = Vec::with_capacity(sent.len());
        for o in sent {
            let sessions = g.sessions.get_mut(&o.shard);
            if let Some(s) = sessions.filter(|s| s.contains(o.session)) {
                known.push((o.shard, o.session, std::cmp::Reverse(s.tick())));
            }
        }
        if known.is_empty() {
            return Ok(());
        }
        // Only the last of each session counts.
        known.sort_unstable();
        known.dedup_by_key(|(shard, session, _)| (*shard, *session));
        for (shard, session, clock) in &known {
            if let Some(s) = g.sessions.get_mut(shard) {
                s.touch(*session, clock.0);
            }
        }
        // The group ends if this fails, and with it what it has in memory.
        self.commit(g.commit_ts, |w| {
            for (shard, session, clock) in &known {
                let key = layout::session_key(*shard, *session);
                w.insert(&key, &session::encode_header(clock.0))?;
            }
            Ok(())
        })
    }

    /// Keep the reply to a request for its retries, unless the slot has that
    /// of a later one: requests of a session may finish in any order.
    pub fn remember(&self, o: Origin, outcome: &TxnOutcome) -> Result<()> {
        let g = self.lock_writer();
        if !g.knows(&o) {
            return Ok(());
        }
        self.commit(g.commit_ts, |w| remember_in(w, o.into(), outcome))
    }
}

fn holder(
    cat: &Catalog,
    view: &ReadView,
    keyspace: &str,
    index: &str,
    key: &Tuple,
) -> Result<Option<Tuple>> {
    // What does not exist nobody holds.
    let Ok(ks) = cat.get(keyspace) else {
        return Ok(None);
    };
    let idx = ks.index(index).ok().filter(|i| i.unique);
    let Some(idx) = idx else {
        return Ok(None);
    };
    let entry = layout::unique_entry_key(ks.id, idx.id, &key.encode());
    let pk = view.get(&entry)?;
    pk.map(|pk| Tuple::decode(&pk)).transpose()
}

/// One that named a keyspace the group did not have came to nothing, and is
/// not kept: the group may have it by the time the request comes again
/// (R-PART-6).
pub(super) fn remember_in(w: &mut WriteView, keep: Keep, outcome: &TxnOutcome) -> Result<()> {
    let o = keep.origin;
    if let TxnOutcome::Aborted(failed) = outcome
        && failed
            .iter()
            .any(|(_, e)| matches!(e, Error::KeyspaceNotFound(_)))
    {
        return Ok(());
    }
    let key = layout::reply_key(o.shard, o.session, session::slot(o.seq));
    if !keep.newest {
        let has = w.get_with(&key, |slot| slot.and_then(Tuple::first_u64))?;
        if has.is_some_and(|seq| seq > o.seq) {
            return Ok(());
        }
    }
    let reply = Remembered::Txn(Ok(outcome.clone()));
    w.insert(&key, &session::encode_reply(o.seq, &reply))
}

pub(super) fn stored(view: &ReadView, ks: &Arc<KeyspaceDef>, pk_enc: &[u8]) -> Result<Option<Due>> {
    let found = view.get_ts_with(&layout::record_key(ks.id, pk_enc), |b| {
        b.map(|(at, b)| StoredRecord::decode(b).map(|record| (at, b.len(), record)))
    })?;
    Ok(found.transpose()?.map(|(at, len, record)| Due {
        ks: ks.clone(),
        pk_enc: pk_enc.to_vec(),
        at,
        len,
        record,
    }))
}
