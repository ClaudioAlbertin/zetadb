//! Applying log entries: batches of writes and transactions, client
//! sessions, and entries that only move the clock.

use std::ops::Bound;

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::limits::MAX_SESSIONS;
use crate::lsm::WriteView;
use crate::session::{Admission, Remembered, Sessions};
use crate::types::{BatchOp, BatchResult, Origin, Txn, TxnOutcome, WriteOp, WriteOutcome};
use crate::{layout, session};
use std::collections::BTreeMap;

use super::expiry::{EXPIRE_WHEN_IDLE, budget, expire};
use super::ops::{Counters, apply, txn_in};
use super::{Db, LAST_VERSION, record_applied};

impl Db {
    /// Apply `ops` in order in one durable commit. Each op succeeds or fails
    /// on its own and sees the effects of earlier ops in the batch. The outer
    /// `Err` means the commit itself failed and nothing was applied.
    pub fn write_batch(&self, ops: &[WriteOp]) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_at(ops, None)
    }

    /// [`Db::write_batch`] as the command at replicated log index `at`.
    pub fn write_batch_at(
        &self,
        ops: &[WriteOp],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        self.write_batch_from_at(ops, &[], at)
    }

    /// [`Db::write_batch_at`] for requests sent in client sessions
    /// (R-API-6): `origins` holds one entry per op, or none at all. An op in
    /// a session is executed once; a retry gets the reply it had.
    pub fn write_batch_from_at(
        &self,
        ops: &[WriteOp],
        origins: &[Option<Origin>],
        at: Option<u64>,
    ) -> Result<Vec<Result<WriteOutcome>>> {
        let ops: Vec<_> = ops.iter().cloned().map(BatchOp::Write).collect();
        Ok(self
            .apply_batch_from_at(&ops, origins, at)?
            .into_iter()
            .map(|r| match r {
                BatchResult::Write(r) => r,
                BatchResult::Txn(_) => {
                    unreachable!("a write's result is a write's")
                }
            })
            .collect())
    }

    /// Apply a transaction (R-TXN-1) in one durable commit: if every
    /// condition holds, its operations in order, all or nothing. The outer
    /// `Err` means the commit itself failed.
    pub fn write_txn(&self, txn: &Txn) -> Result<TxnOutcome> {
        self.write_txn_at(txn, None)?
    }

    /// [`Db::write_txn`] as the command at replicated log index `at`. The
    /// outer error is a storage failure; the inner result is the request's.
    /// A transaction that is aborted, or malformed (empty), still records
    /// `at`.
    pub fn write_txn_at(&self, txn: &Txn, at: Option<u64>) -> Result<Result<TxnOutcome>> {
        self.write_txn_from_at(txn, None, at)
    }

    /// [`Db::write_txn_at`] for a transaction sent in a client session
    /// (R-API-6): executed once; a retry gets the reply it had.
    pub fn write_txn_from_at(
        &self,
        txn: &Txn,
        origin: Option<Origin>,
        at: Option<u64>,
    ) -> Result<Result<TxnOutcome>> {
        let ops = [BatchOp::Txn(txn.clone())];
        match self.apply_batch_from_at(&ops, &[origin], at)?.pop() {
            Some(BatchResult::Txn(r)) => Ok(r),
            _ => unreachable!("one transaction's result"),
        }
    }

    /// Apply writes and transactions in order, in one durable commit, as
    /// the command at replicated log index `at` (R-TXN-1, R-REPL-3). Each
    /// succeeds or fails on its own and sees the effects of those before
    /// it; a transaction is all or nothing. `origins` holds one entry per
    /// op, or none at all: an op in a client session is executed once, and
    /// a retry gets the reply it had (R-API-6). The outer `Err` means the
    /// commit itself failed and nothing was applied.
    pub fn apply_batch_from_at(
        &self,
        ops: &[BatchOp],
        origins: &[Option<Origin>],
        at: Option<u64>,
    ) -> Result<Vec<BatchResult>> {
        assert!(
            origins.is_empty() || origins.len() == ops.len(),
            "one origin per op, or none"
        );
        let mut guard = self.lock_writer();
        if guard.ordered && !ops.is_empty() {
            // An ordered group runs its transactions at their places. These
            // were on their way when it began to.
            drop(guard);
            self.apply_batch_from_at(&[], &[], at)?;
            let e = || Error::InvalidArgument("the group is ordered".into());
            let refused = ops.iter().map(|op| match op {
                BatchOp::Write(_) => BatchResult::Write(Err(e())),
                BatchOp::Txn(_) => BatchResult::Txn(Err(e())),
            });
            return Ok(refused.collect());
        }
        // A batch of nothing only records an applied index (a new leader's
        // empty entries, which replicas record when they like): it commits
        // nothing, so it keeps the commit timestamp.
        let ts = if ops.is_empty() {
            guard.commit_ts
        } else {
            guard.next_ts()
        };
        let cat = self.catalog();
        let prev = guard.commit_ts;
        let mut batch = Batch {
            cat: &cat,
            ts,
            n: guard.counters(),
            touched: Vec::new(),
        };
        self.store.make_room()?;
        let mut left = guard.purge_behind;
        let results = self.commit(ts, |w| {
            if !ops.is_empty() {
                expire(w, &cat, ts, budget(ops), &mut batch.n)?;
            }
            let mut results = Vec::with_capacity(ops.len());
            for (i, op) in ops.iter().enumerate() {
                let origin = origins.get(i).copied().flatten();
                let admission = batch.admit(w, &guard.sessions, origin)?;
                results.push(match op {
                    BatchOp::Write(op) => BatchResult::Write(match admission {
                        Admission::Execute => batch.write(w, op, origin)?,
                        Admission::Answer(Remembered::Write(r)) => r,
                        Admission::Answer(_) => Err(reused()),
                        Admission::Refuse(e) => Err(e),
                    }),
                    BatchOp::Txn(txn) => BatchResult::Txn(match admission {
                        Admission::Execute => batch.txn(w, txn, origin)?,
                        Admission::Answer(Remembered::Txn(r)) => r,
                        Admission::Answer(_) => Err(reused()),
                        Admission::Refuse(e) => Err(e),
                    }),
                });
            }
            if batch.n.version != guard.last_version {
                w.insert(
                    &layout::meta_key(self.sys, LAST_VERSION),
                    &batch.n.version.to_be_bytes(),
                )?;
            }
            // A batch of nothing must change nothing: only some replicas
            // commit it.
            if !ops.is_empty() {
                left = self.tend_markers(w, &cat, (prev, ts), 2 * budget(&[]), left)?;
            }
            record_applied(self.sys, w, at, ts)?;
            Ok(results)
        })?;
        guard.count(&batch.n);
        self.count_expired(batch.n.expired);
        guard.purge_behind = left;
        for (o, at) in batch.touched {
            // Invariant: it was found there.
            let sessions = guard.sessions.get_mut(&o.shard).expect("its shard");
            sessions.touch(o.session, at);
        }
        self.committed(&mut guard, at, ts);
        Ok(results)
    }

    /// Apply an entry that carries nothing but a commit timestamp, as the
    /// command at log index `at`: an idle group's leader proposes one so
    /// that the group's resolved timestamp keeps up (R-TXN-10), or to delete
    /// expired records that are left (R-API-9).
    pub fn advance_at(&self, at: Option<u64>) -> Result<()> {
        let mut guard = self.lock_writer();
        let ts = guard.next_ts();
        let prev = guard.commit_ts;
        let cat = self.catalog();
        self.store.make_room()?;
        let mut n = guard.counters();
        let mut left = false;
        self.commit(ts, |w| {
            expire(w, &cat, ts, EXPIRE_WHEN_IDLE, &mut n)?;
            let least = 2 * EXPIRE_WHEN_IDLE;
            left = self.tend_markers(w, &cat, (prev, ts), least, guard.purge_behind)?;
            record_applied(self.sys, w, at, ts)
        })?;
        guard.purge_behind = left;
        guard.count(&n);
        self.count_expired(n.expired);
        self.committed(&mut guard, at, ts);
        Ok(())
    }

    /// Register a client session of shard `shard` (R-API-6), as the command at
    /// log index `at`. Registering a known session only marks it used. When the
    /// shard's table is full, its session used least recently is evicted with
    /// its replies. Returns whether this group owns the shard: if not, it only
    /// records `at`.
    pub fn register_session_at(&self, shard: u32, id: u128, at: Option<u64>) -> Result<bool> {
        let mut guard = self.lock_writer();
        let Some(sessions) = guard.sessions.get(&shard) else {
            drop(guard);
            self.apply_batch_from_at(&[], &[], at)?;
            return Ok(false);
        };
        let clock = sessions.clock() + 1;
        let full = !sessions.contains(id) && sessions.len() >= MAX_SESSIONS;
        let evict = full.then(|| sessions.oldest()).flatten();
        let ts = guard.next_ts();
        self.store.make_room()?;
        if evict.is_some() {
            // Its replies are looked for in the engine.
            self.store.add_late();
        }
        self.commit(ts, |w| {
            if let Some(old) = evict {
                w.remove(&layout::session_key(shard, old))?;
                let (lo, hi) = (
                    layout::reply_key(shard, old, 0),
                    layout::reply_key(shard, old, u16::MAX),
                );
                let mut slots = Vec::new();
                w.base()
                    .scan(Bound::Included(&lo), Bound::Included(&hi), false, |k, _| {
                        slots.push(k.to_vec());
                        Ok(true)
                    })?;
                for k in slots {
                    w.remove(&k)?;
                }
            }
            w.insert(
                &layout::session_key(shard, id),
                &session::encode_header(clock),
            )?;
            record_applied(self.sys, w, at, ts)
        })?;
        // Invariant: it was found above.
        let sessions = guard.sessions.get_mut(&shard).expect("its shard");
        if let Some(old) = evict {
            sessions.remove(old);
        }
        sessions.touch(id, clock);
        // Else storing what was in memory of it would set that back.
        guard.unstored.use_stored(shard, id);
        if let Some(old) = evict {
            guard.unstored.remove(shard, old);
        }
        self.committed(&mut guard, at, ts);
        Ok(true)
    }

    /// How many client sessions are registered, in all of the shards.
    pub fn sessions(&self) -> usize {
        let g = self.lock_writer();
        g.sessions.values().map(Sessions::len).sum()
    }

    /// How often a session of any shard was registered or used: the more
    /// recently one of a shard was, the later it is forgotten.
    pub fn session_clock(&self) -> u64 {
        let g = self.lock_writer();
        g.sessions.values().map(Sessions::clock).sum()
    }

    /// Convenience: one op in its own commit.
    pub fn write(&self, op: WriteOp) -> Result<WriteOutcome> {
        self.write_batch(std::slice::from_ref(&op))?
            .pop()
            .expect("one result per op")
    }
}

pub(super) fn fatal(e: &Error) -> bool {
    matches!(e, Error::Storage(_) | Error::Corruption(_))
}

/// A batch being applied in one commit. What it counts becomes the
/// group's once the commit is through.
struct Batch<'a> {
    cat: &'a Catalog,
    /// The commit's timestamp.
    ts: u64,
    /// Versions assigned, and when the next record expires.
    n: Counters,
    /// The sessions used, and their shard's clock at each use.
    touched: Vec<(Origin, u64)>,
}

impl Batch<'_> {
    /// Whether to execute a request from `origin`, or what to answer it
    /// (R-API-6). Outside a session, everything is executed.
    fn admit(
        &mut self,
        w: &mut WriteView,
        sessions: &BTreeMap<u32, Sessions>,
        origin: Option<Origin>,
    ) -> Result<Admission> {
        let Some(o) = origin else {
            return Ok(Admission::Execute);
        };
        let sessions = sessions.get(&o.shard);
        let Some(sessions) = sessions.filter(|s| s.contains(o.session)) else {
            return Ok(Admission::Refuse(Error::SessionExpired));
        };
        let mut before = self.touched.iter().rev();
        let last = before.find(|(b, _)| b.shard == o.shard);
        let clock = last.map_or(sessions.clock(), |(_, at)| *at) + 1;
        self.touched.push((o, clock));
        w.insert(
            &layout::session_key(o.shard, o.session),
            &session::encode_header(clock),
        )?;
        let key = layout::reply_key(o.shard, o.session, session::slot(o.seq));
        w.get_with(&key, |slot| session::admit(true, o, slot))?
    }

    /// Keep the reply to a request sent in a session, for its retries.
    fn remember(&self, w: &mut WriteView, origin: Option<Origin>, r: Remembered) -> Result<()> {
        match origin {
            Some(o) => w.insert(
                &layout::reply_key(o.shard, o.session, session::slot(o.seq)),
                &session::encode_reply(o.seq, &r),
            ),
            None => Ok(()),
        }
    }

    /// The outer error is a storage error, which poisons the whole batch:
    /// nothing is committed. The same goes for the methods below.
    pub(super) fn write(
        &mut self,
        w: &mut WriteView,
        op: &WriteOp,
        origin: Option<Origin>,
    ) -> Result<Result<WriteOutcome>> {
        let r = storage_error_out(apply(w, self.cat, op, &mut self.n, self.ts))?;
        if origin.is_some() {
            self.remember(w, origin, Remembered::Write(r.clone()))?;
        }
        Ok(r)
    }

    fn txn(
        &mut self,
        w: &mut WriteView,
        txn: &Txn,
        origin: Option<Origin>,
    ) -> Result<Result<TxnOutcome>> {
        let r = match crate::model::check_txn(txn) {
            Err(e) => Err(e),
            Ok(()) => {
                let before = self.n.version;
                let sp = w.savepoint();
                let r = txn_in(w, self.cat, txn, &mut self.n, self.ts)?;
                if matches!(r, TxnOutcome::Committed(_)) {
                    w.release(sp);
                } else {
                    w.rollback(sp);
                    self.n.version = before;
                }
                Ok(r)
            }
        };
        if origin.is_some() {
            self.remember(w, origin, Remembered::Txn(r.clone()))?;
        }
        Ok(r)
    }
}

/// An operation's result, with a storage error taken out of it.
fn storage_error_out<T>(r: Result<T>) -> Result<Result<T>> {
    match r {
        Err(e) if fatal(&e) => Err(e),
        r => Ok(r),
    }
}

pub(super) fn reused() -> Error {
    Error::InvalidArgument("sequence number already used by another kind of request".into())
}
