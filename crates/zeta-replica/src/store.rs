//! A node's ranges over one shared engine and one shared log (R-STOR-5,
//! step M2 of research/proposal-multi-raft.md).
//!
//! Each range is a [`Replica`] of its own Raft group. They share the
//! storage engine, whose keys each range owns a span of
//! (`zeta_core::layout`), and the log, where each is one group. The store
//! owns what they share: it decides when the engine's memtable freezes,
//! and tells each range what became durable for it.
//!
//! The freeze rule. A range applies committed entries before its own copy
//! of them is durable (E-0048), so its state must never become durable
//! ahead of its log, or recovery would find the state ahead of the log.
//! With one range, `Db` freezes only up to the log's durable index. With
//! many sharing a memtable, the store freezes only when every range's
//! applied entries are durable in the log, and records each range's
//! applied index with the freeze. Once that freeze is flushed, each range
//! may compact its log up to the index recorded for it.
//!
//! A node with range 0 alone runs it as a standalone replica instead,
//! which freezes its own engine by the one-range rule: the same files, and
//! exactly the behaviour of a node from before ranges.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;

use zeta_core::lsm::Lsm;
use zeta_core::vfs::Vfs;

use crate::log::{LogStore, LogWriter, SharedLog};
use crate::replica::{Replica, ReplicaConfig};

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

pub struct Store {
    engine: Arc<Lsm>,
    writer: Arc<dyn LogWriter>,
    /// Range 0 alone, as a standalone replica: `maintain` has nothing to do.
    solo: bool,
    replicas: BTreeMap<u32, Replica>,
    /// The tag of the last freeze.
    tag: u64,
    /// Freezes not yet flushed: their tag, and each range's applied index
    /// at the time. Bounded by the engine's frozen memtables, which
    /// writers keep at `max_frozen` (`Lsm::make_room`).
    freezes: VecDeque<(u64, Vec<(u32, u64)>)>,
}

impl Store {
    /// Open ranges `ranges` of the node whose state machine is in `vfs`
    /// and whose log is in `log_vfs` (which may be the same), each with
    /// `cfg` (its seed varied by range), with log writes made durable by
    /// `writer`.
    pub fn open(
        cfg: &ReplicaConfig,
        ranges: &[u32],
        vfs: Arc<dyn Vfs>,
        log_vfs: Arc<dyn Vfs>,
        writer: Arc<dyn LogWriter>,
    ) -> io::Result<Store> {
        if ranges == [0] {
            let x = Replica::open_with_writer(cfg.clone(), vfs, log_vfs, writer.clone())?;
            return Ok(Store {
                writer,
                solo: true,
                tag: 0,
                engine: x.db().engine().clone(),
                replicas: BTreeMap::from([(0, x)]),
                freezes: VecDeque::new(),
            });
        }
        let engine = Arc::new(Lsm::open(vfs.clone(), "state", cfg.db.clone()).map_err(io_err)?);
        let log: SharedLog = LogStore::open(log_vfs, cfg.tuning.segment_bytes, writer.clone())?;
        let mut replicas = BTreeMap::new();
        for &r in ranges {
            let mut c = cfg.clone();
            c.seed = cfg.seed ^ (u64::from(r) << 32);
            replicas.insert(r, Replica::open_range(c, r, engine.clone(), log.clone())?);
        }
        Ok(Store {
            writer,
            solo: false,
            tag: engine.durable_tag(),
            engine,
            replicas,
            freezes: VecDeque::new(),
        })
    }

    pub fn ranges(&self) -> impl Iterator<Item = u32> + '_ {
        self.replicas.keys().copied()
    }

    pub fn replica(&self, range: u32) -> Option<&Replica> {
        self.replicas.get(&range)
    }

    pub fn replica_mut(&mut self, range: u32) -> Option<&mut Replica> {
        self.replicas.get_mut(&range)
    }

    pub fn replicas_mut(&mut self) -> impl Iterator<Item = (u32, &mut Replica)> {
        self.replicas.iter_mut().map(|(r, x)| (*r, x))
    }

    /// Hand each range this node leads to its preferred leader once that
    /// is safe ([`Replica::balance`]): range `r`'s is voter `r` modulo the
    /// voter count, so leaders spread evenly over nodes (R-PART-3). Cheap;
    /// call it once per pass. Returns the number of transfers started.
    pub fn balance(&mut self) -> usize {
        self.replicas_mut()
            .filter_map(|(r, x)| x.balance(u64::from(r)).then_some(()))
            .count()
    }

    pub fn engine(&self) -> &Arc<Lsm> {
        &self.engine
    }

    /// One unit of the engine's background work (flushes and merges).
    pub fn background_work(&self) -> io::Result<bool> {
        self.engine.background_work().map_err(io_err)
    }

    /// Freeze the engine when the rule allows and something calls for it,
    /// and tell each range what became durable. Call after every pass over
    /// the ranges.
    pub fn maintain(&mut self) -> io::Result<()> {
        if self.solo {
            return Ok(());
        }
        let durable = self.engine.durable_tag();
        while self.freezes.front().is_some_and(|(t, _)| *t <= durable) {
            let (_, applied) = self.freezes.pop_front().expect("checked above");
            for (r, a) in applied {
                if let Some(x) = self.replicas.get_mut(&r) {
                    x.set_durable(a);
                }
            }
        }
        let full = self.engine.active_bytes() >= self.engine.memtable_bytes();
        if self.engine.frozen() > 0 && !full {
            // A checkpoint's freeze would only add a small memtable: let
            // the flush finish, as `Db::checkpoint` does. A full memtable
            // freezes anyway; writers' `make_room` bounds frozen ones.
            return Ok(());
        }
        let wanted = full
            || self
                .replicas
                .values()
                .any(|x| x.wants_checkpoint() || x.needs_flush());
        if !wanted {
            return Ok(());
        }
        if !self.replicas.values().all(Replica::applied_is_logged) {
            // Some range applied entries its own log copy does not yet
            // hold durably: leaders do, while their fsync runs (E-0048).
            // With many ranges one nearly always is, so past twice its
            // size the memtable waits for the log instead: once every log
            // write is durable, nothing applied is ahead of it.
            if self.engine.active_bytes() < 2 * self.engine.memtable_bytes() {
                return Ok(());
            }
            self.writer.wait_all()?;
            for x in self.replicas.values_mut() {
                x.poll_log()?;
            }
            // Invariant: a ready's entries are handed to the log writer
            // before any of them is applied, so once every write is
            // durable no range is applied ahead of its log.
            assert!(
                self.replicas.values().all(Replica::applied_is_logged),
                "applied entries the log writer never had"
            );
        }
        // The index the range's state records, not the replica's applied
        // count: an empty entry (a new leader's) moves the latter only, and
        // the log must not be compacted past what the state records.
        let applied: Vec<(u32, u64)> = self
            .replicas
            .iter()
            .map(|(r, x)| (*r, x.db().applied_index()))
            .collect();
        for x in self.replicas.values_mut() {
            x.note_frozen();
        }
        if self.engine.active_bytes() == 0 {
            // Nothing waits for a flush: everything applied is durable.
            for (r, a) in applied {
                if let Some(x) = self.replicas.get_mut(&r) {
                    x.set_durable(a);
                }
            }
            return Ok(());
        }
        self.tag = self.tag.max(durable) + 1;
        let before = self.engine.frozen();
        self.engine.freeze(self.tag);
        // Invariant: the memtable was not empty, so this froze it; else the
        // tag would never become durable and logs never compact again.
        assert_eq!(
            self.engine.frozen(),
            before + 1,
            "a non-empty memtable freezes"
        );
        self.freezes.push_back((self.tag, applied));
        Ok(())
    }
}
