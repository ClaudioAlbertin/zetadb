//! A node's groups over one shared engine and one shared log (R-STOR-5,
//! step M2 of proposals/multi-raft.md).
//!
//! Each Raft group has a [`Replica`] here. They share the
//! storage engine, where each has its own keys and those of its shards
//! (`zeta_core::layout`), and the log, where each has its number. The store
//! owns what they share: it decides when the engine's memtable freezes,
//! and tells each group what became durable for it.
//!
//! The freeze rule. A group applies committed entries before its own copy
//! of them is durable (E-0048), so its state must never become durable
//! ahead of its log, or recovery would find the state ahead of the log.
//! With one group, `Db` freezes only up to the log's durable index. With
//! many sharing a memtable, the store freezes whatever the groups applied,
//! and the flush waits for the log: it installs only once every log write
//! handed over before the freeze is durable. The store records each
//! group's applied index with the freeze. Once that freeze is flushed, each
//! group may compact its log up to the index recorded for it.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};

use zeta_core::lsm::Lsm;
use zeta_core::vfs::Vfs;
use zeta_core::{Error, Placement};

use crate::log::{LogStore, LogWriter, SharedLog};
use crate::membership::{Members, preferred_leader};
use crate::replica::{Replica, ReplicaConfig};

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// The freezes of the engine the node's groups share, shared by the
/// threads driving them.
struct Freezes {
    /// The tag of the last freeze.
    tag: u64,
    /// Freezes not yet flushed: their tag, and each group's applied index
    /// at the time, with the replica that had applied it: another may have
    /// taken its place since. Bounded by the engine's frozen memtables,
    /// which writers keep at `max_frozen` (`Lsm::make_room`).
    queue: VecDeque<(u64, Vec<Applied>)>,
}

/// A group, its replica's id, and the index it had applied.
type Applied = (u32, u64, u64);

/// Tell a group's replica what became durable, unless another took its place.
fn set_durable(x: &mut Replica, (_, id, applied): Applied) {
    if x.id() == id {
        x.set_durable(applied);
    }
}

pub type Guard<'a> = MutexGuard<'a, Replica>;

fn lock(m: &Mutex<Replica>) -> Guard<'_> {
    // Invariant: a panic on a replica aborts the node.
    m.lock().expect("replica lock poisoned")
}

/// How often to put up with groups that are at work before waiting for them.
const MAX_MISSED: u32 = 20;

pub struct Store {
    engine: Arc<Lsm>,
    log: SharedLog,
    writer: Arc<dyn LogWriter>,
    /// Every group of the node, each behind a lock: each is driven by one
    /// thread, and the thread that maintains locks them all to freeze.
    replicas: Arc<BTreeMap<u32, Mutex<Replica>>>,
    /// The groups this handle drives.
    own: Vec<u32>,
    freezes: Arc<Mutex<Freezes>>,
    /// How often in a row [`Store::wants_freeze`] found a group at work.
    missed: u32,
}

impl Store {
    /// Open groups `groups` of the node whose state machine is in `vfs`
    /// and whose log is in `log_vfs` (which may be the same), with log
    /// writes made durable by `writer`. Each is opened with `cfg`, but its
    /// seed varied by group, and with the group's own members instead: of a
    /// new group that does not name node `cfg.id`, the node holds no
    /// replica.
    pub fn open(
        cfg: &ReplicaConfig,
        groups: &[(u32, Members)],
        vfs: Arc<dyn Vfs>,
        log_vfs: Arc<dyn Vfs>,
        writer: Arc<dyn LogWriter>,
    ) -> io::Result<Store> {
        let engine = Arc::new(Lsm::open(vfs.clone(), "state", cfg.db.clone()).map_err(io_err)?);
        let log: SharedLog = LogStore::open(log_vfs, cfg.tuning.segment_bytes, writer.clone())?;
        let mut replicas = BTreeMap::new();
        for (r, members) in groups {
            let r = *r;
            let mut c = cfg.clone();
            c.id = members.held_by(r, cfg.id);
            c.members = members.clone();
            c.seed = cfg.seed ^ (u64::from(r) << 32);
            replicas.insert(
                r,
                Mutex::new(Replica::open_group(c, r, engine.clone(), log.clone())?),
            );
        }
        Ok(Store {
            writer,
            freezes: Arc::new(Mutex::new(Freezes {
                tag: engine.durable_tag(),
                queue: VecDeque::new(),
            })),
            engine,
            log,
            own: groups.iter().map(|(r, _)| *r).collect(),
            replicas: Arc::new(replicas),
            missed: 0,
        })
    }

    /// Split into `parts` handles over the same groups, part `i` driving
    /// the groups `r` with `r % parts == i`, one per replica thread
    /// (R-PERF-4). Only one of them may [`Store::maintain`].
    pub fn split(self, parts: u32) -> Vec<Store> {
        (0..parts)
            .map(|i| Store {
                engine: self.engine.clone(),
                log: self.log.clone(),
                writer: self.writer.clone(),
                replicas: self.replicas.clone(),
                own: self
                    .own
                    .iter()
                    .copied()
                    .filter(|r| r % parts == i)
                    .collect(),
                freezes: self.freezes.clone(),
                missed: 0,
            })
            .collect()
    }

    /// The groups this handle drives.
    pub fn groups(&self) -> impl Iterator<Item = u32> + '_ {
        self.own.iter().copied()
    }

    /// Any group of the node, locked.
    pub fn replica(&self, group: u32) -> Option<Guard<'_>> {
        self.replicas.get(&group).map(lock)
    }

    pub fn replica_mut(&mut self, group: u32) -> Option<Guard<'_>> {
        self.replica(group)
    }

    /// The groups this handle drives, each locked in turn.
    pub fn replicas_mut(&mut self) -> impl Iterator<Item = (u32, Guard<'_>)> {
        let replicas = &self.replicas;
        self.own.iter().map(move |r| (*r, lock(&replicas[r])))
    }

    /// Hand each group this node leads to its preferred leader once that
    /// is safe ([`Replica::balance`]), so that leaders spread evenly over the
    /// cluster's nodes, `nodes`, given in the order of their slots
    /// (R-PART-3): the first replica that the table of placements names for
    /// the group and that votes, or without an entry [`preferred_leader`].
    /// Cheap; call it once per pass. Returns the number of transfers started.
    pub fn balance(&mut self, nodes: &[u64], table: &Placement) -> usize {
        self.replicas_mut()
            .filter_map(|(r, mut x)| {
                let preferred = |voters: &[u64]| match table.groups.get(&r) {
                    Some(p) => {
                        let mut named = p.replicas.iter().map(|r| r.id);
                        named.find(|id| voters.contains(id))
                    }
                    None => preferred_leader(r, voters, nodes),
                };
                x.balance(preferred).then_some(())
            })
            .count()
    }

    /// The writer of the log that all of the node's groups share.
    pub fn log_writer(&self) -> &Arc<dyn LogWriter> {
        &self.writer
    }

    pub fn engine(&self) -> &Arc<Lsm> {
        &self.engine
    }

    /// One unit of the engine's background work (flushes and merges).
    pub fn background_work(&self) -> io::Result<bool> {
        self.engine.background_work().map_err(io_err)
    }

    /// Tell each group what flushes made durable for it. Locks one group at
    /// a time.
    fn note_flushed(&self) {
        let durable = self.engine.durable_tag();
        let mut freezes = self.freezes.lock().expect("freeze lock poisoned");
        while freezes.queue.front().is_some_and(|(t, _)| *t <= durable) {
            let (_, applied) = freezes.queue.pop_front().expect("checked above");
            for a in applied {
                if let Some(m) = self.replicas.get(&a.0) {
                    set_durable(&mut lock(m), a);
                }
            }
        }
    }

    /// Whether something calls for a freeze. Locks one group at a time. One
    /// that is at work is asked next time instead, as whoever calls this has
    /// groups of its own to drive, but not forever.
    fn wants_freeze(&mut self) -> bool {
        if self.engine.active_bytes() >= self.engine.memtable_bytes() {
            // Also while an earlier one waits for its flush; writers'
            // `make_room` bounds how many do.
            return true;
        }
        // A checkpoint's freeze would only add a small memtable while one is
        // being flushed: let that finish, as `Db::checkpoint` does.
        if self.engine.frozen() > 0 {
            return false;
        }
        let wait = self.missed >= MAX_MISSED;
        let mut missed = false;
        let wants = self.replicas.values().any(|m| {
            let x = match m.try_lock() {
                Ok(x) => x,
                Err(TryLockError::WouldBlock) if !wait => {
                    missed = true;
                    return false;
                }
                Err(_) => lock(m),
            };
            x.wants_checkpoint() || x.needs_flush()
        });
        self.missed = if missed { self.missed + 1 } else { 0 };
        wants
    }

    /// Freeze the engine when something calls for it, and tell each group
    /// what became durable. Call after every pass over the groups. It stops
    /// every group only to freeze, and waits for no disk once it has.
    pub fn maintain(&mut self) -> io::Result<()> {
        self.note_flushed();
        if !self.wants_freeze() {
            return Ok(());
        }
        // Every group is locked, so that none applies while the memtable
        // freezes: the applied indexes recorded with a freeze must be
        // exactly what it holds, and `Lsm::write_disjoint` requires that
        // no freeze runs while it builds. Only this thread freezes, so a
        // freeze is still called for.
        let mut freezes = self.freezes.lock().expect("freeze lock poisoned");
        let mut replicas: Vec<(u32, Guard<'_>)> =
            self.replicas.iter().map(|(r, m)| (*r, lock(m))).collect();
        for (_, x) in &mut replicas {
            x.store_order()?;
        }
        // The index the group's state records, not the replica's applied
        // count: an empty entry (a new leader's) moves the latter only, and
        // the log must not be compacted past what the state records.
        let applied: Vec<Applied> = replicas
            .iter()
            .filter(|(_, x)| x.active())
            .map(|(r, x)| (*r, x.id(), x.db().applied_index()))
            .collect();
        for (_, x) in &mut replicas {
            x.note_frozen();
        }
        if self.engine.active_bytes() == 0 {
            // Nothing waits for a flush: everything applied is durable.
            for (a, (_, x)) in applied
                .into_iter()
                .zip(replicas.iter_mut().filter(|(_, x)| x.active()))
            {
                set_durable(x, a);
            }
            return Ok(());
        }
        // Groups may have applied entries that their own log does not hold
        // durably yet: leaders do, while their fsync runs (E-0048), and with
        // many groups one nearly always is. The flush waits for them
        // instead of every group. A ready's entries are handed to the log
        // writer before any of them is applied, so the last job submitted
        // covers all that was applied; no group submits another meanwhile.
        let job = self.log.lock().expect("log lock poisoned").last_job();
        let writer = self.writer.clone();
        let logged = move || {
            let e = |e: io::Error| Error::Storage(e.to_string());
            writer.wait_for(job).map_err(e)
        };
        freezes.tag = freezes.tag.max(self.engine.durable_tag()) + 1;
        let tag = freezes.tag;
        self.engine.freeze_until(tag, Arc::new(logged));
        // Invariant: the memtable was not empty, so this froze it; else the
        // tag would never become durable and logs never compact again.
        assert_eq!(
            self.engine.active_bytes(),
            0,
            "a non-empty memtable freezes"
        );
        freezes.queue.push_back((tag, applied));
        Ok(())
    }
}
