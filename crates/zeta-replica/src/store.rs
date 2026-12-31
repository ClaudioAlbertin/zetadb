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

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, TryLockError};

use zeta_core::db::Nodes;
use zeta_core::lsm::Lsm;
use zeta_core::vfs::Vfs;
use zeta_core::{Error, Placement};

use crate::log::{LogStore, LogWriter, SharedLog};
use crate::membership::{Members, slot_of};
use crate::order::MAX_GROUPS;
use crate::placement::leaders;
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

/// Every group of the node, each behind a lock: each is driven by one thread,
/// and the thread that maintains locks them all to freeze. A group that the
/// node learns of gets its place while the others run ([`Store::begin`]).
struct Groups {
    all: Box<[OnceLock<Box<Mutex<Replica>>>]>,
    /// The numbers of those that are there, in order.
    open: RwLock<Arc<[u32]>>,
    /// What each opens with, but for its id, members and seed.
    cfg: ReplicaConfig,
    /// The snapshots that they send.
    links: Arc<crate::replica::chunks::Links>,
}

impl Groups {
    fn get(&self, group: u32) -> Option<&Mutex<Replica>> {
        self.all.get(group as usize)?.get().map(|x| &**x)
    }

    fn open(&self) -> Arc<[u32]> {
        // Invariant: no code panics while holding this lock.
        self.open.read().expect("groups lock poisoned").clone()
    }

    fn iter(&self) -> impl Iterator<Item = (u32, &Mutex<Replica>)> {
        let all = self.open();
        let all = (0..all.len()).map(move |i| all[i]);
        all.filter_map(|r| Some((r, self.get(r)?)))
    }

    /// Open group `r` with these members, unless it is there. While no freeze
    /// runs.
    fn begin(
        &self,
        r: u32,
        members: &Members,
        engine: &Arc<Lsm>,
        log: &SharedLog,
    ) -> io::Result<()> {
        let no_place = || io_err(format!("no group has the number {r}"));
        let place = self.all.get(r as usize).ok_or_else(no_place)?;
        if place.get().is_some() {
            return Ok(());
        }
        let mut c = self.cfg.clone();
        c.id = members.held_by(r, c.id);
        c.members = members.clone();
        c.seed ^= u64::from(r) << 32;
        let mut x = Replica::open_group(c, r, engine.clone(), log.clone())?;
        x.share_links(self.links.clone());
        let mut open = self.open.write().expect("groups lock poisoned");
        // Nobody else opened it: whoever does holds the lock of the freezes.
        let _ = place.set(Box::new(Mutex::new(x)));
        let at = open.partition_point(|g| *g < r);
        *open = [&open[..at], &[r], &open[at..]].concat().into();
        Ok(())
    }
}

/// How often to put up with groups that are at work before waiting for them.
const MAX_MISSED: u32 = 20;

pub struct Store {
    engine: Arc<Lsm>,
    log: SharedLog,
    writer: Arc<dyn LogWriter>,
    groups: Arc<Groups>,
    /// This handle drives the groups `r` with `r % parts == part`: those it
    /// knew of when it last looked.
    own: Vec<u32>,
    part: u32,
    parts: u32,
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
        let all = Groups {
            all: (0..MAX_GROUPS).map(|_| OnceLock::new()).collect(),
            open: RwLock::new(Arc::new([])),
            cfg: cfg.clone(),
            links: Arc::default(),
        };
        for (r, members) in groups {
            all.begin(*r, members, &engine, &log)?;
        }
        Ok(Store {
            writer,
            freezes: Arc::new(Mutex::new(Freezes {
                tag: engine.durable_tag(),
                queue: VecDeque::new(),
            })),
            engine,
            log,
            own: all.open().to_vec(),
            groups: Arc::new(all),
            part: 0,
            parts: 1,
            missed: 0,
        })
    }

    /// Open group `group`, unless it is there: the node learned that it is to
    /// exist, and gets a replica when the table of placements says so. Whoever
    /// drives it has it from its next pass on ([`Store::find_own`]).
    pub fn begin(&self, group: u32) -> io::Result<()> {
        if self.groups.get(group).is_some() {
            return Ok(());
        }
        // A replica writes to the engine as it opens, which no freeze may meet.
        let _freezes = self.freezes.lock().expect("freeze lock poisoned");
        let members = Members::default();
        (self.groups).begin(group, &members, &self.engine, &self.log)
    }

    /// Look for groups that this handle is to drive and does not yet. Returns
    /// them.
    pub fn find_own(&mut self) -> Vec<u32> {
        let mine = |r: &u32| r % self.parts == self.part && !self.own.contains(r);
        let new: Vec<u32> = self.groups.open().iter().copied().filter(mine).collect();
        self.own.extend(&new);
        self.own.sort_unstable();
        new
    }

    /// Split into `parts` handles over the same groups, part `i` driving
    /// the groups `r` with `r % parts == i`, one per replica thread
    /// (R-PERF-4). Only one of them may [`Store::maintain`].
    pub fn split(self, parts: u32) -> Vec<Store> {
        let open = self.groups.open();
        let part = |part| Store {
            engine: self.engine.clone(),
            log: self.log.clone(),
            writer: self.writer.clone(),
            groups: self.groups.clone(),
            own: (open.iter().copied())
                .filter(|r| r % parts == part)
                .collect(),
            part,
            parts,
            freezes: self.freezes.clone(),
            missed: 0,
        };
        (0..parts).map(part).collect()
    }

    /// The groups this handle drives.
    pub fn groups(&self) -> impl Iterator<Item = u32> + '_ {
        self.own.iter().copied()
    }

    /// Any group of the node, locked.
    pub fn replica(&self, group: u32) -> Option<Guard<'_>> {
        self.groups.get(group).map(lock)
    }

    pub fn replica_mut(&mut self, group: u32) -> Option<Guard<'_>> {
        self.replica(group)
    }

    /// The groups this handle drives, each locked in turn.
    pub fn replicas_mut(&mut self) -> impl Iterator<Item = (u32, Guard<'_>)> {
        let all = &self.groups;
        let own = self.own.iter();
        own.filter_map(move |r| Some((*r, lock(all.get(*r)?))))
    }

    /// Hand each group this node leads to one that is to lead it rather
    /// ([`leaders`]), once that is safe ([`Replica::balance`]). `nodes` are the
    /// cluster's, in the order of their slots, `table` and `known` this node's
    /// copies of the tables of placements and of nodes. Not to a node for which
    /// `newer(slot)` says that its copy is newer: it may hand the group back.
    /// Cheap; call it once per pass. Returns the number of transfers started.
    pub fn balance(
        &mut self,
        nodes: &[u64],
        table: &Placement,
        known: &Nodes,
        newer: impl Fn(u64) -> bool,
    ) -> usize {
        self.replicas_mut()
            .filter_map(|(group, mut x)| {
                let me = x.id();
                let order = |voters: &[u64]| {
                    let mut all = leaders(group, voters, nodes, table, known);
                    all.retain(|id| *id == me || !newer(slot_of(*id)));
                    all
                };
                x.balance(order).then_some(())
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
                if let Some(m) = self.groups.get(a.0) {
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
        let wants = self.groups.iter().any(|(_, m)| {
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
            self.groups.iter().map(|(r, m)| (r, lock(m))).collect();
        for (_, x) in &mut replicas {
            x.store_rows()?;
        }
        if self.engine.active_bytes() == 0 {
            // No flush will come of this that could store the rest.
            for (_, x) in &mut replicas {
                x.store_order()?;
            }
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
        let late = replicas.iter_mut().filter_map(|(_, x)| x.set_aside());
        let late = late.collect();
        self.engine.freeze_until(tag, Arc::new(logged), late);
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
