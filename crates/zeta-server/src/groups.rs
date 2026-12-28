//! The groups this node knows of. A node starts with those that its data
//! names, and opens each one that begins while it runs (R-PART-5): the table of
//! placements says which there are (R-PART-7), and none ever ends.

use std::io;
use std::ops::Index;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use zeta_core::{Db, Placement};
use zeta_replica::ReadGate;
use zeta_replica::order::MAX_GROUPS;
use zeta_replica::store::Store;

use crate::datadir::Recovery;

/// Each group's state and its lease (E-0104), by number, for the tasks that
/// serve requests. A group's place is filled once; those that are there are
/// the first ones, without a gap.
pub(crate) struct Groups {
    all: Box<[OnceLock<Open>]>,
    count: AtomicUsize,
}

struct Open {
    db: Arc<Db>,
    gate: Arc<ReadGate>,
}

impl Groups {
    pub(crate) fn new() -> Groups {
        Groups {
            all: (0..MAX_GROUPS).map(|_| OnceLock::new()).collect(),
            count: AtomicUsize::new(0),
        }
    }

    /// Open the groups up to number `last` that are not. Returns whether
    /// there were any. One thread at a time does this.
    pub(crate) fn open(
        &self,
        store: &Store,
        last: u32,
        recovery: Option<&Recovery>,
    ) -> io::Result<bool> {
        let first = self.count();
        for group in first..last + 1 {
            // Its replica says once that it has recovered.
            recovery.inspect(|r| r.more());
            store.begin(group)?;
            // Invariant: it was just opened.
            let x = store.replica(group).expect("the group is open");
            let open = Open {
                db: x.db().clone(),
                gate: x.read_gate(),
            };
            // Invariant: `last` is a group's number, and each has a place.
            let _ = self.all[group as usize].set(open);
            self.count.store(group as usize + 1, Ordering::Release);
        }
        Ok(last >= first)
    }

    /// How many there are, the meta group included.
    pub(crate) fn count(&self) -> u32 {
        self.count.load(Ordering::Acquire) as u32
    }

    pub(crate) fn get(&self, group: usize) -> Option<&Arc<Db>> {
        Some(&self.all.get(group)?.get()?.db)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Arc<Db>> {
        (0..self.count() as usize).filter_map(|r| self.get(r))
    }

    /// The group's lease, for strong reads served on the request's task.
    pub(crate) fn gate(&self, group: u32) -> &Arc<ReadGate> {
        // Invariant: as for a group's state.
        let open = self.all[group as usize].get();
        &open.expect("the group is open").gate
    }
}

impl Index<usize> for Groups {
    type Output = Arc<Db>;

    fn index(&self, group: usize) -> &Arc<Db> {
        // Invariant: a request goes to a group that is open (`Ctx::locate`).
        self.get(group).expect("the group is open")
    }
}

/// The highest number of a group that the table names.
pub(crate) fn last_group(table: &Placement) -> u32 {
    table.groups.last_key_value().map_or(0, |(g, _)| *g)
}
