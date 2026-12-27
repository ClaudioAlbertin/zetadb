//! Who is in line for each record, in the order of places.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashMap};
use std::hash::{BuildHasherDefault, Hash as _, Hasher as _};
use std::sync::Arc;

use super::{Names, Place};

/// What stands for each of these names in a [`Line`]. Two names may get the
/// same: then one transaction waits for another without need.
pub(super) fn keys(names: &Names) -> Arc<[u64]> {
    let key = |n| {
        let mut h = DefaultHasher::new();
        super::Name::hash(n, &mut h);
        h.finish()
    };
    names.iter().map(key).collect()
}

/// Transactions by the records they name. A transaction is at one place in
/// all its lines.
#[derive(Clone, Default)]
pub(super) struct Line {
    /// Only looked up, never iterated over: that would have no fixed order.
    lines: HashMap<u64, BTreeSet<Place>, BuildHasherDefault<DefaultHasher>>,
}

impl Line {
    pub fn join(&mut self, keys: &[u64], p: Place) {
        for k in keys {
            self.lines.entry(*k).or_default().insert(p);
        }
    }

    /// Returns who is first on any of these now.
    pub fn leave(&mut self, keys: &[u64], p: Place) -> Vec<Place> {
        let mut first = Vec::new();
        for k in keys {
            let Some(line) = self.lines.get_mut(k) else {
                continue;
            };
            line.remove(&p);
            match line.first() {
                Some(p) => first.push(*p),
                None => {
                    self.lines.remove(k);
                }
            }
        }
        first
    }

    pub fn any_before(&self, keys: &[u64], p: Place) -> bool {
        let first = |k| self.lines.get(k).and_then(BTreeSet::first);
        keys.iter().filter_map(first).any(|first| *first < p)
    }

    pub fn any_from(&self, keys: &[u64], p: Place) -> bool {
        let last = |k| self.lines.get(k).and_then(BTreeSet::last);
        keys.iter().filter_map(last).any(|last| *last >= p)
    }
}
