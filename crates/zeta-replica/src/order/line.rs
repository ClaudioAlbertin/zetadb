//! Who is in line for each record, in the order of places.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashMap};
use std::hash::{BuildHasherDefault, Hash as _, Hasher};
use std::sync::Arc;

use zeta_core::Tuple;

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

/// The same for a record, without a [`super::Name`].
pub(super) fn record_key(keyspace: &str, key: &Tuple) -> u64 {
    let mut h = DefaultHasher::new();
    // As `Name` has them.
    keyspace.hash(&mut h);
    None::<&str>.hash(&mut h);
    key.hash(&mut h);
    h.finish()
}

/// What it is given is a hash already.
#[derive(Default)]
pub(super) struct Same(u64);

impl Hasher for Same {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("invariant: only a u64 is hashed");
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

/// Transactions by the records they name. A transaction is at one place in
/// all its lines.
#[derive(Clone, Default)]
pub(super) struct Line {
    /// Only looked up, never iterated over: that would have no fixed order.
    lines: HashMap<u64, BTreeSet<Place>, BuildHasherDefault<Same>>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::tuple;

    #[test]
    fn a_record_has_one_key() {
        let key = tuple![7u64, "a"];
        let name = super::super::Name {
            keyspace: "ks".into(),
            index: None,
            key: key.clone(),
        };
        assert_eq!(*keys(&Names::from([name])), [record_key("ks", &key)]);
    }
}
