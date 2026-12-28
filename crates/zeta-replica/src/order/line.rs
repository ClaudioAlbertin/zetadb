//! Who is in line for each record, in the order of places.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher as _, BuildHasherDefault, Hash as _, Hasher};

use foldhash::quality::FixedState;
use zeta_core::Tuple;

use super::{Names, Place};

/// What stands for each of these names in a [`Line`]. Two names may get the
/// same: then one transaction waits for another without need.
pub(super) fn keys(names: &Names) -> Vec<u64> {
    let key = |n: &super::Name| key(&n.keyspace, n.index.as_deref(), &n.key);
    names.iter().map(key).collect()
}

/// The same for one record, or for a key of an index.
pub fn key(keyspace: &str, index: Option<&str>, key: &Tuple) -> u64 {
    // Every run has to do the same (R-EXEC-3).
    let mut h = FixedState::default().build_hasher();
    keyspace.hash(&mut h);
    index.hash(&mut h);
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
    lines: HashMap<u64, Places, BuildHasherDefault<Same>>,
}

/// Those in one line, in order. Most are alone in it.
#[derive(Clone)]
struct Places {
    first: Place,
    rest: VecDeque<Place>,
}

impl Places {
    fn insert(&mut self, mut p: Place) {
        if p == self.first {
            return;
        }
        if p < self.first {
            std::mem::swap(&mut p, &mut self.first);
        }
        let at = self.rest.partition_point(|q| *q < p);
        if self.rest.get(at) != Some(&p) {
            self.rest.insert(at, p);
        }
    }

    /// Returns whether anybody is left.
    fn remove(&mut self, p: Place) -> bool {
        if p == self.first {
            let Some(next) = self.rest.pop_front() else {
                return false;
            };
            self.first = next;
        } else if let Ok(at) = self.rest.binary_search(&p) {
            self.rest.remove(at);
        }
        true
    }

    fn last(&self) -> Place {
        *self.rest.back().unwrap_or(&self.first)
    }
}

impl Line {
    pub fn join(&mut self, keys: &[u64], p: Place) {
        for k in keys {
            match self.lines.entry(*k) {
                Entry::Occupied(line) => line.into_mut().insert(p),
                Entry::Vacant(line) => {
                    let rest = VecDeque::new();
                    line.insert(Places { first: p, rest });
                }
            }
        }
    }

    /// Returns who is first on any of these now.
    pub fn leave(&mut self, keys: &[u64], p: Place) -> Vec<Place> {
        let mut first = Vec::new();
        for k in keys {
            let Entry::Occupied(mut line) = self.lines.entry(*k) else {
                continue;
            };
            if line.get_mut().remove(p) {
                first.push(line.get().first);
            } else {
                line.remove();
            }
        }
        first
    }

    pub fn any_before(&self, keys: &[u64], p: Place) -> bool {
        let mut lines = keys.iter().filter_map(|k| self.lines.get(k));
        lines.any(|line| line.first < p)
    }

    pub fn any_from(&self, keys: &[u64], p: Place) -> bool {
        let mut lines = keys.iter().filter_map(|k| self.lines.get(k));
        lines.any(|line| line.last() >= p)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::tuple;

    #[test]
    fn what_is_named_has_one_key() {
        let k = tuple![7u64, "a"];
        let name = |keyspace: &str, index: Option<&str>| super::super::Name {
            keyspace: keyspace.into(),
            index: index.map(Into::into),
            key: k.clone(),
        };
        let all = [name("a", None), name("a", Some("b")), name("ab", None)];
        let all = keys(&Names::from(all));
        let each = [
            key("a", None, &k),
            key("a", Some("b"), &k),
            key("ab", None, &k),
        ];
        assert_eq!(all, each);
        assert!(each[0] != each[1] && each[1] != each[2] && each[0] != each[2]);
    }

    /// Whoever comes in whatever order, those in line are in that of their
    /// places.
    #[test]
    fn a_line_is_in_order() {
        let place = |ts| Place { ts, group: 0 };
        // Every order of four, each twice in it.
        for n in 0..256usize {
            let come: Vec<u64> = (0..4).map(|i| (n >> (2 * i)) as u64 % 4).collect();
            for leave in [0, 1, 2, 3] {
                let mut line = Line::default();
                let mut model = std::collections::BTreeSet::new();
                for ts in &come {
                    line.join(&[1, 1], place(*ts));
                    model.insert(*ts);
                }
                for ts in [leave, (leave + 1) % 4, (leave + 3) % 4, (leave + 2) % 4] {
                    line.leave(&[1], place(ts));
                    model.remove(&ts);
                    for p in 0..5 {
                        let before = model.first().is_some_and(|f| *f < p);
                        let from = model.last().is_some_and(|l| *l >= p);
                        assert_eq!(line.any_before(&[1], place(p)), before);
                        assert_eq!(line.any_from(&[1], place(p)), from);
                    }
                }
                assert!(line.lines.is_empty());
            }
        }
    }
}
