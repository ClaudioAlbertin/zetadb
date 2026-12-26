//! An ordered map from byte strings: an adaptive radix tree, the
//! memtable's index.
//!
//! A search takes one byte of the key per node, so it reads a node per
//! level and then one leaf, where a B-tree compares keys at every level.
//! A node exists only where keys differ, and holds the position of the
//! byte that tells them apart. The bytes before it are not looked at on
//! the way down: the leaf at the end has the whole key, and comparing with
//! it once settles whether the search was right.
//!
//! Nothing is ever removed, which keeps this short: a memtable is freed as
//! a whole. Nodes and leaves live in pools and refer to each other by
//! index, so there is no `unsafe` code.

use std::ops::Bound;

use bytes::Bytes;

/// Pools allocate at most this much at a time. They never move what they hold: a
/// growing `Vec` would copy tens of megabytes while a commit holds the
/// memtable's lock.
const SEGMENT: usize = 64 << 10;

/// The nodes' memory per key, at most, whatever the keys.
const NODES: usize = 56;

/// Values of one type, addressed by index.
struct Pool<T> {
    segments: Vec<Vec<T>>,
    /// Slots of nodes that grew into a larger kind, to use again.
    free: Vec<u32>,
}

impl<T> Default for Pool<T> {
    fn default() -> Pool<T> {
        Pool {
            segments: Vec::new(),
            free: Vec::new(),
        }
    }
}

impl<T> Pool<T> {
    /// A segment holds `1 << SHIFT` values.
    const SHIFT: u32 = (SEGMENT / size_of::<T>()).ilog2();
    const MASK: usize = (1 << Self::SHIFT) - 1;

    fn get(&self, i: u32) -> &T {
        &self.segments[i as usize >> Self::SHIFT][i as usize & Self::MASK]
    }

    fn get_mut(&mut self, i: u32) -> &mut T {
        &mut self.segments[i as usize >> Self::SHIFT][i as usize & Self::MASK]
    }

    fn push(&mut self, value: T) -> u32 {
        if let Some(i) = self.free.pop() {
            *self.get_mut(i) = value;
            return i;
        }
        if self.segments.last().is_none_or(|s| s.len() > Self::MASK) {
            self.segments.push(Vec::with_capacity(1 << Self::SHIFT));
        }
        let last = self.segments.len() - 1;
        let segment = &mut self.segments[last];
        segment.push(value);
        let i = (last << Self::SHIFT) + segment.len() - 1;
        assert!(i < 1 << Ref::INDEX_BITS, "a memtable's index is full");
        i as u32
    }
}

/// A leaf or a node: its kind in the top three bits, its index in that
/// kind's pool below.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Ref(u32);

enum Kind {
    None,
    Leaf(u32),
    N4(u32),
    N16(u32),
    N48(u32),
    N256(u32),
}

impl Ref {
    const INDEX_BITS: u32 = 29;
    const NONE: Ref = Ref(u32::MAX);

    fn new(tag: u32, i: u32) -> Ref {
        Ref(tag << Self::INDEX_BITS | i)
    }

    fn leaf(i: u32) -> Ref {
        Ref::new(0, i)
    }

    fn kind(self) -> Kind {
        let i = self.0 & ((1 << Self::INDEX_BITS) - 1);
        match self.0 >> Self::INDEX_BITS {
            0 => Kind::Leaf(i),
            1 => Kind::N4(i),
            2 => Kind::N16(i),
            3 => Kind::N48(i),
            4 => Kind::N256(i),
            _ => Kind::None,
        }
    }
}

impl Default for Ref {
    fn default() -> Ref {
        Ref::NONE
    }
}

struct Leaf<V> {
    key: Bytes,
    value: V,
}

/// What every node has. All keys below a node share their first `depth`
/// bytes, and the byte after those picks the child.
#[derive(Clone, Copy)]
struct Head {
    depth: u32,
    /// Some leaf below the node, for the bytes its keys share. It stays
    /// right, since nothing is removed.
    any: u32,
    /// The leaf whose key ends here, before all the children in order.
    here: Ref,
}

impl Head {
    /// Where `key` goes from here, given the node's children.
    fn step(&self, key: &[u8], child: impl FnOnce(u8) -> Ref) -> Ref {
        match key.get(self.depth as usize) {
            Some(b) => child(*b),
            None if key.len() == self.depth as usize => self.here,
            None => Ref::NONE,
        }
    }
}

/// A node of up to `N` children, in order of their bytes.
struct Small<const N: usize> {
    head: Head,
    len: u8,
    bytes: [u8; N],
    children: [Ref; N],
}

impl<const N: usize> Small<N> {
    fn new(head: Head) -> Small<N> {
        Small {
            head,
            len: 0,
            bytes: [0; N],
            children: [Ref::NONE; N],
        }
    }

    fn slot(&self, b: u8) -> Option<usize> {
        // All of them, without a branch each, so that it compiles to one
        // vector comparison.
        let mut hits = 0u32;
        for (i, x) in self.bytes.iter().enumerate() {
            hits |= u32::from(*x == b) << i;
        }
        hits &= (1 << self.len) - 1;
        (hits != 0).then(|| hits.trailing_zeros() as usize)
    }

    fn child(&self, b: u8) -> Ref {
        self.slot(b).map_or(Ref::NONE, |i| self.children[i])
    }

    fn entries(&self) -> impl DoubleEndedIterator<Item = (u8, Ref)> {
        let n = self.len as usize;
        let bytes = self.bytes[..n].iter().copied();
        bytes.zip(self.children[..n].iter().copied())
    }

    /// Add a child; `false` if the node is full.
    fn add(&mut self, b: u8, child: Ref) -> bool {
        let n = self.len as usize;
        if n == N {
            return false;
        }
        let i = self.bytes[..n].partition_point(|x| *x < b);
        self.bytes.copy_within(i..n, i + 1);
        self.children.copy_within(i..n, i + 1);
        self.bytes[i] = b;
        self.children[i] = child;
        self.len += 1;
        true
    }
}

/// A node of up to 48 children, in the order they came.
struct N48 {
    head: Head,
    len: u8,
    /// For each byte, its child's slot plus one, or zero.
    slots: [u8; 256],
    children: [Ref; 48],
}

impl N48 {
    fn child(&self, b: u8) -> Ref {
        match self.slots[b as usize] {
            0 => Ref::NONE,
            s => self.children[s as usize - 1],
        }
    }

    fn add(&mut self, b: u8, child: Ref) -> bool {
        if self.len == 48 {
            return false;
        }
        self.children[self.len as usize] = child;
        self.len += 1;
        self.slots[b as usize] = self.len;
        true
    }
}

struct N256 {
    head: Head,
    children: [Ref; 256],
}

/// What the map holds per key, made of the `T`s written to it.
pub trait Value<T> {
    fn first(value: T) -> Self;
    fn add(&mut self, value: T);
}

/// The map. `V` is the memtable's versions of a key.
pub struct Tree<V> {
    root: Ref,
    leaves: Pool<Leaf<V>>,
    n4: Pool<Small<4>>,
    n16: Pool<Small<16>>,
    n48: Pool<N48>,
    n256: Pool<N256>,
}

impl<V> Default for Tree<V> {
    fn default() -> Tree<V> {
        Tree {
            root: Ref::NONE,
            leaves: Pool::default(),
            n4: Pool::default(),
            n16: Pool::default(),
            n48: Pool::default(),
            n256: Pool::default(),
        }
    }
}

/// How many bytes `a` and `b` share at the start.
fn common(a: &[u8], b: &[u8]) -> usize {
    let words = a.as_chunks::<8>().0.iter().zip(b.as_chunks::<8>().0);
    let n = 8 * words.take_while(|(x, y)| x == y).count();
    let rest = a[n..].iter().zip(&b[n..]);
    n + rest.take_while(|(x, y)| x == y).count()
}

impl<V> Tree<V> {
    /// Memory per key, at most: its leaf and its share of the nodes.
    pub const PER_KEY: usize = size_of::<Leaf<V>>() + NODES;

    /// A node's head, and the child `key` goes to. `None` for a leaf.
    fn step(&self, at: Ref, key: &[u8]) -> Option<(&Head, Ref)> {
        Some(match at.kind() {
            Kind::None | Kind::Leaf(_) => return None,
            Kind::N4(i) => {
                let n = self.n4.get(i);
                (&n.head, n.head.step(key, |b| n.child(b)))
            }
            Kind::N16(i) => {
                let n = self.n16.get(i);
                (&n.head, n.head.step(key, |b| n.child(b)))
            }
            Kind::N48(i) => {
                let n = self.n48.get(i);
                (&n.head, n.head.step(key, |b| n.child(b)))
            }
            Kind::N256(i) => {
                let n = self.n256.get(i);
                (&n.head, n.head.step(key, |b| n.children[b as usize]))
            }
        })
    }

    pub fn get(&self, key: &[u8]) -> Option<&V> {
        let mut at = self.root;
        while let Some((_, next)) = self.step(at, key) {
            at = next;
        }
        let Kind::Leaf(i) = at.kind() else {
            return None;
        };
        let leaf = self.leaves.get(i);
        (leaf.key == key).then_some(&leaf.value)
    }

    /// A leaf that shares as many leading bytes with `key` as any does, or
    /// `None` if the tree is empty.
    ///
    /// Say the best leaf shares `m` bytes. At a node less deep than `m`,
    /// `key` has the same byte as that leaf, so the search stays above it.
    /// The first node at least that deep (or leaf) has only keys that
    /// share those `m` bytes below it, so any of them will do.
    fn nearest(&self, key: &[u8]) -> Option<u32> {
        let mut at = self.root;
        let mut any = None;
        while let Some((head, next)) = self.step(at, key) {
            any = Some(head.any);
            at = next;
        }
        match at.kind() {
            Kind::Leaf(i) => Some(i),
            _ => any,
        }
    }

    /// Add `value` to what `key` holds, or make it the first there.
    pub fn upsert<T>(&mut self, key: Bytes, value: T)
    where
        V: Value<T>,
    {
        let Some(near) = self.nearest(&key) else {
            self.root = Ref::leaf(self.leaves.push(Leaf {
                key,
                value: V::first(value),
            }));
            return;
        };
        let leaf = self.leaves.get_mut(near);
        let depth = common(&leaf.key, &key);
        if depth == key.len() && depth == leaf.key.len() {
            leaf.value.add(value);
            return;
        }
        // Where the two keys part, `None` for the one that ends there.
        let (old, new) = (leaf.key.get(depth).copied(), key.get(depth).copied());

        // The first leaf or node at least as deep as that. `near` is below
        // it, and so are only keys that share `depth` bytes with `key`.
        let mut parent = None;
        let mut at = self.root;
        let mut found = false;
        while let Some((head, next)) = self.step(at, &key) {
            let d = head.depth as usize;
            if d >= depth {
                found = d == depth;
                break;
            }
            parent = Some((at, key[d]));
            at = next;
        }

        let leaf = Ref::leaf(self.leaves.push(Leaf {
            key,
            value: V::first(value),
        }));
        let top = if found {
            // Its keys already part here: one more way to go.
            self.add(at, new, leaf)
        } else {
            let head = Head {
                // Invariant: keys are at most 64 KiB (MAX_KEY_BYTES) and
                // a few prefix bytes long.
                depth: u32::try_from(depth).expect("a key shorter than 4 GiB"),
                any: near,
                here: Ref::NONE,
            };
            let node = Ref::new(1, self.n4.push(Small::new(head)));
            self.add(node, old, at);
            self.add(node, new, leaf)
        };
        if top != at {
            match parent {
                None => self.root = top,
                Some((p, b)) => *self.child_mut(p, b) = top,
            }
        }
    }

    /// The slot of a child that exists.
    fn child_mut(&mut self, at: Ref, b: u8) -> &mut Ref {
        // Invariant: the caller has just come down this way.
        let missing = "a child on the path of a search";
        match at.kind() {
            Kind::None | Kind::Leaf(_) => unreachable!("only nodes have children"),
            Kind::N4(i) => {
                let n = self.n4.get_mut(i);
                let s = n.slot(b).expect(missing);
                &mut n.children[s]
            }
            Kind::N16(i) => {
                let n = self.n16.get_mut(i);
                let s = n.slot(b).expect(missing);
                &mut n.children[s]
            }
            Kind::N48(i) => {
                let n = self.n48.get_mut(i);
                let s = n.slots[b as usize].checked_sub(1).expect(missing);
                &mut n.children[s as usize]
            }
            Kind::N256(i) => &mut self.n256.get_mut(i).children[b as usize],
        }
    }

    /// Add `child` to a node that has none at `b`; without `b` it is the
    /// leaf whose key ends there. Returns the node, which is another one
    /// if this one was full.
    fn add(&mut self, at: Ref, b: Option<u8>, child: Ref) -> Ref {
        let Some(b) = b else {
            let head = match at.kind() {
                Kind::None | Kind::Leaf(_) => unreachable!("only nodes have a head"),
                Kind::N4(i) => &mut self.n4.get_mut(i).head,
                Kind::N16(i) => &mut self.n16.get_mut(i).head,
                Kind::N48(i) => &mut self.n48.get_mut(i).head,
                Kind::N256(i) => &mut self.n256.get_mut(i).head,
            };
            assert!(head.here == Ref::NONE, "two leaves with the same key");
            head.here = child;
            return at;
        };
        match at.kind() {
            Kind::None | Kind::Leaf(_) => unreachable!("only nodes have children"),
            Kind::N4(i) => {
                let n = self.n4.get_mut(i);
                if n.add(b, child) {
                    return at;
                }
                let mut big = Small::<16>::new(n.head);
                for (b, c) in n.entries() {
                    big.add(b, c);
                }
                big.add(b, child);
                self.n4.free.push(i);
                Ref::new(2, self.n16.push(big))
            }
            Kind::N16(i) => {
                let n = self.n16.get_mut(i);
                if n.add(b, child) {
                    return at;
                }
                let mut big = N48 {
                    head: n.head,
                    len: 0,
                    slots: [0; 256],
                    children: [Ref::NONE; 48],
                };
                for (b, c) in n.entries() {
                    big.add(b, c);
                }
                big.add(b, child);
                self.n16.free.push(i);
                Ref::new(3, self.n48.push(big))
            }
            Kind::N48(i) => {
                let n = self.n48.get_mut(i);
                if n.add(b, child) {
                    return at;
                }
                let mut big = N256 {
                    head: n.head,
                    children: std::array::from_fn(|b| n.child(b as u8)),
                };
                big.children[b as usize] = child;
                self.n48.free.push(i);
                Ref::new(4, self.n256.push(big))
            }
            Kind::N256(i) => {
                self.n256.get_mut(i).children[b as usize] = child;
                at
            }
        }
    }

    /// The entries within the bounds, in order or in reverse.
    pub fn range<'a>(
        &'a self,
        lo: Bound<&'a [u8]>,
        hi: Bound<&'a [u8]>,
        reverse: bool,
    ) -> Range<'a, V> {
        let (from, to) = if reverse { (hi, lo) } else { (lo, hi) };
        let mut range = Range {
            tree: self,
            path: Vec::new(),
            to,
            reverse,
        };
        match from {
            Bound::Unbounded => range.enter(self.root),
            Bound::Included(key) => range.seek(key, true),
            Bound::Excluded(key) => range.seek(key, false),
        }
        range
    }

    /// The first entry of a node at place `place` or after it (before it,
    /// in reverse). Place 0 is the leaf whose key ends at the node, and
    /// place `b + 1` the child at byte `b`.
    fn entry(&self, at: Ref, place: i32, reverse: bool) -> Option<(i32, Ref)> {
        fn small<const N: usize>(n: &Small<N>, place: i32, reverse: bool) -> Option<(i32, Ref)> {
            let mut all = n.entries().map(|(b, c)| (i32::from(b) + 1, c));
            if reverse {
                all.rfind(|(p, _)| *p <= place)
            } else {
                all.find(|(p, _)| *p >= place)
            }
        }
        fn large(place: i32, reverse: bool, child: impl Fn(u8) -> Ref) -> Option<(i32, Ref)> {
            let entry = |b: u8| Some((i32::from(b) + 1, child(b))).filter(|e| e.1 != Ref::NONE);
            if reverse {
                (0..place).rev().find_map(|b| entry(b as u8))
            } else {
                (place.max(1) - 1..256).find_map(|b| entry(b as u8))
            }
        }
        let (head, child) = match at.kind() {
            Kind::None | Kind::Leaf(_) => return None,
            Kind::N4(i) => {
                let n = self.n4.get(i);
                (&n.head, small(n, place, reverse))
            }
            Kind::N16(i) => {
                let n = self.n16.get(i);
                (&n.head, small(n, place, reverse))
            }
            Kind::N48(i) => {
                let n = self.n48.get(i);
                (&n.head, large(place, reverse, |b| n.child(b)))
            }
            Kind::N256(i) => {
                let n = self.n256.get(i);
                (&n.head, large(place, reverse, |b| n.children[b as usize]))
            }
        };
        let here = Some((0, head.here)).filter(|e| e.1 != Ref::NONE);
        if reverse {
            child.or(here.filter(|_| place >= 0))
        } else {
            here.filter(|_| place <= 0).or(child)
        }
    }

    /// The memory its pools hold.
    #[cfg(test)]
    fn memory(&self) -> usize {
        fn of<T>(p: &Pool<T>) -> usize {
            let n: usize = p.segments.iter().map(Vec::len).sum();
            n * size_of::<T>() + p.free.capacity() * 4
        }
        of(&self.leaves) + of(&self.n4) + of(&self.n16) + of(&self.n48) + of(&self.n256)
    }
}

/// An iterator over a [`Tree`].
pub struct Range<'a, V> {
    tree: &'a Tree<V>,
    /// From the root down: a node and the place in it to go on from, or a
    /// leaf to return next. No longer than a key has bytes, plus one.
    path: Vec<(Ref, i32)>,
    /// Where it ends.
    to: Bound<&'a [u8]>,
    reverse: bool,
}

impl<V> Range<'_, V> {
    /// Return everything below `at` next.
    fn enter(&mut self, at: Ref) {
        self.path.push((at, if self.reverse { 256 } else { 0 }));
    }

    /// The place after `place`, the way this goes.
    fn after(&self, place: i32) -> i32 {
        if self.reverse { place - 1 } else { place + 1 }
    }

    /// Start at `key`, or right after it unless `inclusive`.
    fn seek(&mut self, key: &[u8], inclusive: bool) {
        let tree = self.tree;
        let Some(near) = tree.nearest(key) else {
            return;
        };
        let near = &tree.leaves.get(near).key;
        let depth = common(near, key);
        let (old, new) = (near.get(depth), key.get(depth));
        let mut at = tree.root;
        while let Some((head, next)) = tree.step(at, key) {
            let d = head.depth as usize;
            if d == depth {
                // No key goes the way of `key` from here, but one may end
                // here as it does.
                let place = match new {
                    Some(b) => i32::from(*b) + 1,
                    None if inclusive => 0,
                    None => self.after(0),
                };
                self.path.push((at, place));
                return;
            }
            if d > depth {
                break;
            }
            // Later: what follows the child that `key` goes to.
            self.path.push((at, self.after(i32::from(key[d]) + 1)));
            at = next;
        }
        // The keys below `at` part from `key` at the same byte, so they
        // are all on one side of it.
        let within = match old.cmp(&new) {
            std::cmp::Ordering::Equal => inclusive,
            std::cmp::Ordering::Less => self.reverse,
            std::cmp::Ordering::Greater => !self.reverse,
        };
        if within {
            self.enter(at);
        }
    }

    fn past_end(&self, key: &[u8]) -> bool {
        match (self.to, self.reverse) {
            (Bound::Unbounded, _) => false,
            (Bound::Included(to), false) => key > to,
            (Bound::Excluded(to), false) => key >= to,
            (Bound::Included(to), true) => key < to,
            (Bound::Excluded(to), true) => key <= to,
        }
    }
}

impl<'a, V> Iterator for Range<'a, V> {
    type Item = (&'a Bytes, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (at, place) = *self.path.last()?;
            if let Kind::Leaf(i) = at.kind() {
                let leaf = self.tree.leaves.get(i);
                self.path.pop();
                if self.past_end(&leaf.key) {
                    self.path.clear();
                    return None;
                }
                return Some((&leaf.key, &leaf.value));
            }
            match self.tree.entry(at, place, self.reverse) {
                None => {
                    self.path.pop();
                }
                Some((place, child)) => {
                    let next = self.after(place);
                    if let Some(top) = self.path.last_mut() {
                        top.1 = next;
                    }
                    self.enter(child);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::rng::SimRng;

    impl Value<u64> for u64 {
        fn first(value: u64) -> u64 {
            value
        }

        fn add(&mut self, value: u64) {
            *self = value;
        }
    }

    fn insert(t: &mut Tree<u64>, k: &[u8], v: u64) {
        t.upsert(Bytes::copy_from_slice(k), v);
    }

    /// Everything the tree answers about `probes` is what a `BTreeMap` of
    /// the same entries answers.
    fn check(t: &Tree<u64>, model: &BTreeMap<Vec<u8>, u64>, probes: &[Vec<u8>], what: &str) {
        for k in probes {
            assert_eq!(t.get(k), model.get(k), "{what}: get {k:?}");
        }
        for w in probes.windows(2) {
            let (lo, hi) = (w[0].as_slice().min(&w[1]), w[0].as_slice().max(&w[1]));
            let mut all = vec![
                (Bound::Included(lo), Bound::Included(hi)),
                (Bound::Included(lo), Bound::Excluded(hi)),
                (Bound::Excluded(lo), Bound::Included(hi)),
                (Bound::Unbounded, Bound::Excluded(hi)),
                (Bound::Excluded(lo), Bound::Unbounded),
            ];
            if lo != hi {
                all.push((Bound::Excluded(lo), Bound::Excluded(hi)));
                // Bounds that no key lies within, which a `BTreeMap` refuses.
                let none = (Bound::Included(hi), Bound::Included(lo));
                assert!(t.range(none.0, none.1, false).next().is_none(), "{what}");
                assert!(t.range(none.0, none.1, true).next().is_none(), "{what}");
            }
            let none = Bound::Excluded(lo);
            assert!(t.range(none, none, false).next().is_none(), "{what}");
            assert!(t.range(none, none, true).next().is_none(), "{what}");
            for (lo, hi) in all {
                let want: Vec<_> = model.range::<[u8], _>((lo, hi)).collect();
                let got = |reverse| {
                    let r = t.range(lo, hi, reverse);
                    r.map(|(k, v)| (k.to_vec(), *v)).collect::<Vec<_>>()
                };
                let mut want: Vec<_> = want.into_iter().map(|(k, v)| (k.clone(), *v)).collect();
                assert_eq!(got(false), want, "{what}: {lo:?} to {hi:?}");
                want.reverse();
                assert_eq!(got(true), want, "{what}: {hi:?} back to {lo:?}");
            }
        }
    }

    /// Random keys over alphabets of every size, so that nodes of every
    /// kind occur and many keys are prefixes of others.
    // spec: R-DATA-5, R-DATA-6 (keys order as their bytes)
    #[test]
    fn agrees_with_a_btreemap() {
        for seed in 0..60 {
            let mut rng = SimRng::new(seed);
            let letters = [1, 2, 4, 5, 16, 17, 48, 49, 200, 256][seed as usize % 10];
            let longest = [2, 4, 12, 40][seed as usize / 10 % 4];
            let mut key = || {
                let n = rng.range(0, longest + 1);
                // Spread over all bytes, zero and 255 among them.
                let letter = |x: u64| (x * 255 / (letters - 1).max(1)) as u8;
                (0..n).map(|_| letter(rng.range(0, letters))).collect()
            };
            let mut t = Tree::default();
            let mut model = BTreeMap::new();
            check(&t, &model, &[vec![], vec![0]], "empty");
            for i in 0..1500 {
                let k: Vec<u8> = key();
                insert(&mut t, &k, i);
                model.insert(k, i);
                if i < 4 || i % 500 == 499 {
                    let probes: Vec<_> = (0..40).map(|_| key()).collect();
                    check(&t, &model, &probes, &format!("seed {seed}, {i} writes"));
                }
            }
        }
    }

    /// One node through all its kinds, its children coming in any order,
    /// with and without a key that ends at it.
    #[test]
    fn a_node_grows_through_every_kind() {
        for (ends, order) in [(false, 1), (true, 1), (false, 255), (true, 255), (true, 91)] {
            let mut t = Tree::default();
            let mut model = BTreeMap::new();
            if ends {
                insert(&mut t, b"node", 1000);
                model.insert(b"node".to_vec(), 1000);
            }
            for i in 0..256u64 {
                let k = [b"node", &[(i * order % 256) as u8][..], b"tail"].concat();
                insert(&mut t, &k, i);
                model.insert(k.clone(), i);
                let probes = [b"node".to_vec(), k, b"nodf".to_vec(), b"no".to_vec()];
                check(&t, &model, &probes, &format!("{} children", i + 1));
            }
            assert_eq!(
                t.range(Bound::Unbounded, Bound::Unbounded, false).count(),
                model.len()
            );
            let kinds = [t.n4.free.len(), t.n16.free.len(), t.n48.free.len()];
            assert_eq!(kinds, [1, 1, 1], "each smaller node is free again");
        }
    }

    /// Keys that are each a prefix of the next make the deepest tree.
    #[test]
    fn a_chain_of_prefixes() {
        let long = vec![7u8; 3000];
        for down in [false, true] {
            let mut t = Tree::default();
            for i in 0..=long.len() {
                let n = if down { long.len() - i } else { i };
                insert(&mut t, &long[..n], n as u64);
            }
            for n in 0..=long.len() {
                assert_eq!(t.get(&long[..n]), Some(&(n as u64)));
            }
            let lo = Bound::Excluded(&long[..10]);
            let got: Vec<u64> = t
                .range(lo, Bound::Unbounded, true)
                .map(|(_, v)| *v)
                .collect();
            assert_eq!(got, (11..=3000).rev().collect::<Vec<_>>());
        }
    }

    /// The memtable counts on [`NODES`]. Trees whose nodes have just grown
    /// into a larger kind are the worst.
    #[test]
    fn nodes_take_a_bounded_amount_per_key() {
        for fanout in [2u64, 3, 4, 5, 6, 16, 17, 18, 48, 49, 50, 256] {
            let mut t = Tree::default();
            let n = 40_000;
            for i in 0..n {
                let mut k = [0u8; 16];
                let mut x = i;
                for b in k.iter_mut().rev() {
                    *b = (x % fanout) as u8;
                    x /= fanout;
                }
                insert(&mut t, &k, i);
            }
            let nodes = t.memory() - n as usize * size_of::<Leaf<u64>>();
            let each = nodes / n as usize;
            assert!(each <= NODES, "{each} bytes a key at fanout {fanout}");
        }
    }
}
