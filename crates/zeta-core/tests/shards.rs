//! A shard passes from one group to another (R-PART-8, `zeta_core::db::shard`):
//! what the engine of one node does, whose replicas are not equally far.

use std::sync::Arc;

use zeta_core::catalog::KeyspaceDef;
use zeta_core::lsm::Lsm;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

const KS: &str = "k";
const ID: u32 = layout::FIRST_SHARD;

fn at(ms: u64) -> u64 {
    hlc::from_millis(ms) + 1
}

/// The groups 1 to 3 of a node, ordered.
struct Node {
    vfs: Arc<SimVfs>,
    store: Arc<Lsm>,
    dbs: Vec<Db>,
}

fn load(vfs: &Arc<SimVfs>) -> (Arc<Lsm>, Vec<Db>) {
    let store = Arc::new(Lsm::open(vfs.clone(), "db", DbOptions::default()).unwrap());
    let open = |g| Db::open_group(store.clone(), g).unwrap();
    let dbs = (1..=3).map(open).collect();
    (store, dbs)
}

impl Node {
    /// Group 1 has the shard, with a record written at 100 ms.
    fn new() -> Node {
        let vfs = Arc::new(SimVfs::new());
        let (store, dbs) = load(&vfs);
        for db in &dbs {
            db.begin_order(Some(1)).unwrap();
        }
        let n = Node { vfs, store, dbs };
        let def = KeyspaceDef::new(ID, 1, KS, &[IndexDef::new("u", true)], true);
        let i = CatalogInstall {
            after: 0,
            version: 1,
            defs: vec![def],
        };
        n.db(1).install_catalog_at(&i, Some(2)).unwrap();
        n.db(1).register_session_at(ID, 9, Some(3)).unwrap();
        n.put(1, at(100), 1, None, Some(1));
        n.settle(1, 150, 4);
        n
    }

    fn db(&self, g: usize) -> &Db {
        &self.dbs[g - 1]
    }

    fn put(&self, g: usize, ts: u64, pk: u64, ttl_ms: Option<u64>, seq: Option<u64>) {
        let op = WriteOp::Put {
            keyspace: KS.into(),
            pk: tuple![pk],
            value: ts.to_be_bytes().to_vec(),
            keys: Some(vec![IndexKey {
                index: "u".into(),
                key: tuple![pk],
            }]),
            cond: None,
            ttl_ms,
        };
        let job = Job {
            ts,
            txn: Arc::new(Txn {
                conditions: Vec::new(),
                ops: vec![op],
            }),
            keys: [].into(),
            unheld: false,
            todo: Todo::Run(seq.map(|seq| origin(seq).into())),
        };
        let did = self.db(g).run_batch(vec![job]).unwrap();
        assert!(matches!(did[..], [Did::Ran(TxnOutcome::Committed(_))]));
    }

    fn settle(&self, g: usize, ms: u64, index: u64) {
        self.db(g).settle(at(ms), Some(index)).unwrap();
    }

    /// The timestamp of a record's version as of `ms`.
    fn get(&self, g: usize, ms: u64, pk: u64) -> Result<Option<u64>> {
        let r = self.db(g).at(at(ms))?.get(KS, &tuple![pk])?;
        Ok(r.map(|r| u64::from_be_bytes(r.value[..].try_into().unwrap())))
    }

    fn flush(&self) {
        self.store.freeze(0);
        while self.store.background_work().unwrap() {}
    }

    /// Everything is durable, and the process starts again.
    fn reopen(mut self) -> Node {
        self.flush();
        self.dbs.clear();
        drop(self.store);
        let (store, dbs) = load(&self.vfs);
        (self.store, self.dbs) = (store, dbs);
        self
    }

    fn check(&self, g: usize) {
        self.db(g).check_expiries().unwrap();
        self.db(g).check_changes().unwrap();
    }

    /// Group `g` goes on from its state on another node.
    fn copy(&self, g: usize, from: &Node) -> std::result::Result<(), Claim> {
        self.flush();
        let index = from.db(g).pin_snapshot(u64::MAX).unwrap();
        let mut s = self.db(g).begin_snapshot_stage(index, 1).unwrap();
        let mut after: Option<(Vec<u8>, u64)> = None;
        loop {
            let last = after.as_ref().map(|(k, ts)| (k.as_slice(), *ts));
            let c = from.db(g).snapshot_chunk(index, last, 200).unwrap();
            let c = c.expect("it is pinned");
            self.db(g)
                .append_snapshot_chunk(&mut s, &c.data, c.done)
                .unwrap();
            if let Some(b) = s.blocked() {
                return Err(b);
            }
            if c.done {
                break;
            }
            after = c.last;
        }
        assert!(self.db(g).can_install(&s).unwrap());
        assert!(self.db(g).install_snapshot_stage(s).unwrap().is_none());
        assert!(self.db(g).whole());
        Ok(())
    }
}

fn origin(seq: u64) -> Origin {
    Origin {
        shard: ID,
        session: 9,
        seq,
    }
}

// spec: R-PART-8, R-API-6, R-API-9, R-STOR-4
#[test]
fn a_shard_passes_to_another_group_with_all_that_is_in_it() {
    let n = Node::new();
    // It expires after the first group last looked, and before the other takes
    // it over.
    n.put(1, at(160), 2, Some(50), None);
    n.settle(1, 200, 5);
    assert!(n.db(1).give_at(ID, 2, 1, Some(6)).unwrap());
    let gone = n.get(1, 150, 1);
    assert!(matches!(gone, Err(Error::KeyspaceNotFound(_))), "{gone:?}");
    // It has none to give now.
    assert!(!n.db(1).give_at(ID, 3, 2, Some(7)).unwrap());

    n.settle(2, 300, 2);
    assert_eq!(n.db(2).claim(ID, 1).unwrap(), Claim::Mine);
    assert_eq!(n.db(2).take_at(ID, 1, Some(3)).unwrap(), Taken::Done);
    // Once more in the log changes nothing.
    assert_eq!(n.db(2).take_at(ID, 1, Some(4)).unwrap(), Taken::Done);
    let check = |n: &Node| {
        assert_eq!(n.get(2, 150, 1).unwrap(), Some(at(100)));
        assert_eq!(n.get(2, 99, 1).unwrap(), None);
        assert_eq!(n.get(2, 170, 2).unwrap(), Some(at(160)));
        assert_eq!(n.get(2, 300, 2).unwrap(), None);
        assert!(matches!(n.db(2).replied(origin(1)).unwrap(), Some(Ok(_))));
        n.check(1);
        n.check(2);
    };
    check(&n);
    n.put(2, at(310), 1, None, Some(2));
    n.settle(2, 320, 5);
    assert_eq!(n.get(2, 320, 1).unwrap(), Some(at(310)));
    let n = n.reopen();
    assert!((1..=3).all(|g| n.db(g).whole()));
    check(&n);
    assert!(n.db(1).catalog().by_name.is_empty());

    // And back.
    assert!(n.db(2).give_at(ID, 1, 2, Some(6)).unwrap());
    n.settle(1, 400, 7);
    assert_eq!(n.db(1).take_at(ID, 2, Some(8)).unwrap(), Taken::Done);
    let n = n.reopen();
    assert_eq!(n.get(1, 400, 1).unwrap(), Some(at(310)));
    assert_eq!(n.get(1, 200, 1).unwrap(), Some(at(100)));
    assert!(n.db(1).catalog().given.is_empty());
}

// spec: R-PART-8, R-REPL-3
#[test]
fn a_replica_that_is_ahead_waits_for_the_one_that_gives() {
    let n = Node::new();
    for g in [2, 3] {
        n.settle(g, 300, 2);
    }
    // The shard went from 1 to 2 to 3, but here none of them has got there.
    assert_eq!(n.db(3).take_at(ID, 2, Some(3)).unwrap(), Taken::Wait);
    n.db(1).give_at(ID, 2, 1, Some(5)).unwrap();
    assert_eq!(n.db(3).take_at(ID, 2, Some(3)).unwrap(), Taken::Wait);
    assert_eq!(n.db(2).take_at(ID, 1, Some(3)).unwrap(), Taken::Done);
    assert_eq!(n.db(3).take_at(ID, 2, Some(3)).unwrap(), Taken::Wait);
    assert_eq!(n.db(3).applied_index(), 2);
    n.db(2).give_at(ID, 3, 2, Some(4)).unwrap();
    assert_eq!(n.db(3).take_at(ID, 2, Some(3)).unwrap(), Taken::Done);
    assert_eq!(n.get(3, 300, 1).unwrap(), Some(at(100)));
}

/// Where the shard went from group 1 to 2, and then was written to.
fn moved() -> Node {
    let n = Node::new();
    n.db(1).give_at(ID, 2, 1, Some(5)).unwrap();
    n.settle(2, 300, 2);
    n.db(2).take_at(ID, 1, Some(3)).unwrap();
    n.put(2, at(310), 1, None, None);
    n.settle(2, 320, 4);
    n
}

// spec: R-PART-8, R-REPL-3
#[test]
fn a_snapshot_does_not_take_a_shard_from_one_that_still_needs_it() {
    let (all, n) = (moved(), Node::new());
    assert_eq!(n.copy(2, &all), Err(Claim::Wait));
    assert_eq!(n.get(1, 150, 1).unwrap(), Some(at(100)));
    // It is not to be waited for once it needs a snapshot itself.
    n.db(1).give_up();
    assert!(n.get(1, 150, 1).is_err());
    n.copy(2, &all).unwrap();
    assert_eq!(n.get(2, 320, 1).unwrap(), Some(at(310)));
    // Now it can only go on from one after it gave the shard.
    assert!(!n.db(1).go_on().unwrap());
    assert_eq!(n.copy(1, &Node::new()), Err(Claim::Newer));
    let n = n.reopen();
    assert!(!n.db(1).whole());
    assert_eq!(n.copy(1, &Node::new()), Err(Claim::Newer));
    n.copy(1, &all).unwrap();
    assert_eq!(n.get(2, 320, 1).unwrap(), Some(at(310)));
    n.check(1);
    n.check(2);
    // One that only began to fetch one goes on as it was.
    n.db(2).give_up();
    assert!(n.db(2).go_on().unwrap());
    assert_eq!(n.get(2, 320, 1).unwrap(), Some(at(310)));
}

// spec: R-PART-8, R-REPL-3
#[test]
fn a_replica_that_finds_a_shard_gone_goes_on_from_a_snapshot() {
    let (all, n) = (moved(), Node::new());
    n.settle(2, 300, 2);
    // Group 1 went on from a snapshot without the shard, and what it had of it
    // is gone.
    n.copy(1, &all).unwrap();
    assert_eq!(n.db(2).take_at(ID, 1, Some(3)).unwrap(), Taken::Lost);
    assert!(!n.db(2).whole());
    assert_eq!(n.db(2).resolved_ts().unwrap(), 0);
    n.copy(2, &all).unwrap();
    assert_eq!(n.get(2, 150, 1), Err(Error::SnapshotExpired));
    assert_eq!(n.get(2, 320, 1).unwrap(), Some(at(310)));
    n.check(2);
}

// spec: R-PART-8
#[test]
fn a_snapshot_is_dropped_if_a_shard_changes_hands_meanwhile() {
    let (all, n) = (moved(), Node::new());
    n.flush();
    let mut s = n.db(1).begin_snapshot_stage(5, 1).unwrap();
    let c = all.db(1).pin_snapshot(u64::MAX).unwrap();
    let c = all.db(1).snapshot_chunk(c, None, usize::MAX).unwrap();
    let c = c.unwrap();
    n.db(1)
        .append_snapshot_chunk(&mut s, &c.data, c.done)
        .unwrap();
    assert!(n.db(1).can_install(&s).unwrap());
    n.db(1).give_up();
    n.copy(2, &all).unwrap();
    assert!(n.db(1).can_install(&s).is_err());
    drop(s);
    n.copy(1, &all).unwrap();
    assert_eq!(n.get(2, 320, 1).unwrap(), Some(at(310)));
}

// spec: R-PART-8
#[test]
fn the_directory_follows_a_shard_and_keeps_its_indexes() {
    let vfs = Arc::new(SimVfs::new());
    let store = Arc::new(Lsm::open(vfs, "db", DbOptions::default()).unwrap());
    let open = |g| Db::open_group(store.clone(), g).unwrap();
    let (meta, a, b) = (open(0), open(1), open(2));
    a.begin_order(None).unwrap();
    b.begin_order(None).unwrap();
    let install = |db: &Db| {
        if let Some(i) = db.catalog_behind(&meta.directory()).unwrap() {
            db.install_catalog_at(&i, None).unwrap();
        }
    };
    let def = meta.define_keyspace_at(KS, &[], true, 3, None).unwrap();
    assert_eq!((def.group, def.term), (1, 0));
    install(&a);
    install(&b);
    a.give_at(def.id, 2, 1, None).unwrap();
    // An index comes while neither has it.
    meta.define_index_at(KS, &IndexDef::new("i", false), None)
        .unwrap();
    install(&a);
    install(&b);
    assert!(a.catalog().by_name.is_empty());
    assert_eq!(b.take_at(def.id, 1, None).unwrap(), Taken::Done);
    assert!(a.unheard_moves(&meta.directory()).is_empty());
    let moved = b.unheard_moves(&meta.directory());
    assert_eq!(moved.len(), 1);
    let (id, term) = (moved[0].id, moved[0].term);
    meta.move_shard_at(id, 2, term, None).unwrap();
    // What was sent twice, or late.
    meta.move_shard_at(id, 1, 0, None).unwrap();
    assert_eq!(meta.locate(KS).unwrap(), 2);
    assert!(b.unheard_moves(&meta.directory()).is_empty());
    install(&a);
    install(&b);
    assert!(a.catalog().by_name.is_empty());
    let cat = b.catalog();
    let has = cat.get(KS).unwrap();
    assert_eq!((has.group, has.term, has.indexes.len()), (2, 1, 1));

    // The next group hears that it has the shard, with one more index, before
    // it has applied that. It does not say that it is up to date.
    b.give_at(def.id, 1, 2, None).unwrap();
    meta.define_index_at(KS, &IndexDef::new("j", false), None)
        .unwrap();
    meta.move_shard_at(id, 1, 2, None).unwrap();
    install(&a);
    assert!(a.catalog_version() < meta.directory().version);
    assert_eq!(a.take_at(def.id, 2, None).unwrap(), Taken::Done);
    install(&a);
    assert_eq!(a.catalog_version(), meta.directory().version);
    assert_eq!(a.catalog().get(KS).unwrap().indexes.len(), 2);
}
