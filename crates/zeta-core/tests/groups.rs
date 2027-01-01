//! Several groups sharing one storage engine (R-STOR-5, step M2 of
//! proposals/multi-raft.md): each keeps its own catalog, versions,
//! sessions and applied index, and keyspaces whose keys lie between those of
//! others. It recovers apart, and a snapshot of one replaces that group's keys
//! and nothing else.

mod common;

use common::*;
use std::ops::Bound;
use std::sync::Arc;
use zeta_core::lsm::Lsm;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

fn engine(vfs: &SimVfs) -> Arc<Lsm> {
    let opts = DbOptions {
        // Small memtables, so that freezes and flushes happen often.
        memtable_bytes: 16 << 10,
        ..DbOptions::default()
    };
    Arc::new(Lsm::open(Arc::new(vfs.clone()), "state", opts).unwrap())
}

/// Apply `n` random writes and transactions at log indexes from `*at`.
fn churn(rng: &mut SimRng, db: &Db, model: &mut Model, n: usize, at: &mut u64) {
    for _ in 0..n {
        *at += 1;
        if rng.chance(1, 4) {
            let t = txn(rng);
            let a = db.write_txn_at(&t, Some(*at)).unwrap();
            let b = model.apply_txn(&t);
            assert!(same_txn(&a, &b));
        } else {
            let ops: Vec<WriteOp> = (0..rng.range(1, 4)).map(|_| write_op(rng)).collect();
            for (g, op) in db.write_batch_at(&ops, Some(*at)).unwrap().iter().zip(&ops) {
                assert!(same(g, &model.apply(op)));
            }
        }
    }
}

/// Make everything written so far durable, as the engine's owner does.
fn flush(store: &Lsm) {
    store.freeze(store.durable_tag() + 1);
    while store.frozen() > 0 {
        store.background_work().unwrap();
    }
}

/// Create the schema in a group, in an order of its own, so that the same
/// keyspace names get different ids in different groups.
fn setup_shuffled(rng: &mut SimRng, db: &Db, model: &mut Model) {
    let mut schema = schema();
    for i in (1..schema.len()).rev() {
        schema.swap(i, rng.below(i + 1));
    }
    for (name, indexes) in schema {
        db.create_keyspace(name, &indexes).unwrap();
        model.create_keyspace(name, &indexes).unwrap();
    }
}

// spec: R-STOR-5, R-PART-1
#[test]
fn groups_share_an_engine_and_recover_apart() {
    for seed in seeds(20) {
        let mut rng = SimRng::new(seed);
        let ctx = format!("seed {seed}");
        let vfs = SimVfs::new();
        let store = engine(&vfs);
        let ids = [1u32, 2, 7];
        let dbs: Vec<Db> = ids
            .iter()
            .map(|r| Db::open_group(store.clone(), *r).unwrap())
            .collect();
        let mut models: Vec<Model> = ids.iter().map(|_| Model::new()).collect();
        let mut at = vec![0u64; ids.len()];
        for (db, m) in dbs.iter().zip(models.iter_mut()) {
            setup_shuffled(&mut rng, db, m);
        }
        for _ in 0..30 {
            let i = rng.below(ids.len());
            churn(&mut rng, &dbs[i], &mut models[i], 10, &mut at[i]);
            if rng.chance(1, 4) {
                flush(&store);
            }
        }
        for (i, db) in dbs.iter().enumerate() {
            assert_same_state(db, &models[i], &format!("{ctx}, group {}", ids[i]));
            assert_eq!(db.applied_index(), at[i], "{ctx}");
            for def in db.catalog().by_name.values() {
                assert_eq!(def.group, ids[i], "{ctx}: a keyspace's group");
            }
        }
        flush(&store);
        drop(dbs);
        drop(store);
        let store = engine(&vfs);
        for (i, r) in ids.iter().enumerate() {
            let db = Db::open_group(store.clone(), *r).unwrap();
            assert_same_state(&db, &models[i], &format!("{ctx}, group {r} reopened"));
            assert_eq!(db.applied_index(), at[i], "{ctx}");
        }
    }
}

/// A shared engine's memtable is frozen by its owner, never by a group.
// spec: R-STOR-5
#[test]
fn a_group_never_freezes_the_shared_engine() {
    let vfs = SimVfs::new();
    let store = engine(&vfs);
    let db = Db::open_group(store.clone(), 1).unwrap();
    let mut model = Model::new();
    let mut rng = SimRng::new(1);
    setup(&db, &mut model);
    let mut at = 0;
    churn(&mut rng, &db, &mut model, 200, &mut at);
    assert!(store.active_bytes() > store.memtable_bytes());
    assert_eq!(store.frozen(), 0);
    assert!(db.checkpoint().is_err());
}

// spec: R-HA-1, R-STOR-5
#[test]
fn a_group_snapshot_replaces_that_group_alone() {
    for seed in seeds(20) {
        let mut rng = SimRng::new(seed);
        let ctx = format!("seed {seed}");
        // The sender holds group 1 beside group 3.
        let src_vfs = SimVfs::new();
        let src_store = engine(&src_vfs);
        let src = Db::open_group(src_store.clone(), 1).unwrap();
        let src3 = Db::open_group(src_store.clone(), 3).unwrap();
        let (mut m1, mut m3) = (Model::new(), Model::new());
        // What the receiver holds may be older than the sender's. Or some of it
        // is newer: a replica of an ordered group may run more than the one it
        // gets a snapshot from. It is replaced all the same.
        src.stamp_next(1 << 40);
        let newer = rng.chance(1, 2);
        setup_shuffled(&mut rng, &src, &mut m1);
        setup_shuffled(&mut rng, &src3, &mut m3);
        // A keyspace that only one of them has, or neither.
        let only = |db: &Db, model: &mut Model, name: &str| {
            db.create_keyspace(name, &[]).unwrap();
            model.create_keyspace(name, &[]).unwrap();
            let op = WriteOp::Put {
                keyspace: name.into(),
                pk: tuple![1u64],
                value: vec![1],
                keys: None,
                cond: None,
                ttl_ms: None,
            };
            assert!(same(&db.write(op.clone()), &model.apply(&op)));
            db.catalog().get(name).unwrap().id
        };
        let added = rng.chance(1, 2);
        if added {
            only(&src, &mut m1, "added");
        }
        let (mut at1, mut at3) = (0, 0);
        churn(&mut rng, &src, &mut m1, 120, &mut at1);
        churn(&mut rng, &src3, &mut m3, 40, &mut at3);
        // The receiver holds a stale group 1 beside groups 0 and 2.
        let vfs = SimVfs::new();
        let store = engine(&vfs);
        let dst = Db::open_group(store.clone(), 1).unwrap();
        let others = [
            Db::open_group(store.clone(), 0).unwrap(),
            Db::open_group(store.clone(), 2).unwrap(),
        ];
        let mut stale = Model::new();
        let mut om = [Model::new(), Model::new()];
        let mut oat = [0u64; 2];
        if newer {
            dst.stamp_next(1 << 41);
        }
        setup_shuffled(&mut rng, &dst, &mut stale);
        let gone = rng.chance(1, 2).then(|| {
            only(&dst, &mut stale, "gone");
            only(&dst, &mut stale, "gone too")
        });
        let mut sat = 0;
        // A replica that has applied nothing answers no read.
        let n = rng.range(1, 80) as usize;
        churn(&mut rng, &dst, &mut stale, n, &mut sat);
        for (i, db) in others.iter().enumerate() {
            setup_shuffled(&mut rng, db, &mut om[i]);
            churn(&mut rng, db, &mut om[i], 60, &mut oat[i]);
        }
        // Fetch group 1 in chunks of random sizes, while the sender writes
        // on.
        let index = src.pin_snapshot(0).unwrap();
        assert_eq!(index, at1);
        let pinned = m1.clone();
        let mut stage = dst.begin_snapshot_stage(index, 4).unwrap();
        let mut after: Option<(Vec<u8>, u64)> = None;
        let mut chunks = 0;
        loop {
            let max = rng.range(1, 300) as usize;
            let c = src
                .snapshot_chunk(index, after.as_ref().map(|a| (&a.0[..], a.1)), max)
                .unwrap()
                .expect("still pinned");
            dst.append_snapshot_chunk(&mut stage, &c.data, c.done)
                .unwrap();
            chunks += 1;
            if rng.chance(1, 3) {
                churn(&mut rng, &src, &mut m1, 3, &mut at1);
            }
            if c.done {
                break;
            }
            after = c.last;
        }
        assert!(chunks > 2, "{ctx}: cut into chunks");
        // Installing over keys still in a memtable hands the stage back.
        let stage = dst
            .install_snapshot_stage(stage)
            .unwrap()
            .expect("installed over unflushed keys");
        assert_same_state(&dst, &stale, &format!("{ctx}: refused install"));
        // Again, after a flush.
        flush(&store);
        assert!(dst.install_snapshot_stage(stage).unwrap().is_none());
        src.unpin_snapshot();
        assert_same_state(&dst, &pinned, &format!("{ctx}: installed group"));
        assert_eq!(dst.applied_index(), index, "{ctx}");
        assert_eq!(dst.last_snapshot().unwrap(), Some((index, 4)), "{ctx}");
        let get = |name: &str| dst.get(name, &tuple![1u64]);
        match added {
            true => assert!(get("added").unwrap().is_some(), "{ctx}"),
            false => assert!(get("added").is_err(), "{ctx}"),
        }
        assert!(get("gone").is_err(), "{ctx}");
        dst.check_expiries().unwrap();
        if let Some(id) = gone {
            let (lo, hi) = layout::span(id);
            let (lo, hi) = (Bound::Included(&lo[..]), Bound::Excluded(&hi[..]));
            let mut left = 0;
            let count = |_: &[u8], _: &[u8]| {
                left += 1;
                Ok(true)
            };
            store.read().scan(lo, hi, false, count).unwrap();
            assert_eq!(left, 0, "{ctx}: nothing is left of it");
        }
        for (i, db) in others.iter().enumerate() {
            assert_same_state(db, &om[i], &format!("{ctx}: neighbour {i}"));
        }
        // Every group goes on from its own state, and recovers it. The
        // install's deletions tie with the versions they hide (E-0125): they
        // must still win once compactions merge them.
        let mut m = pinned;
        let mut at = index;
        for _ in 0..6 {
            churn(&mut rng, &dst, &mut m, 5, &mut at);
            flush(&store);
            while store.background_work().unwrap() {}
        }
        assert_same_state(&dst, &m, &format!("{ctx}: compacted"));
        for (i, db) in others.iter().enumerate() {
            churn(&mut rng, db, &mut om[i], 10, &mut oat[i]);
        }
        flush(&store);
        drop((dst, others));
        drop(store);
        let store = engine(&vfs);
        let dst = Db::open_group(store.clone(), 1).unwrap();
        assert_same_state(&dst, &m, &format!("{ctx}: reopened"));
        assert_eq!(dst.applied_index(), at, "{ctx}");
        for (i, r) in [0u32, 2].iter().enumerate() {
            let db = Db::open_group(store.clone(), *r).unwrap();
            assert_same_state(&db, &om[i], &format!("{ctx}: neighbour {r} reopened"));
        }
    }
}

/// The deletions of a group's old keys are worked out when its snapshot
/// begins to arrive, so a group that writes meanwhile must not install it:
/// what it wrote would survive under the new state.
// spec: R-HA-1, R-STOR-5
#[test]
fn a_group_that_writes_during_its_snapshot_does_not_install_it() {
    let mut rng = SimRng::new(7);
    let src_store = engine(&SimVfs::new());
    let src = Db::open_group(src_store, 1).unwrap();
    let mut m = Model::new();
    setup(&src, &mut m);
    let mut at = 0;
    churn(&mut rng, &src, &mut m, 50, &mut at);
    let index = src.pin_snapshot(0).unwrap();
    let c = src
        .snapshot_chunk(index, None, usize::MAX)
        .unwrap()
        .unwrap();
    assert!(c.done);
    let store = engine(&SimVfs::new());
    let dst = Db::open_group(store.clone(), 1).unwrap();
    let mut stale = Model::new();
    setup(&dst, &mut stale);
    let mut sat = 0;
    churn(&mut rng, &dst, &mut stale, 20, &mut sat);
    let mut stage = dst.begin_snapshot_stage(index, 2).unwrap();
    dst.append_snapshot_chunk(&mut stage, &c.data, true)
        .unwrap();
    churn(&mut rng, &dst, &mut stale, 1, &mut sat);
    flush(&store);
    assert!(dst.install_snapshot_stage(stage).is_err());
    assert_same_state(&dst, &stale, "refused install");
    // A stage begun now installs.
    let mut stage = dst.begin_snapshot_stage(index, 2).unwrap();
    dst.append_snapshot_chunk(&mut stage, &c.data, true)
        .unwrap();
    assert!(dst.install_snapshot_stage(stage).unwrap().is_none());
    assert_same_state(&dst, &m, "installed");
}

// spec: R-DATA-8
#[test]
fn group_ids_are_bounded() {
    let store = engine(&SimVfs::new());
    assert!(Db::open_group(store.clone(), layout::MAX_GROUPS - 1).is_ok());
    assert!(matches!(
        Db::open_group(store, layout::MAX_GROUPS),
        Err(Error::LimitExceeded(_))
    ));
}

/// A group that stays idle while another on the same engine moves its
/// clock on past the history window still reads at its own latest state,
/// a paged scan included: none of its versions were dropped. Earlier
/// timestamps of it are refused, since its newer versions sit below the
/// horizon and older ones may be gone.
// spec: R-STOR-4, R-CONS-2 (regression: the shared horizon expired an idle
// group's cursors)
#[test]
fn an_idle_group_reads_its_latest_state_past_the_horizon() {
    let mut rng = SimRng::new(11);
    let store = engine(&SimVfs::new());
    let busy = Db::open_group(store.clone(), 0).unwrap();
    let idle = Db::open_group(store.clone(), 1).unwrap();
    let (mut mb, mut mi) = (Model::new(), Model::new());
    setup(&busy, &mut mb);
    setup(&idle, &mut mi);
    let (mut ab, mut ai) = (0, 0);
    idle.stamp_next(zeta_core::hlc::from_millis(1_000));
    churn(&mut rng, &idle, &mut mi, 40, &mut ai);
    let c = idle.commit_ts();
    for i in 0..20u64 {
        busy.stamp_next(zeta_core::hlc::from_millis(1_000 + 5_000 * i));
        churn(&mut rng, &busy, &mut mb, 5, &mut ab);
        flush(&store);
        while store.background_work().unwrap() {}
    }
    assert!(store.horizon() > c, "the horizon passed the idle group");
    assert_eq!(idle.history_floor().unwrap(), c);
    assert!(matches!(idle.at(c - 1), Err(Error::SnapshotExpired)));
    let view = idle.at(c).unwrap();
    assert!(records_diff(|r| view.scan(r), &mi).is_none());
    assert_same_state(&idle, &mi, "paged scans of the idle group");
}

// spec: R-PART-6
#[test]
fn the_meta_group_places_keyspaces_and_groups_install_them() {
    let vfs = SimVfs::new();
    let store = engine(&vfs);
    let meta = Db::open_group(store.clone(), layout::META_GROUP).unwrap();
    let other = Db::open_group(store.clone(), 2).unwrap();
    let idx = [IndexDef {
        name: "by_x".into(),
        unique: false,
    }];
    // Only the meta group takes schema changes.
    assert!(
        other
            .define_keyspace_at("a", &[], true, "", 3, Some(1))
            .is_err()
    );
    // Fewest keyspaces first, lowest group on a tie, never the meta group.
    let a = meta
        .define_keyspace_at("a", &idx, true, "", 3, Some(1))
        .unwrap();
    let b = meta
        .define_keyspace_at("b", &[], false, "", 3, Some(2))
        .unwrap();
    let c = meta
        .define_keyspace_at("c", &[], true, "", 3, Some(3))
        .unwrap();
    assert_eq!([a.group, b.group, c.group], [1, 2, 1]);
    // Numbers say nothing about the group.
    let first = layout::FIRST_SHARD;
    assert_eq!([a.id, b.id, c.id], [first, first + 1, first + 2]);
    // Idempotent for the same definition, refused for another.
    assert_eq!(
        meta.define_keyspace_at("b", &[], false, "", 3, Some(4))
            .unwrap(),
        b
    );
    assert!(matches!(
        meta.define_keyspace_at("b", &idx, false, "", 3, Some(5)),
        Err(Error::AlreadyExists(_))
    ));
    let dir = meta.directory();
    assert_eq!(dir.version, 3);
    assert_eq!(dir.locate("b").unwrap(), 2);
    // The meta group holds none of them itself, and never lags.
    assert!(meta.catalog().by_name.is_empty());
    assert_eq!(meta.catalog_version(), 3);
    assert!(meta.catalog_behind(&dir).unwrap().is_none());

    // Group 2 is behind until it installs what is its own.
    let i = other.catalog_behind(&dir).unwrap().unwrap();
    assert_eq!(
        (i.after, i.version, i.defs.clone()),
        (0, 3, vec![b.clone()])
    );
    // A definition of another group is refused.
    let wrong = CatalogInstall {
        defs: vec![a.clone()],
        ..i.clone()
    };
    assert!(other.install_catalog_at(&wrong, Some(1)).is_err());
    other.install_catalog_at(&i, Some(1)).unwrap();
    assert_eq!(other.catalog().get("b").unwrap().as_ref(), &b);
    assert!(other.catalog_behind(&dir).unwrap().is_none());
    let mut model = Model::new();
    model.create_keyspace("b", &[]).unwrap();
    let put = WriteOp::Put {
        keyspace: "b".into(),
        pk: zeta_core::tuple::Tuple(vec![zeta_core::tuple::Component::I64(1)]),
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    assert!(same(
        &other
            .write_batch_at(std::slice::from_ref(&put), Some(2))
            .unwrap()[0],
        &model.apply(&put)
    ));

    // An index added later reaches group 2 as a new version.
    let b2 = meta.define_index_at("b", &idx[0], Some(6)).unwrap();
    assert_eq!(b2.indexes.len(), 1);
    let dir = meta.directory();
    let i2 = other.catalog_behind(&dir).unwrap().unwrap();
    assert_eq!(
        (i2.after, i2.version, i2.defs.clone()),
        (1, 4, vec![b2.clone()])
    );
    other.install_catalog_at(&i2, Some(3)).unwrap();
    // An install computed before another applied changes nothing: here
    // the first one again, which would take the index away.
    other.install_catalog_at(&i, Some(4)).unwrap();
    assert_eq!(other.catalog().get("b").unwrap().as_ref(), &b2);
    assert_eq!(other.catalog_installs(), 2);
    // Nor does one that names the right count but carries an older
    // definition, as a leader whose directory lags would send.
    let stale = CatalogInstall {
        after: 2,
        ..i.clone()
    };
    other.install_catalog_at(&stale, Some(5)).unwrap();
    assert_eq!(other.catalog().get("b").unwrap().as_ref(), &b2);
    assert!(other.catalog_behind(&dir).unwrap().is_none());

    // Both survive a restart, the directory and the versions with them.
    flush(&store);
    drop((meta, other));
    let store = engine(&vfs);
    let meta = Db::open_group(store.clone(), layout::META_GROUP).unwrap();
    let other = Db::open_group(store.clone(), 2).unwrap();
    assert_eq!(meta.directory().version, 4);
    assert_eq!(meta.directory().locate("a").unwrap(), 1);
    assert_eq!(other.catalog_version(), 4);
    assert_eq!(other.catalog_installs(), 3);
    assert_eq!(other.catalog().get("b").unwrap().as_ref(), &b2);
    assert!(other.catalog_behind(&meta.directory()).unwrap().is_none());
}
