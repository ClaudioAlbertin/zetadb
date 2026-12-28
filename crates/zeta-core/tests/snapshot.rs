//! Snapshots sent in chunks (ARCHITECTURE §3.3, E-0077): the state a
//! sender pins is what the receiver installs, however it is cut up and
//! whatever the sender writes meanwhile; malformed or reordered chunks are
//! refused without harm; and a snapshot abandoned or cut short by a crash
//! leaves nothing behind.

mod common;

use common::*;
use std::sync::Arc;
use zeta_core::db::SnapshotChunk;
use zeta_core::model::Model;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

fn open() -> (SimVfs, Db) {
    let vfs = SimVfs::new();
    let db = Db::open(Arc::new(vfs.clone()), "state", DbOptions::default()).unwrap();
    (vfs, db)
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

// spec: R-HA-1, R-VER-1
#[test]
fn a_pinned_state_arrives_whole_in_any_chunks() {
    for seed in seeds(40) {
        let mut rng = SimRng::new(seed);
        let ctx = format!("seed {seed}");
        let (_, src) = open();
        let mut model = Model::new();
        setup(&src, &mut model);
        let mut at = 0;
        churn(&mut rng, &src, &mut model, 150, &mut at);
        // The sender holds a snapshot marker of its own, which the
        // receiver's must replace.
        let (i, data) = src.export_snapshot().unwrap();
        src.import_snapshot(&data, i, 3).unwrap();
        assert_eq!(src.last_snapshot().unwrap(), Some((i, 3)));
        let index = src.pin_snapshot(0).unwrap();
        assert_eq!(index, at);
        let pinned = model.clone();
        // A later request for an older index reuses the pinned state.
        assert_eq!(src.pin_snapshot(index - 1).unwrap(), index);

        // The receiver holds other data, which the snapshot replaces.
        let (dst_vfs, dst) = open();
        let mut other = Model::new();
        setup(&dst, &mut other);
        churn(&mut rng, &dst, &mut other, 20, &mut 0);

        let mut stage = dst.begin_snapshot_stage(index, 7).unwrap();
        let mut chunks = 0;
        loop {
            // The sender keeps writing while the receiver fetches.
            churn(&mut rng, &src, &mut model, 3, &mut at);
            let max = rng.range(1, 400) as usize;
            let c = src
                .snapshot_chunk(index, stage.after(), max)
                .unwrap()
                .expect("still pinned");
            dst.append_snapshot_chunk(&mut stage, &c.data, c.done)
                .unwrap();
            chunks += 1;
            if c.done {
                break;
            }
        }
        assert!(chunks > 1, "{ctx}: cut into chunks");
        dst.install_snapshot_stage(stage).unwrap();
        assert_eq!(dst.applied_index(), index, "{ctx}");
        assert_eq!(dst.last_snapshot().unwrap(), Some((index, 7)), "{ctx}");
        assert_same_state(&dst, &pinned, &ctx);
        // And durably: it survives a reopen.
        drop(dst);
        let dst = Db::open(Arc::new(dst_vfs), "state", DbOptions::default()).unwrap();
        assert_same_state(&dst, &pinned, &format!("{ctx}, reopened"));
        // The sender still answers for its live state, and releases the
        // pinned one on request.
        assert_same_state(&src, &model, &ctx);
        src.unpin_snapshot();
        assert_eq!(src.snapshot_chunk(index, None, 100).unwrap(), None);
    }
}

// spec: R-HA-1
#[test]
fn malformed_or_reordered_chunks_are_refused() {
    let mut rng = SimRng::new(1);
    let (_, src) = open();
    let mut model = Model::new();
    setup(&src, &mut model);
    churn(&mut rng, &src, &mut model, 50, &mut 0);
    let index = src.pin_snapshot(0).unwrap();
    let first = src.snapshot_chunk(index, None, 200).unwrap().unwrap();
    let next = |c: &SnapshotChunk| {
        let after = c.last.as_ref().map(|l| (&l.0[..], l.1));
        src.snapshot_chunk(index, after, 200).unwrap().unwrap()
    };
    let second = next(&first);
    let third = next(&second);
    // Even a zero budget yields an entry, so a fetch always progresses.
    let tiny = src.snapshot_chunk(index, None, 0).unwrap().unwrap();
    assert!(!tiny.data.is_empty() && !tiny.done);
    let (_, dst) = open();
    let mut stage = dst.begin_snapshot_stage(index, 1).unwrap();
    // The data of a shard that the snapshot has not named.
    assert!(matches!(
        dst.append_snapshot_chunk(&mut stage, &third.data, false),
        Err(Error::Corruption(_))
    ));
    assert_eq!(stage.after(), None);
    // The third chunk before the second: out of order.
    for c in [&first, &third] {
        dst.append_snapshot_chunk(&mut stage, &c.data, false)
            .unwrap();
    }
    let after = stage.after().map(|a| (a.0.to_vec(), a.1));
    assert!(matches!(
        dst.append_snapshot_chunk(&mut stage, &second.data, false),
        Err(Error::Corruption(_))
    ));
    assert_eq!(
        stage.after(),
        after.as_ref().map(|a| (&a.0[..], a.1)),
        "a refused chunk changes nothing"
    );
    // Truncated data.
    let mut stage = dst.begin_snapshot_stage(index, 1).unwrap();
    assert!(matches!(
        dst.append_snapshot_chunk(&mut stage, &first.data[..first.data.len() - 1], false),
        Err(Error::Corruption(_))
    ));
    assert_eq!(stage.bytes(), 0, "a refused chunk leaves nothing");
    // An incomplete snapshot cannot be installed.
    dst.append_snapshot_chunk(&mut stage, &first.data, false)
        .unwrap();
    assert!(dst.install_snapshot_stage(stage).is_err());
}

/// Run files a receiver holds.
fn runs(vfs: &SimVfs) -> usize {
    use zeta_core::vfs::Vfs;
    vfs.list()
        .unwrap()
        .iter()
        .filter(|n| n.ends_with(".run"))
        .count()
}

// spec: R-HA-1, R-STOR-1
#[test]
fn an_abandoned_or_interrupted_snapshot_leaves_nothing() {
    let mut rng = SimRng::new(2);
    let (_, src) = open();
    let mut model = Model::new();
    setup(&src, &mut model);
    churn(&mut rng, &src, &mut model, 200, &mut 0);
    let index = src.pin_snapshot(0).unwrap();
    let (dst_vfs, dst) = open();
    setup(&dst, &mut Model::new());
    dst.checkpoint().unwrap();
    let before = runs(&dst_vfs);

    // Abandoned part way: its runs go with it.
    let mut stage = dst.begin_snapshot_stage(index, 1).unwrap();
    let mut after: Option<(Vec<u8>, u64)> = None;
    for _ in 0..3 {
        let c = src
            .snapshot_chunk(index, after.as_ref().map(|a| (&a.0[..], a.1)), 200)
            .unwrap()
            .unwrap();
        assert!(!c.done);
        dst.append_snapshot_chunk(&mut stage, &c.data, c.done)
            .unwrap();
        after = c.last;
    }
    assert!(runs(&dst_vfs) > before, "chunks were written as runs");
    drop(stage);
    assert_eq!(runs(&dst_vfs), before);

    // Cut short by a crash: reopening removes what was written, and the
    // snapshot is not installed.
    let mut stage = dst.begin_snapshot_stage(index, 1).unwrap();
    let c = src.snapshot_chunk(index, None, 200).unwrap().unwrap();
    dst.append_snapshot_chunk(&mut stage, &c.data, false)
        .unwrap();
    std::mem::forget(stage);
    assert!(runs(&dst_vfs) > before);
    drop(dst);
    let dst = Db::open(Arc::new(dst_vfs.clone()), "state", DbOptions::default()).unwrap();
    assert_eq!(runs(&dst_vfs), before);
    assert_eq!(dst.last_snapshot().unwrap(), None);
    assert_ne!(dst.applied_index(), index);
}
