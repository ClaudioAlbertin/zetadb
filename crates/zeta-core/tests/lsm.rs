//! Model-based test of the log-structured engine (E-0042): random commits,
//! aborted commits, freezes, background work, snapshot installs and
//! crashes, checked against an in-memory map. Each commit's timestamp is
//! its tag, and reads at past timestamps are checked against the map's
//! history (MVCC).
//!
//! After a crash the engine must hold exactly the state as of its durable
//! tag; the test then continues from there, as Raft would by replaying.
//! `ZETA_SEED=n` reproduces a run; `ZETA_TEST_SCALE=k` runs k times as many
//! seeds.

mod common;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use common::CountingVfs;
use zeta_core::layout::{FIRST_SHARD, record_key};
use zeta_core::lsm::{Lsm, LsmOptions, ReadView};
use zeta_core::record::StoredRecord;
use zeta_core::rng::SimRng;
use zeta_core::vfs::{SimVfs, Vfs};
use zeta_core::{Error, Result};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// The key under which each commit records its tag, as `Db` records the
/// applied index.
const TAG_KEY: &[u8] = b"\xfftag";

fn seeds(n: u64) -> Vec<u64> {
    let scale: u64 = std::env::var("ZETA_TEST_SCALE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    match std::env::var("ZETA_SEED").ok().and_then(|s| s.parse().ok()) {
        Some(s) => vec![s],
        None => {
            let base: u64 = std::env::var("ZETA_SEED_BASE")
                .map_or(0, |s| s.parse().expect("ZETA_SEED_BASE is a seed number"));
            (base..base + n * scale).collect()
        }
    }
}

fn options(rng: &mut SimRng) -> LsmOptions {
    LsmOptions {
        memtable_bytes: rng.range(512, 16 << 10) as usize,
        max_frozen: rng.range(1, 4) as usize,
        size_ratio: rng.range(2, 5),
        // From none at all to everything, through constant eviction.
        cache_bytes: *rng.choose(&[0, 16 << 10, 256 << 10, 64 << 20]),
        min_blob_bytes: *rng.choose(&[64, 512, usize::MAX]),
        ..LsmOptions::default()
    }
}

fn key(rng: &mut SimRng) -> Vec<u8> {
    // A small key space, so keys are overwritten and deleted often.
    let n = rng.range(0, 300);
    let mut k = format!("k{n:04}").into_bytes();
    if rng.chance(1, 10) {
        let n = rng.range(1, 40) as usize;
        k.extend(rng.bytes(n));
    }
    k
}

/// Mostly small values; a quarter just past the blob threshold, so that
/// neighbours share a scan's span of their blob file; a few larger than
/// a span.
fn value(rng: &mut SimRng) -> Vec<u8> {
    let len = if rng.chance(1, 50) {
        rng.range(4096, 40_000)
    } else if rng.chance(1, 4) {
        rng.range(500, 1500)
    } else {
        rng.range(0, 200)
    };
    rng.bytes(len as usize)
}

fn bound(rng: &mut SimRng) -> Bound<Vec<u8>> {
    match rng.range(0, 3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(key(rng)),
        _ => Bound::Excluded(key(rng)),
    }
}

fn as_ref(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    b.as_ref().map(|v| v.as_slice())
}

fn check_view(ctx: &str, view: &ReadView, model: &Model, rng: &mut SimRng) {
    for _ in 0..5 {
        let k = key(rng);
        assert_eq!(
            view.get(&k).unwrap(),
            model.get(&k).cloned(),
            "{ctx}: get {k:?}"
        );
    }
    let (lo, hi) = (bound(rng), bound(rng));
    let reverse = rng.chance(1, 2);
    let limit = rng.range(1, 400) as usize;
    let mut got = Vec::new();
    view.scan(as_ref(&lo), as_ref(&hi), reverse, |k, v| {
        got.push((k.to_vec(), v.to_vec()));
        Ok(got.len() < limit)
    })
    .unwrap();
    let empty = match (&lo, &hi) {
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => {
            a >= b
        }
        _ => false,
    };
    let range = model.range::<[u8], _>(if empty {
        (Bound::Excluded(&[0u8][..]), Bound::Included(&[0u8][..]))
    } else {
        (as_ref(&lo), as_ref(&hi))
    });
    let want: Vec<_> = if reverse {
        range
            .rev()
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    } else {
        range
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    };
    assert_eq!(
        got, want,
        "{ctx}: scan {lo:?}..{hi:?} reverse={reverse} limit={limit}"
    );
}

fn full(view: &ReadView) -> Model {
    let mut m = Model::new();
    view.scan(Bound::Unbounded, Bound::Unbounded, false, |k, v| {
        m.insert(k.to_vec(), v.to_vec());
        Ok(true)
    })
    .unwrap();
    m
}

fn run(seed: u64) {
    let mut rng = SimRng::new(seed);
    let mut vfs = SimVfs::new();
    let opts = options(&mut rng);
    let ctx = |step: usize| format!("seed {seed} step {step} ({opts:?})");
    let mut lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
    let mut model = Model::new();
    let mut tag = 0u64;
    // The model as of each tag the engine might come back at after a crash.
    let mut at_tag: BTreeMap<u64, Model> = BTreeMap::from([(0, Model::new())]);
    // Open read views, with the model they must keep seeing.
    let mut views: Vec<(ReadView, Model)> = Vec::new();
    // The model after each commit, by timestamp, from `known` on: reads at
    // timestamps from there and from the horizon on must match it. A
    // snapshot install or a crash starts it again.
    let mut history: BTreeMap<u64, Model> = BTreeMap::from([(0, Model::new())]);
    let mut known = 0u64;
    let (mut crashes, mut faults, mut work, mut past) = (0, 0, 0, 0);
    for step in 0..3000 {
        let mut crash = false;
        match rng.range(0, 100) {
            0..60 => {
                let n = rng.range(1, 12);
                let abort = rng.chance(1, 20);
                let mut next = model.clone();
                // As Db does: backpressure first, so an error means nothing
                // was written.
                lsm.make_room().unwrap();
                let r: Result<()> = lsm.write_at(tag + 1, |w| {
                    for _ in 0..n {
                        let k = key(&mut rng);
                        if rng.chance(1, 3) {
                            w.remove(&k)?;
                            next.remove(&k);
                        } else {
                            let v = value(&mut rng);
                            w.insert(&k, &v)?;
                            next.insert(k.clone(), v);
                        }
                        // Reads see the commit's own writes.
                        assert_eq!(w.get(&k).unwrap(), next.get(&k).cloned());
                    }
                    if abort {
                        return Err(Error::InvalidArgument("abort".into()));
                    }
                    let t = (tag + 1).to_be_bytes();
                    w.insert(TAG_KEY, &t)?;
                    next.insert(TAG_KEY.to_vec(), t.to_vec());
                    Ok(())
                });
                if abort {
                    assert!(r.is_err());
                } else {
                    r.unwrap();
                    tag += 1;
                    model = next;
                    history.insert(tag, model.clone());
                    if lsm.active_bytes() >= lsm.memtable_bytes() {
                        lsm.freeze(tag);
                        at_tag.insert(tag, model.clone());
                    }
                }
            }
            60..65 => {
                // A checkpoint, as Store::checkpoint does it.
                if lsm.frozen() == 0 {
                    lsm.freeze(tag);
                    at_tag.insert(tag, model.clone());
                }
            }
            65..80 => {
                if rng.chance(1, 4) {
                    // Keep a little history: most keys then have a few
                    // versions, some past the horizon.
                    lsm.set_horizon(tag.saturating_sub(rng.range(0, 40)));
                    let h = lsm.horizon();
                    // The newest model at or below the horizon is still
                    // needed; older ones are not.
                    let keep = *history.range(..=h).next_back().map_or(&0, |(t, _)| t);
                    history.retain(|t, _| *t >= keep);
                }
                if lsm.background_work().unwrap() {
                    work += 1;
                }
            }
            80..84 => check_view(&ctx(step), &lsm.read(), &model, &mut rng),
            84..88 => {
                // A read at a past timestamp.
                let ts = rng.range(0, tag + 1);
                let floor = lsm.horizon();
                match lsm.read_at(ts) {
                    None => assert!(ts < floor, "{}: read at {ts} refused", ctx(step)),
                    Some(view) => {
                        assert!(ts >= floor, "{}: read at {ts} below {floor}", ctx(step));
                        if ts >= known
                            && let Some((_, m)) = history.range(..=ts).next_back()
                        {
                            past += 1;
                            let c = format!("{} (at {ts})", ctx(step));
                            check_view(&c, &view, m, &mut rng);
                            if rng.chance(1, 8) {
                                assert_eq!(&full(&view), m, "{c}: full state");
                            }
                        }
                    }
                }
            }
            88..92 => {
                if views.len() < 4 {
                    views.push((lsm.read(), model.clone()));
                }
            }
            92..95 => {
                if let Some(i) = (!views.is_empty()).then(|| rng.below(views.len())) {
                    let (view, m) = views.swap_remove(i);
                    check_view(&format!("{} (old view)", ctx(step)), &view, &m, &mut rng);
                    assert_eq!(full(&view), m, "{}: old view", ctx(step));
                }
            }
            95..97 => {
                // Install a snapshot: a fresh state at a new tag.
                tag += 1;
                let next = snapshot(&mut rng, tag);
                lsm.replace_all(tag, |w| fill(w, &next)).unwrap();
                assert_eq!(lsm.durable_tag(), tag);
                model = next;
                at_tag.insert(tag, model.clone());
                // Nothing older is left: the state reads the same at any
                // timestamp, and only from here on is it the history.
                history = BTreeMap::from([(tag, model.clone())]);
                known = tag;
            }
            97..99 => {
                // An I/O failure part way through durable work, then the
                // crash that follows a storage error.
                faults += 1;
                // For good, or once, so that what cleans up succeeds.
                if rng.chance(1, 2) {
                    vfs.arm_failure_all(rng.range(0, 15));
                } else {
                    vfs.arm_one_failure(rng.range(0, 60));
                }
                if rng.chance(1, 3) {
                    tag += 1;
                    let next = snapshot(&mut rng, tag);
                    // The new state may be durable even if the call failed
                    // (say, removing the old manifest failed).
                    at_tag.insert(tag, next.clone());
                    let _ = lsm.replace_all(tag, |w| fill(w, &next));
                } else {
                    if lsm.frozen() == 0 {
                        lsm.freeze(tag);
                        at_tag.insert(tag, model.clone());
                    }
                    for _ in 0..rng.range(1, 4) {
                        if lsm.background_work().is_err() {
                            break;
                        }
                    }
                }
                crash = true;
            }
            _ => crash = true,
        }
        if crash {
            // Come back at the durable tag, exactly. A failed operation may
            // have made a newer state durable without reporting it.
            crashes += 1;
            let before = lsm.durable_tag();
            views.clear();
            drop(lsm);
            // Of the machine, or of the process alone.
            if rng.chance(2, 3) {
                vfs = vfs.crash(&mut rng);
            }
            vfs.clear_failures();
            lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone())
                .unwrap_or_else(|e| panic!("{}: reopen: {e}", ctx(step)));
            let after = lsm.durable_tag();
            assert!(
                after >= before,
                "{}: durable tag {before} -> {after}",
                ctx(step)
            );
            let want = at_tag
                .get(&after)
                .unwrap_or_else(|| panic!("{}: no model at tag {after}", ctx(step)))
                .clone();
            assert_eq!(full(&lsm.read()), want, "{}: state after crash", ctx(step));
            model = want;
            tag = after;
            at_tag.retain(|t, _| *t <= after);
            history = BTreeMap::from([(tag, model.clone())]);
            known = tag;
        }
        if step % 500 == 0 {
            assert_eq!(full(&lsm.read()), model, "{}: full state", ctx(step));
        }
        // Backpressure holds frozen memtables to max_frozen, plus the one
        // frozen after the last write, and level 0 below the stall limit,
        // plus the flushes of one make_room.
        let (frozen, _, _) = lsm.shape();
        assert!(
            frozen <= opts.max_frozen + 1,
            "{}: {frozen} frozen",
            ctx(step)
        );
        let l0 = lsm.levels()[0].0;
        assert!(l0 <= 36 + 4, "{}: {l0} runs in level 0", ctx(step));
    }
    while lsm.background_work().unwrap() {}
    assert_eq!(full(&lsm.read()), model, "{}: final state", ctx(3000));
    assert!(seed > 0 || (crashes > 0 && faults > 0 && work > 0 && past > 0));
}

/// One operation fails and all that follow succeed, at every point of a flush
/// with the merge after it, and of an install of a new state or of a range.
/// Whether only the process restarts or the machine loses power, the engine
/// opens with what was durable or with what was about to be, and still has that
/// if the power fails right after.
// spec: R-STOR-3, R-VER-5
#[test]
fn one_failed_operation_loses_nothing() {
    let open = |vfs: &SimVfs| {
        let opts = LsmOptions {
            memtable_bytes: 1 << 12,
            ..LsmOptions::default()
        };
        Lsm::open(Arc::new(vfs.clone()), "s", opts)
    };
    // In a blob file.
    let large = |tag: u64| vec![tag as u8; 700];
    let key = |i: u64| format!("k{i:03}").into_bytes();
    for work in 0..3 {
        let mut failures = 0;
        for at in 0.. {
            let vfs = SimVfs::new();
            let lsm = open(&vfs).unwrap();
            let mut old = Model::new();
            let mut new = Model::new();
            for tag in 1..=4 {
                lsm.write(|w| (0..8).try_for_each(|i| w.insert(&key(tag * 4 + i), &large(tag))))
                    .unwrap();
                lsm.freeze(tag);
                old = std::mem::replace(&mut new, full(&lsm.read()));
                if tag < 4 || work > 0 {
                    while lsm.background_work().unwrap() {}
                    old = new.clone();
                }
            }
            vfs.arm_one_failure(at);
            let done = match work {
                0 => loop {
                    match lsm.background_work() {
                        Ok(true) => {}
                        r => break r.map(drop),
                    }
                },
                1 => {
                    new = Model::from([(b"x".to_vec(), large(9))]);
                    lsm.replace_all(5, |w| fill(w, &new))
                }
                _ => {
                    let from = key(10);
                    new.retain(|k, _| *k < from);
                    new.insert(key(11), large(9));
                    let mut sink = lsm.range_sink();
                    old.keys()
                        .filter(|k| **k >= from)
                        .try_for_each(|k| match new.get(k) {
                            Some(v) => lsm.sink_put(&mut sink, k, 9, v),
                            None => lsm.sink_delete(&mut sink, k, 9),
                        })
                        .and_then(|()| lsm.install_range(&[(&from, None)], sink))
                }
            };
            let failed = done.is_err();
            // One that removes an unused blob file may fail without harm.
            let reached = !vfs.one_failure_is_armed();
            assert!(lsm.levels().len() > 1 || failed || work > 0, "no merge");
            drop(lsm);
            vfs.clear_failures();
            let mut rng = SimRng::new(at);
            let without_power = vfs.crash(&mut rng);
            for (vfs, how) in [(without_power, "power"), (vfs, "process")] {
                let ctx = format!("work {work}, operation {at}, {how}");
                let lsm = open(&vfs).unwrap_or_else(|e| panic!("{ctx}: {e}"));
                let found = full(&lsm.read());
                assert!(found == new || failed && found == old, "{ctx}");
                drop(lsm);
                let lsm =
                    open(&vfs.crash(&mut rng)).unwrap_or_else(|e| panic!("{ctx}, twice: {e}"));
                assert!(full(&lsm.read()) == found, "{ctx}, twice");
            }
            if !reached {
                break;
            }
            failures += 1;
        }
        assert!(failures > 5, "work {work}: only {failures} failures");
    }
}

fn snapshot(rng: &mut SimRng, tag: u64) -> Model {
    let mut next = Model::new();
    for _ in 0..rng.range(0, 100) {
        next.insert(key(rng), value(rng));
    }
    next.insert(TAG_KEY.to_vec(), tag.to_be_bytes().to_vec());
    next
}

fn fill(w: &mut zeta_core::lsm::WriteView, m: &Model) -> Result<()> {
    for (k, v) in m {
        w.insert(k, v)?;
    }
    Ok(())
}

// spec: R-STOR-1, R-HA-1 (state after a crash is exactly a prefix that the
// log can complete), R-STOR-4 (reads at a timestamp from the horizon on)
#[test]
fn lsm_matches_model_through_crashes() {
    for seed in seeds(40) {
        run(seed);
    }
}

/// A key with so many versions that they span blocks: reads at each
/// timestamp see its version then, by point and by scans either way that
/// start or end at it.
// spec: R-STOR-4
#[test]
fn versions_spanning_blocks_read_at_every_timestamp() {
    use Bound::{Excluded, Included, Unbounded};
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "state", LsmOptions::default()).unwrap();
    let value = |t: u64| format!("{t:0100}").into_bytes();
    lsm.write_at(1, |w| {
        w.insert(b"a", b"a")?;
        w.insert(b"z", b"z")
    })
    .unwrap();
    // About six blocks of versions of "m", newest first.
    for t in 2..202 {
        lsm.write_at(t, |w| w.insert(b"m", &value(t))).unwrap();
    }
    lsm.freeze(1);
    while lsm.background_work().unwrap() {}
    assert_eq!(lsm.shape().0, 0, "all in runs");
    let m: &[u8] = b"m";
    for t in [1, 2, 3, 50, 99, 100, 101, 150, 200, 201, 500] {
        let view = lsm.read_at(t).unwrap();
        let mut model = Model::from([
            (b"a".to_vec(), b"a".to_vec()),
            (b"z".to_vec(), b"z".to_vec()),
        ]);
        if t >= 2 {
            model.insert(m.to_vec(), value(t.min(201)));
        }
        assert_eq!(view.get(m).unwrap(), model.get(m).cloned(), "get at {t}");
        for (lo, hi) in [
            (Included(m), Unbounded),
            (Included(m), Included(m)),
            (Unbounded, Included(m)),
            (Excluded(&b"a"[..]), Excluded(&b"z"[..])),
            (Excluded(m), Unbounded),
            (Unbounded, Excluded(m)),
        ] {
            for reverse in [false, true] {
                let mut got = Vec::new();
                view.scan(lo, hi, reverse, |k, v| {
                    got.push((k.to_vec(), v.to_vec()));
                    Ok(true)
                })
                .unwrap();
                let mut want: Vec<_> = model
                    .range::<[u8], _>((lo, hi))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if reverse {
                    want.reverse();
                }
                assert_eq!(got, want, "scan {lo:?}..{hi:?} reverse {reverse} at {t}");
            }
        }
    }
}

/// A commit's writes may carry a lower timestamp of their own, as an
/// ordered group's do: each is read from its own timestamp on, through
/// a flush.
// spec: R-STOR-4, R-TXN-10
#[test]
fn writes_carry_their_own_timestamp() {
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "state", LsmOptions::default()).unwrap();
    lsm.write_at(10, |w| {
        w.insert(b"b", b"at 10")?;
        w.write_ts(Some(5));
        w.insert(b"a", b"at 5")?;
        w.insert(b"c", b"at 5, then 10")?;
        w.write_ts(None);
        w.insert(b"c", b"at 10")
    })
    .unwrap();
    for flushed in [false, true] {
        let at = |ts: u64, k: &[u8]| lsm.read_at(ts).unwrap().get(k).unwrap();
        assert_eq!(at(4, b"a"), None, "flushed {flushed}");
        assert_eq!(at(5, b"a"), Some(b"at 5".to_vec()), "flushed {flushed}");
        assert_eq!(at(9, b"b"), None, "flushed {flushed}");
        assert_eq!(at(10, b"b"), Some(b"at 10".to_vec()), "flushed {flushed}");
        // A key's last write in the commit decides its timestamp.
        assert_eq!(at(9, b"c"), None, "flushed {flushed}");
        assert_eq!(at(10, b"c"), Some(b"at 10".to_vec()), "flushed {flushed}");
        lsm.freeze(1);
        while lsm.background_work().unwrap() {}
    }
}

/// A memtable frozen with a hold can be read at once, but becomes durable
/// only once the hold has returned: a crash or a failed hold before that
/// leaves the state before it, without files of the abandoned flush.
// spec: R-STOR-3
#[test]
fn a_held_memtable_is_not_durable_before_its_hold_returns() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let vfs = SimVfs::new();
    let open = |vfs: &SimVfs| Lsm::open(Arc::new(vfs.clone()), "s", LsmOptions::default()).unwrap();
    let lsm = open(&vfs);
    let get = |lsm: &Lsm, k: &[u8]| lsm.read().get(k).unwrap();
    lsm.write(|w| w.insert(b"a", b"1")).unwrap();
    lsm.freeze(1);
    while lsm.background_work().unwrap() {}
    let files = vfs.list().unwrap().len();
    lsm.write(|w| w.insert(b"b", b"2")).unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    // What a crash while the flush waits would leave.
    let crashed = Arc::new(std::sync::Mutex::new(None));
    let (r, c, v) = (ready.clone(), crashed.clone(), vfs.clone());
    lsm.freeze_until(
        2,
        Arc::new(move || {
            *c.lock().unwrap() = Some(v.crash(&mut SimRng::new(1)));
            match r.load(Ordering::Relaxed) {
                true => Ok(()),
                false => Err(Error::Storage("not yet".into())),
            }
        }),
        Vec::new(),
    );
    assert!(lsm.background_work().is_err());
    assert_eq!((lsm.durable_tag(), lsm.frozen()), (1, 1));
    assert_eq!(vfs.list().unwrap().len(), files, "the flush left files");
    assert_eq!(get(&lsm, b"b"), Some(b"2".to_vec()));
    let after = open(&crashed.lock().unwrap().take().unwrap());
    assert_eq!(after.durable_tag(), 1);
    assert_eq!(get(&after, b"a"), Some(b"1".to_vec()));
    assert_eq!(get(&after, b"b"), None);

    // The flush is tried again.
    ready.store(true, Ordering::Relaxed);
    while lsm.background_work().unwrap() {}
    assert_eq!((lsm.durable_tag(), lsm.frozen()), (2, 0));
    let after = open(&vfs.crash(&mut SimRng::new(1)));
    assert_eq!(get(&after, b"b"), Some(b"2".to_vec()));
}

/// A write rolled back to a savepoint leaves an earlier write of the same
/// key at the timestamp it had: a transaction in a batch with a later one
/// that fails on the same key stays at its own timestamp. Regression: the rollback restored the value only, and the
/// part committed at the batch's timestamp.
// spec: R-TXN-10, R-CDC-1
#[test]
fn a_rollback_keeps_a_write_at_its_own_timestamp() {
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "state", LsmOptions::default()).unwrap();
    lsm.write_at(10, |w| {
        w.write_ts(Some(5));
        w.insert(b"a", b"at 5")?;
        w.write_ts(None);
        let sp = w.savepoint();
        w.insert(b"a", b"rolled back")?;
        w.rollback(sp);
        Ok(())
    })
    .unwrap();
    let at = |ts: u64| lsm.read_at(ts).unwrap().get(b"a").unwrap();
    assert_eq!(at(4), None);
    assert_eq!(at(5), Some(b"at 5".to_vec()));
}

/// Under constant overwrites and deletes, compaction keeps the number of
/// runs and the entries in them bounded.
#[test]
fn merges_bound_runs_and_drop_tombstones() {
    let vfs = SimVfs::new();
    let opts = LsmOptions {
        memtable_bytes: 1 << 10,
        max_frozen: 2,
        size_ratio: 4,
        ..LsmOptions::default()
    };
    let lsm = Lsm::open(Arc::new(vfs.clone()), "s", opts).unwrap();
    for round in 0..200u64 {
        lsm.write(|w| {
            for i in 0..20u64 {
                w.insert(&(i * 7 % 50).to_be_bytes(), &round.to_be_bytes())?;
            }
            w.remove(&(round % 50).to_be_bytes())
        })
        .unwrap();
        lsm.freeze(round + 1);
        while lsm.background_work().unwrap() {}
    }
    let (frozen, runs, entries) = lsm.shape();
    assert_eq!(frozen, 0);
    assert!(runs <= 6, "{runs} runs");
    // 50 live keys at most, plus what newer runs still shadow.
    assert!(
        entries <= 50 * runs as u64,
        "{entries} entries in {runs} runs"
    );
    assert_eq!(lsm.durable_tag(), 200);
}

/// A flipped bit anywhere in the engine's files is reported as corruption,
/// never returned as data.
// spec: R-STOR-1
#[test]
fn bit_flips_are_detected() {
    use zeta_core::vfs::Vfs;
    for seed in seeds(30) {
        let mut rng = SimRng::new(seed);
        let vfs = SimVfs::new();
        let opts = LsmOptions {
            memtable_bytes: 4 << 10,
            max_frozen: 1,
            size_ratio: 3,
            ..LsmOptions::default()
        };
        let lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
        let mut model = Model::new();
        for tag in 1..=60u64 {
            lsm.write(|w| {
                for _ in 0..10 {
                    let (k, v) = (key(&mut rng), value(&mut rng));
                    w.insert(&k, &v)?;
                    model.insert(k, v);
                }
                Ok(())
            })
            .unwrap();
            lsm.freeze(tag);
            lsm.make_room().unwrap();
            if rng.chance(1, 2) {
                lsm.background_work().unwrap();
            }
        }
        while lsm.background_work().unwrap() {}
        drop(lsm);
        for _ in 0..20 {
            let copy = vfs.crash(&mut rng);
            let names = copy.list().unwrap();
            let name = rng.choose(&names).clone();
            let f = copy.open(&name).unwrap();
            let len = f.len().unwrap();
            let at = rng.range(0, len);
            let mut b = [0u8];
            f.read(at, &mut b).unwrap();
            b[0] ^= 1 << rng.range(0, 8);
            f.write(at, &b).unwrap();
            // With the default cache, and with one too small to hold
            // anything, so that reads take the paths past a full cache:
            // values read alone, and scans' spans in both directions.
            for cache_bytes in [opts.cache_bytes, 0] {
                let ctx = format!("seed {seed}: {name} byte {at}, cache {cache_bytes}");
                let o = LsmOptions {
                    cache_bytes,
                    ..opts.clone()
                };
                let lsm = match Lsm::open(Arc::new(copy.clone()), "state", o) {
                    Err(Error::Corruption(_)) => break,
                    Err(e) => panic!("{ctx}: open: {e}"),
                    Ok(l) => l,
                };
                let view = lsm.read();
                for (k, v) in &model {
                    match view.get(k) {
                        Ok(got) => assert_eq!(got.as_ref(), Some(v), "{ctx}: get"),
                        Err(Error::Corruption(_)) => {}
                        Err(e) => panic!("{ctx}: get: {e}"),
                    }
                }
                for reverse in [false, true] {
                    let mut got = Model::new();
                    match view.scan(Bound::Unbounded, Bound::Unbounded, reverse, |k, v| {
                        got.insert(k.to_vec(), v.to_vec());
                        Ok(true)
                    }) {
                        Ok(()) => assert_eq!(got, model, "{ctx}: scan, reverse {reverse}"),
                        Err(Error::Corruption(_)) => {}
                        Err(e) => panic!("{ctx}: scan: {e}"),
                    }
                }
            }
        }
    }
}

/// Real threads: a writer, background work and readers at once. Every
/// commit sets all keys to one value, so a reader that sees two values saw
/// a torn snapshot.
#[test]
fn concurrent_readers_see_whole_commits() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let vfs = SimVfs::new();
    let opts = LsmOptions {
        memtable_bytes: 2 << 10,
        max_frozen: 2,
        size_ratio: 2,
        cache_bytes: 32 << 10,
        ..LsmOptions::default()
    };
    let lsm = Arc::new(Lsm::open(Arc::new(vfs), "state", opts).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let keys: Vec<Vec<u8>> = (0..10u8).map(|i| vec![b'a', i]).collect();
    std::thread::scope(|s| {
        s.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                if !lsm.background_work().unwrap() {
                    std::thread::yield_now();
                }
            }
        });
        for _ in 0..3 {
            s.spawn(|| {
                let mut last = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let view = lsm.read();
                    let mut seen = Vec::new();
                    view.scan(Bound::Unbounded, Bound::Unbounded, false, |_, v| {
                        seen.push(u64::from_be_bytes(v.try_into().unwrap()));
                        Ok(true)
                    })
                    .unwrap();
                    if let Some(&first) = seen.first() {
                        assert_eq!(seen.len(), keys.len(), "a commit is all or nothing");
                        assert!(seen.iter().all(|v| *v == first), "torn snapshot: {seen:?}");
                        assert!(
                            first >= last,
                            "snapshots go back in time: {last} -> {first}"
                        );
                        let got = view.get(&keys[(first % 10) as usize]).unwrap();
                        assert_eq!(got, Some(first.to_be_bytes().to_vec()));
                        last = first;
                    }
                }
            });
        }
        for i in 1..=20_000u64 {
            lsm.make_room().unwrap();
            lsm.write(|w| {
                for k in &keys {
                    w.insert(k, &i.to_be_bytes())?;
                }
                Ok(())
            })
            .unwrap();
            if lsm.active_bytes() >= lsm.memtable_bytes() {
                lsm.freeze(i);
            }
        }
        stop.store(true, Ordering::Relaxed);
    });
    // Writers stall at 36 runs (L0_STALL, E-0172); the worker may still
    // flush the memtables already frozen (at most `max_frozen`) after the
    // last writer passed.
    let l0 = lsm.levels()[0].0;
    assert!(l0 <= 36 + 2, "{l0} runs in level 0");
}

/// Compactions in progress interleaved with commits, flushes and other
/// compactions: several may hold claimed runs at once, finish in any order,
/// or be abandoned, and readers must always see the model. Ends with a crash,
/// after which the engine holds exactly the state at its durable tag.
#[test]
fn compactions_in_progress_interleave_with_other_work() {
    for seed in seeds(40) {
        let mut rng = SimRng::new(seed);
        let ctx = |step: usize| format!("seed {seed} step {step}");
        let mut opts = options(&mut rng);
        opts.size_ratio = 2;
        let vfs = SimVfs::new();
        let lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
        let mut model = Model::new();
        let mut at_tag: BTreeMap<u64, Model> = BTreeMap::from([(0, Model::new())]);
        let mut tag = 0u64;
        let mut jobs = Vec::new();
        let (mut started, mut concurrent) = (0, 0);
        for step in 0..2000 {
            match rng.range(0, 100) {
                0..50 => {
                    lsm.make_room().unwrap();
                    let mut next = model.clone();
                    lsm.write(|w| {
                        for _ in 0..rng.range(1, 6) {
                            let k = key(&mut rng);
                            if rng.chance(1, 4) {
                                w.remove(&k)?;
                                next.remove(&k);
                            } else {
                                let v = value(&mut rng);
                                w.insert(&k, &v)?;
                                next.insert(k, v);
                            }
                        }
                        tag += 1;
                        w.insert(TAG_KEY, &tag.to_be_bytes())?;
                        next.insert(TAG_KEY.to_vec(), tag.to_be_bytes().to_vec());
                        Ok(())
                    })
                    .unwrap();
                    model = next;
                    if lsm.active_bytes() >= lsm.memtable_bytes() || rng.chance(1, 10) {
                        lsm.freeze(tag);
                        at_tag.insert(tag, model.clone());
                    }
                }
                50..65 => {
                    lsm.background_work().unwrap();
                }
                65..75 => {
                    if jobs.len() < 3
                        && let Some(job) = lsm.start_compaction().unwrap()
                    {
                        started += 1;
                        if !jobs.is_empty() {
                            concurrent += 1;
                        }
                        jobs.push(job);
                    }
                }
                75..85 => {
                    if !jobs.is_empty() {
                        let job = jobs.swap_remove(rng.below(jobs.len()));
                        if rng.chance(1, 8) {
                            drop(job);
                        } else {
                            job.finish().unwrap();
                        }
                    }
                }
                _ => check_view(&ctx(step), &lsm.read(), &model, &mut rng),
            }
        }
        drop(jobs);
        while lsm.background_work().unwrap() {}
        let deepest = lsm.levels().len();
        assert_eq!(full(&lsm.read()), model, "{}: final state", ctx(2000));
        assert!(
            seed > 0 || (started > 0 && concurrent > 0 && deepest >= 4),
            "{started} {concurrent} {deepest}"
        );
        let durable = lsm.durable_tag();
        drop(lsm);
        let vfs = vfs.crash(&mut rng);
        let lsm = Lsm::open(Arc::new(vfs), "state", opts).unwrap();
        assert_eq!(lsm.durable_tag(), durable, "seed {seed}: durable tag");
        assert_eq!(
            full(&lsm.read()),
            at_tag[&durable],
            "seed {seed}: state after crash"
        );
    }
}

/// A manifest of format 1, from before levels, still opens: its runs,
/// listed newest first, become level 0 (R-STOR-2), and compaction then
/// moves them into levels as usual.
// spec: R-STOR-2
// spec: R-STOR-2
#[test]
fn reads_a_format_1_manifest() {
    reads_an_old_manifest(1);
}

/// Format 2, the one before blob files: each run with its level.
// spec: R-STOR-2
#[test]
fn reads_a_format_2_manifest() {
    reads_an_old_manifest(2);
}

fn reads_an_old_manifest(format: u32) {
    use zeta_core::crc::crc32c;
    use zeta_core::vfs::Vfs;
    let vfs = SimVfs::new();
    let opts = LsmOptions {
        memtable_bytes: 1 << 10,
        max_frozen: 4,
        size_ratio: 3,
        ..LsmOptions::default()
    };
    let mut model = Model::new();
    {
        let lsm = Lsm::open(Arc::new(vfs.clone()), "s", opts.clone()).unwrap();
        // Three runs in level 0, overlapping, newer ones overwriting.
        for round in 1..=3u64 {
            lsm.write(|w| {
                for i in 0..30u64 {
                    let (k, v) = ((i * round % 40).to_be_bytes(), round.to_be_bytes());
                    w.insert(&k, &v)?;
                    model.insert(k.to_vec(), v.to_vec());
                }
                Ok(())
            })
            .unwrap();
            lsm.freeze(round);
            // Flush only: a compaction would move runs out of level 0.
            while lsm.frozen() > 0 {
                lsm.make_room().unwrap();
                if lsm.frozen() > 0 {
                    lsm.background_work().unwrap();
                }
            }
        }
        assert_eq!(lsm.levels()[0].0, 3);
    }
    // Rewrite the live manifest in the old format: the same runs, newest
    // first, with their levels (format 2) or without (format 1), and no
    // blob references.
    let name = vfs
        .list()
        .unwrap()
        .into_iter()
        .find(|n| n.starts_with("s-MANIFEST-"))
        .unwrap();
    let f = vfs.open(&name).unwrap();
    let mut b = vec![0u8; f.len().unwrap() as usize];
    f.read(0, &mut b).unwrap();
    let n = u32::from_le_bytes(b[28..32].try_into().unwrap()) as usize;
    let mut v1 = b[..32].to_vec();
    v1[8..12].copy_from_slice(&format.to_le_bytes());
    for i in 0..n {
        // Format 3: number, level, and a count of blob references, none
        // here (the values are small).
        let at = 32 + 13 * i;
        assert_eq!(b[at + 8], 0, "level 0");
        assert_eq!(b[at + 9..at + 13], [0; 4], "no blob references");
        let each = if format == 1 { 8 } else { 9 };
        v1.extend_from_slice(&b[at..at + each]);
    }
    let crc = crc32c(&v1);
    v1.extend_from_slice(&crc.to_le_bytes());
    f.set_len(0).unwrap();
    f.write(0, &v1).unwrap();
    f.sync_data().unwrap();
    drop(f);
    let lsm = Lsm::open(Arc::new(vfs.clone()), "s", opts).unwrap();
    assert_eq!(lsm.levels()[0].0, 3);
    assert_eq!(full(&lsm.read()), model);
    assert_eq!(lsm.durable_tag(), 3);
    // A fourth run reaches the trigger for compacting level 0.
    lsm.write(|w| {
        w.insert(b"z", b"4")?;
        model.insert(b"z".to_vec(), b"4".to_vec());
        Ok(())
    })
    .unwrap();
    lsm.freeze(4);
    while lsm.background_work().unwrap() {}
    assert_eq!(lsm.levels()[0].0, 0, "{:?}", lsm.levels());
    assert_eq!(full(&lsm.read()), model);
}

/// A directory whose syncs, once armed, wait for the test's permission,
/// except on threads marked free. It holds background flushes in progress
/// and lets them finish one at a time, so a test can drive the engine's
/// threads step by step instead of timing them.
#[derive(Clone)]
struct Gated {
    inner: SimVfs,
    gate: Arc<Gate>,
}

#[derive(Default)]
struct Gate {
    state: std::sync::Mutex<GateState>,
    changed: std::sync::Condvar,
}

#[derive(Default)]
struct GateState {
    armed: bool,
    permits: u64,
    waiting: u64,
}

thread_local! {
    static UNGATED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Gate {
    fn pass(&self) {
        if UNGATED.with(|u| u.get()) {
            return;
        }
        let mut s = self.state.lock().unwrap();
        s.waiting += 1;
        self.changed.notify_all();
        while s.armed && s.permits == 0 {
            s = self.changed.wait(s).unwrap();
        }
        s.waiting -= 1;
        if s.armed {
            s.permits -= 1;
        }
        self.changed.notify_all();
    }

    fn arm(&self, on: bool) {
        self.state.lock().unwrap().armed = on;
        self.changed.notify_all();
    }

    /// Let one waiting sync through, once the last permit is used. Returns
    /// false if nobody came to wait in a while.
    fn grant_one(&self) -> bool {
        let mut s = self.state.lock().unwrap();
        while s.waiting == 0 || s.permits > 0 {
            let (next, timeout) = self
                .changed
                .wait_timeout(s, std::time::Duration::from_millis(100))
                .unwrap();
            s = next;
            if timeout.timed_out() {
                return false;
            }
        }
        s.permits += 1;
        self.changed.notify_all();
        true
    }
}

struct GatedFile {
    inner: zeta_core::vfs::VfsFile,
    gate: Arc<Gate>,
}

impl zeta_core::vfs::File for GatedFile {
    fn len(&self) -> std::io::Result<u64> {
        self.inner.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        self.inner.read(offset, out)
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> std::io::Result<()> {
        self.gate.pass();
        self.inner.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.inner.write(offset, data)
    }
}

impl zeta_core::vfs::Vfs for Gated {
    fn open(&self, name: &str) -> std::io::Result<zeta_core::vfs::VfsFile> {
        Ok(zeta_core::vfs::VfsFile(Arc::new(GatedFile {
            inner: self.inner.open(name)?,
            gate: self.gate.clone(),
        })))
    }
    fn remove(&self, name: &str) -> std::io::Result<()> {
        self.inner.remove(name)
    }
    fn list(&self) -> std::io::Result<Vec<String>> {
        self.inner.list()
    }
    fn sync_dir(&self) -> std::io::Result<()> {
        self.gate.pass();
        self.inner.sync_dir()
    }
}

/// A writer waiting for memory goes ahead as soon as the frozen memtables
/// are back within the limit, even while background flushes keep going: on
/// the server, writers once stalled until every frozen memtable had been
/// flushed (E-0058).
///
/// The background workers' syncs pass one at a time, by the test's leave,
/// until the limit is met, and then no more: the writer must return while
/// the workers are held. Earlier versions of this test timed real threads
/// and failed now and then under load (E-0064, E-0067, E-0072).
// spec: R-LAT-3
#[test]
fn background_flushes_do_not_starve_a_waiting_writer() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let max_frozen = 4;
    let gate = Arc::new(Gate::default());
    let vfs = Gated {
        inner: SimVfs::new(),
        gate: gate.clone(),
    };
    let opts = LsmOptions {
        memtable_bytes: 1 << 20,
        max_frozen,
        ..LsmOptions::default()
    };
    let lsm = Arc::new(Lsm::open(Arc::new(vfs), "s", opts).unwrap());
    // Freeze far more memtables than the limit.
    for tag in 1..=16u64 {
        lsm.write(|w| {
            for i in 0..512u64 {
                w.insert(&(tag * 1000 + i).to_be_bytes(), &[1; 1024])?;
            }
            Ok(())
        })
        .unwrap();
        lsm.freeze(tag);
    }
    gate.arm(true);
    // Two workers, as flushes run on the server: one is nearly always in
    // progress, so a writer that waited for none would starve.
    let stop = Arc::new(AtomicBool::new(false));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let (lsm, stop) = (lsm.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    lsm.background_work().unwrap();
                }
            })
        })
        .collect();
    let (done_tx, done) = std::sync::mpsc::channel();
    let writer = {
        let lsm = lsm.clone();
        std::thread::spawn(move || {
            // The writer's own flushes, if it has to do one, are not held.
            UNGATED.with(|u| u.set(true));
            lsm.make_room().unwrap();
            done_tx.send(()).unwrap();
        })
    };
    while lsm.frozen() > max_frozen {
        gate.grant_one();
    }
    let returned = done.recv_timeout(std::time::Duration::from_secs(30));
    let frozen = lsm.frozen();
    stop.store(true, Ordering::Relaxed);
    gate.arm(false);
    for w in workers {
        w.join().unwrap();
    }
    writer.join().unwrap();
    assert!(
        returned.is_ok(),
        "the writer waited on with {frozen} memtables frozen, while flushes were held"
    );
    assert!(frozen <= max_frozen && frozen > 0, "{frozen} frozen");
}

/// Deleting every key leaves nothing on disk once the deletions are
/// compacted into the bottom level: a tombstone with nothing older below it
/// is dropped, along with what it deletes.
#[test]
fn deletions_reaching_the_bottom_are_dropped() {
    let opts = LsmOptions {
        memtable_bytes: 16 << 10,
        max_frozen: 4,
        ..LsmOptions::default()
    };
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", opts).unwrap();
    // All the data in level 1, the only level.
    lsm.replace_all(1, |w| {
        for i in 0..200u64 {
            w.insert(&i.to_be_bytes(), &[7; 100])?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(lsm.levels().len(), 2, "{:?}", lsm.levels());
    // Delete it all over enough memtables to compact level 0: runs of
    // tombstones are small beside what they delete, so level 0 waits for
    // its most runs, 12 (E-0172).
    for (tag, keys) in (0..200u64).collect::<Vec<_>>().chunks(17).enumerate() {
        lsm.write(|w| {
            for i in keys {
                w.remove(&i.to_be_bytes())?;
            }
            Ok(())
        })
        .unwrap();
        lsm.freeze(tag as u64 + 2);
        lsm.make_room().unwrap();
    }
    while lsm.background_work().unwrap() {}
    assert_eq!(lsm.shape(), (0, 0, 0), "{:?}", lsm.levels());
    assert_eq!(full(&lsm.read()), Model::new());
}

/// Flushes running in parallel install in the order their memtables were
/// frozen: newer data never ends up below older data, and the durable tag
/// only grows. Several threads flush and compact while one writes, reading
/// back against a model all along, and the state survives a reopen.
// spec: R-STOR-3
#[test]
fn parallel_flushes_install_in_order() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for seed in seeds(4) {
        let mut rng = SimRng::new(seed);
        let vfs = SimVfs::new();
        let opts = LsmOptions {
            memtable_bytes: 4 << 10,
            max_frozen: 3,
            size_ratio: 3,
            ..LsmOptions::default()
        };
        let lsm = Arc::new(Lsm::open(Arc::new(vfs.clone()), "s", opts.clone()).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let (lsm, stop) = (lsm.clone(), stop.clone());
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        if !lsm.background_work().unwrap() {
                            std::thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        let mut model = Model::new();
        let mut durable = 0;
        for tag in 1..=3000u64 {
            lsm.make_room().unwrap();
            lsm.write(|w| {
                for _ in 0..4 {
                    let k = rng.range(0, 300).to_be_bytes().to_vec();
                    if rng.chance(1, 5) {
                        w.remove(&k)?;
                        model.remove(&k);
                    } else {
                        let v = tag.to_be_bytes().repeat(8);
                        w.insert(&k, &v)?;
                        model.insert(k, v);
                    }
                }
                Ok(())
            })
            .unwrap();
            if lsm.active_bytes() >= opts.memtable_bytes {
                lsm.freeze(tag);
            }
            let d = lsm.durable_tag();
            assert!(d >= durable, "seed {seed}: durable tag {durable} -> {d}");
            durable = d;
            if tag % 50 == 0 {
                assert_eq!(full(&lsm.read()), model, "seed {seed}: at {tag}");
            }
        }
        lsm.freeze(3001);
        while lsm.frozen() > 0 {
            std::thread::yield_now();
        }
        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        assert_eq!(full(&lsm.read()), model, "seed {seed}: final");
        drop(lsm);
        let lsm = Lsm::open(Arc::new(vfs), "s", opts).unwrap();
        // 3001, or 3000 if the memtable was frozen right after the last
        // write and the final freeze had nothing to do.
        assert!(lsm.durable_tag() >= 3000, "{}", lsm.durable_tag());
        assert_eq!(full(&lsm.read()), model, "seed {seed}: reopened");
    }
}

/// The memtable counts all the memory its writes take, not only what it
/// keeps: a key overwritten within one commit, and an aborted commit, leave
/// copies in a chunk that the entries kept hold alive. Keys and values of
/// any size survive a flush and a reopen (E-0065).
// spec: R-EXEC-2
#[test]
fn memtables_count_everything_they_hold() {
    let vfs = SimVfs::new();
    let open = || Lsm::open(Arc::new(vfs.clone()), "s", LsmOptions::default()).unwrap();
    let lsm = open();
    let v = vec![7u8; 1000];
    lsm.write(|w| {
        for _ in 0..1000 {
            w.insert(b"k", &v)?;
        }
        Ok(())
    })
    .unwrap();
    let after_overwrites = lsm.active_bytes();
    assert!(after_overwrites >= 1000 * 1000, "{after_overwrites} bytes");
    let aborted = lsm.write(|w| {
        for i in 0..100u32 {
            w.insert(&i.to_be_bytes(), &v)?;
        }
        Err::<(), _>(Error::InvalidArgument("abort".into()))
    });
    assert!(aborted.is_err());
    lsm.write(|w| w.insert(b"after", b"x")).unwrap();
    let after_abort = lsm.active_bytes();
    assert!(
        after_abort >= after_overwrites + 100 * 1000,
        "{after_overwrites} -> {after_abort} bytes"
    );
    // Around and beyond the size that gets an allocation of its own, and
    // beyond a whole chunk.
    let sizes = [100usize, 128 << 10, 200 << 10, 1 << 20, (3 << 20) / 2];
    let big = |n: usize| (0..n).map(|i| (i * 31 % 251) as u8).collect::<Vec<u8>>();
    lsm.write(|w| {
        for (i, &n) in sizes.iter().enumerate() {
            w.insert(&[b'v', i as u8], &big(n))?;
        }
        w.insert(&big(200 << 10), b"a large key")
    })
    .unwrap();
    let check = |lsm: &Lsm| {
        let view = lsm.read();
        for (i, &n) in sizes.iter().enumerate() {
            assert_eq!(view.get(&[b'v', i as u8]).unwrap(), Some(big(n)), "{n}");
        }
        assert_eq!(
            view.get(&big(200 << 10)).unwrap(),
            Some(b"a large key".to_vec())
        );
        assert_eq!(view.get(b"k").unwrap(), Some(v.clone()));
        assert_eq!(view.get(&0u32.to_be_bytes()).unwrap(), None);
    };
    check(&lsm);
    lsm.freeze(1);
    while lsm.background_work().unwrap() {}
    check(&lsm);
    drop(lsm);
    check(&open());
}

/// A range snapshot install waits for merges in progress without holding
/// up writers meanwhile: other groups share the engine (T-029).
// spec: R-LAT-1, R-STOR-5
#[test]
fn a_range_install_waiting_for_a_merge_lets_writes_through() {
    use std::sync::mpsc;
    use std::time::Duration;
    let lsm = Arc::new(Lsm::open(Arc::new(SimVfs::new()), "t", LsmOptions::default()).unwrap());
    // Level-0 runs until a merge is due (each unit of background work
    // flushes one frozen memtable first), then hold one open.
    for tag in 1..=8u8 {
        lsm.write(|w| w.insert(&[b'a', tag], b"v")).unwrap();
        lsm.freeze(u64::from(tag));
    }
    while lsm.frozen() > 0 {
        lsm.background_work().unwrap();
    }
    let job = lsm.start_compaction().unwrap().expect("a merge is due");
    let mut sink = lsm.range_sink();
    lsm.sink_put(&mut sink, b"z1", 0, b"v").unwrap();
    let installer = lsm.clone();
    let install = std::thread::spawn(move || installer.install_range(&[(b"z", None)], sink));
    std::thread::sleep(Duration::from_millis(100));
    let (tx, rx) = mpsc::channel();
    let writer = lsm.clone();
    let write = std::thread::spawn(move || {
        writer.write(|w| w.insert(b"b", b"v")).unwrap();
        tx.send(()).unwrap();
    });
    let wrote = rx.recv_timeout(Duration::from_secs(2)).is_ok();
    // The install still waits for the merge: the write did not merely
    // come first.
    assert!(
        !install.is_finished(),
        "the install did not wait for the merge"
    );
    job.finish().unwrap();
    install.join().unwrap().unwrap();
    write.join().unwrap();
    assert!(
        wrote,
        "a write waited for an install that waited for a merge"
    );
    assert_eq!(lsm.read().get(b"z1").unwrap(), Some(b"v".to_vec()));
}

/// A rollback to a savepoint undoes exactly the writes made since: a key
/// written before the savepoint gets back its earlier value or its earlier
/// deletion, a key first written after it is gone, and writes after the
/// savepoint closes stay. This is how one transaction in a batch aborts
/// without touching the others (E-0092).
// spec: R-TXN-1
#[test]
fn a_rollback_restores_what_the_write_held_at_its_savepoint() {
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "t", LsmOptions::default()).unwrap();
    lsm.write(|w| {
        w.insert(b"stored", b"old")?;
        w.insert(b"gone", b"old")?;
        Ok(())
    })
    .unwrap();
    lsm.write(|w| {
        w.insert(b"a", b"1")?;
        w.remove(b"gone")?;
        let sp = w.savepoint();
        w.insert(b"a", b"2")?;
        w.insert(b"a", b"3")?;
        w.insert(b"gone", b"back")?;
        w.insert(b"new", b"x")?;
        w.remove(b"stored")?;
        w.rollback(sp);
        assert_eq!(w.get(b"a")?, Some(b"1".to_vec()));
        assert_eq!(w.get(b"gone")?, None);
        assert_eq!(w.get(b"new")?, None);
        assert_eq!(w.get(b"stored")?, Some(b"old".to_vec()));
        // A released savepoint keeps its writes; later ones need none.
        let sp = w.savepoint();
        w.insert(b"kept", b"y")?;
        w.release(sp);
        w.insert(b"after", b"z")?;
        Ok(())
    })
    .unwrap();
    let r = lsm.read();
    assert_eq!(r.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(r.get(b"gone").unwrap(), None);
    assert_eq!(r.get(b"new").unwrap(), None);
    assert_eq!(r.get(b"stored").unwrap(), Some(b"old".to_vec()));
    assert_eq!(r.get(b"kept").unwrap(), Some(b"y".to_vec()));
    assert_eq!(r.get(b"after").unwrap(), Some(b"z".to_vec()));
}

/// Values of 512 bytes and more live in blob files; overwriting them
/// leaves garbage there, next to values that stay live. Compaction copies the live values out of files
/// that are mostly garbage and removes files nothing points to, so disk
/// space stays bounded, and the data reads back right after a reopen.
// spec: R-STOR-1, R-STOR-3
#[test]
fn blob_garbage_is_collected() {
    use zeta_core::vfs::Vfs;
    for seed in seeds(6) {
        let mut rng = SimRng::new(seed);
        let vfs = SimVfs::new();
        // Small levels, so runs of never-overwritten keys move down
        // without being rewritten (trivial moves): only a compaction
        // triggered by garbage collects the files they point into.
        let opts = LsmOptions {
            memtable_bytes: 16 << 10,
            max_frozen: 2,
            size_ratio: 2,
            ..LsmOptions::default()
        };
        let lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
        let mut model = Model::new();
        for tag in 1..=3000u64 {
            lsm.write(|w| {
                // A key never overwritten: every blob file keeps some live
                // values, so only copying them out frees the rest.
                // A record, of which a part stays in the run (E-0336).
                let k = record_key(FIRST_SHARD, format!("u{tag:05}").as_bytes());
                let n = rng.range(512, 3000) as usize;
                let v = StoredRecord {
                    version: tag,
                    keys: vec![(1, b"key".to_vec())],
                    value: rng.bytes(n),
                    expires_at_ms: None,
                };
                let v = v.encode();
                w.insert(&k, &v)?;
                model.insert(k, v);
                for _ in 0..7 {
                    let k = format!("k{:03}", rng.range(0, 100)).into_bytes();
                    if rng.chance(1, 10) {
                        w.remove(&k)?;
                        model.remove(&k);
                    } else {
                        let n = rng.range(512, 3000) as usize;
                        let v = rng.bytes(n);
                        w.insert(&k, &v)?;
                        model.insert(k, v);
                    }
                }
                Ok(())
            })
            .unwrap();
            lsm.freeze(tag);
            lsm.make_room().unwrap();
            while lsm.background_work().unwrap() {}
            let (files, total, live) = lsm.blob_stats();
            // Garbage is bounded: about half of each file at most before
            // its next compaction, plus the newest files not yet compacted.
            assert!(
                total <= 3 * live + 8 * (16 << 10),
                "seed {seed} tag {tag}: {files} blob files, {total} bytes for {live} live"
            );
        }
        let blobs = |v: &SimVfs| {
            v.list()
                .unwrap()
                .iter()
                .filter(|n| n.ends_with(".blob"))
                .count()
        };
        let (files, _, _) = lsm.blob_stats();
        assert_eq!(blobs(&vfs), files, "seed {seed}: blob files on disk");
        drop(lsm);
        let lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts.clone()).unwrap();
        assert_eq!(full(&lsm.read()), model, "seed {seed}: after reopen");
        for (k, v) in &model {
            assert_eq!(
                lsm.read().get(k).unwrap().as_ref(),
                Some(v),
                "seed {seed}: get"
            );
        }
    }
}

/// A flush cuts its run before it finishes the blob file the run points
/// into, and a compaction later writes runs pointing into the same file:
/// every read sees whole values through whichever run it goes, from the
/// same cache. (A region of a blob file, cached while the file was still
/// being written, was once short, and a later reader sliced past its end.)
// spec: R-DATA-5, R-STOR-3
#[test]
fn blob_values_are_whole_through_every_run() {
    for seed in seeds(4) {
        let mut rng = SimRng::new(seed);
        let vfs = SimVfs::new();
        let opts = LsmOptions {
            memtable_bytes: 8 << 20,
            max_frozen: 2,
            size_ratio: 2,
            ..LsmOptions::default()
        };
        let lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts).unwrap();
        let mut model = Model::new();
        let check = |lsm: &Lsm, model: &Model, when: &str| {
            assert_eq!(&full(&lsm.read()), model, "seed {seed}: scan {when}");
            for (k, v) in model {
                assert_eq!(
                    lsm.read().get(k).unwrap().as_ref(),
                    Some(v),
                    "seed {seed}: get {when}"
                );
            }
        };
        // One flush of about 3 MiB of values: a blob file written in
        // several chunks.
        lsm.write(|w| {
            for i in 0..3000u32 {
                let k = format!("k{i:05}").into_bytes();
                let n = rng.range(600, 1400) as usize;
                let v = rng.bytes(n);
                w.insert(&k, &v)?;
                model.insert(k, v);
            }
            Ok(())
        })
        .unwrap();
        lsm.freeze(1);
        lsm.make_room().unwrap();
        while lsm.background_work().unwrap() {}
        check(&lsm, &model, "after the flush");
        // Small overwrites push the run down through compactions, whose
        // runs point into the same blob file.
        for tag in 2..=8u64 {
            lsm.write(|w| {
                for _ in 0..200 {
                    let k = format!("k{:05}", rng.range(0, 3000)).into_bytes();
                    let n = rng.range(0, 100) as usize;
                    let v = rng.bytes(n);
                    w.insert(&k, &v)?;
                    model.insert(k, v);
                }
                Ok(())
            })
            .unwrap();
            lsm.freeze(tag);
            lsm.make_room().unwrap();
            while lsm.background_work().unwrap() {}
            check(&lsm, &model, &format!("at tag {tag}"));
        }
    }
}

/// The setting says from what size values go to blob files, a changed one only of
/// what is flushed from then on, and all stay readable.
// spec: R-K8S-4, R-STOR-3
#[test]
fn a_setting_says_which_values_go_to_blob_files() {
    let vfs = SimVfs::new();
    let values = |tag: u64| [99, 100, 700].map(|n| (format!("{tag}-{n}").into_bytes(), vec![7; n]));
    let mut stored = Model::new();
    // What the blob files hold after each flush, under the setting before it.
    for (tag, least, held) in [(1, 512, 700), (2, 100, 1500), (3, usize::MAX, 1500)] {
        let opts = LsmOptions {
            min_blob_bytes: least,
            ..LsmOptions::default()
        };
        let lsm = Lsm::open(Arc::new(vfs.clone()), "state", opts).unwrap();
        lsm.write(|w| {
            for (k, v) in values(tag) {
                w.insert(&k, &v)?;
                stored.insert(k, v);
            }
            Ok(())
        })
        .unwrap();
        lsm.freeze(tag);
        lsm.make_room().unwrap();
        while lsm.background_work().unwrap() {}
        assert_eq!(lsm.blob_stats().2, held, "values from {least} bytes on");
        assert_eq!(full(&lsm.read()), stored);
    }
}

/// Keys written in random order over many flushes leave neighbouring
/// keys' values in as many blob files, one per flush, and compaction moves
/// only their pointers. A scan still reads each file about once, not once
/// per value: the values a file holds for a key range lie next to each
/// other, and a scan keeps what it read last from each file (E-0172).
/// Everything reads back right, also after a reopen.
// spec: R-STOR-3
#[test]
fn scans_read_each_blob_file_once() {
    use std::sync::atomic::Ordering;
    for seed in seeds(2) {
        let mut rng = SimRng::new(seed);
        let sim = SimVfs::new();
        let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let vfs = Arc::new(CountingVfs {
            inner: sim.clone(),
            blob_reads: reads.clone(),
        });
        let opts = LsmOptions {
            memtable_bytes: 256 << 10,
            max_frozen: 2,
            size_ratio: 10,
            cache_bytes: 1 << 20,
            ..LsmOptions::default()
        };
        let lsm = Lsm::open(vfs.clone(), "state", opts.clone()).unwrap();
        let mut model = Model::new();
        let mut order: Vec<u32> = (0..4000).collect();
        for i in (1..order.len()).rev() {
            order.swap(i, rng.range(0, i as u64 + 1) as usize);
        }
        // 20 flushes of 200 keys each, every key's value in the flush
        // file of its memtable.
        for (tag, chunk) in order.chunks(200).enumerate() {
            lsm.write(|w| {
                for i in chunk {
                    let k = format!("k{i:05}").into_bytes();
                    let n = rng.range(700, 1300) as usize;
                    let v = rng.bytes(n);
                    w.insert(&k, &v)?;
                    model.insert(k, v);
                }
                Ok(())
            })
            .unwrap();
            lsm.freeze(tag as u64 + 1);
            lsm.make_room().unwrap();
            while lsm.background_work().unwrap() {}
        }
        let levels = lsm.levels();
        assert_eq!(levels[0].0, 0, "seed {seed}: level 0 compacted, {levels:?}");
        let scans = |lsm: &Lsm, rng: &mut SimRng| {
            reads.store(0, Ordering::Relaxed);
            let scans = 50u64;
            for _ in 0..scans {
                let lo = format!("k{:05}", rng.range(0, 3800)).into_bytes();
                let mut n = 0;
                lsm.read()
                    .scan(Bound::Included(&lo[..]), Bound::Unbounded, false, |k, v| {
                        assert_eq!(model.get(k).map(|x| x.as_slice()), Some(v));
                        n += 1;
                        Ok(n < 200)
                    })
                    .unwrap();
            }
            reads.load(Ordering::Relaxed) as f64 / scans as f64
        };
        // Fill the cache first: past it, scans read spans of their own.
        scans(&lsm, &mut rng);
        // 200 keys from 20 flush files: about 10 values of 1 KiB from
        // each, two spans' worth; one read per value would be 200.
        let per_scan = scans(&lsm, &mut rng);
        assert!(
            per_scan <= 50.0,
            "seed {seed}: {per_scan} blob reads per scan"
        );
        // The last keys' values lie at the end of every flush file: a span
        // stops at the file's end rather than reading each value alone.
        reads.store(0, Ordering::Relaxed);
        let mut n = 0;
        lsm.read()
            .scan(
                Bound::Included(&b"k03800"[..]),
                Bound::Unbounded,
                false,
                |_, _| {
                    n += 1;
                    Ok(true)
                },
            )
            .unwrap();
        assert_eq!(n, 200, "seed {seed}");
        let tail = reads.load(Ordering::Relaxed);
        assert!(
            tail <= 60,
            "seed {seed}: {tail} blob reads for the last 200 keys"
        );
        assert_eq!(full(&lsm.read()), model, "seed {seed}");
        drop(lsm);
        let lsm = Lsm::open(vfs.clone(), "state", opts).unwrap();
        assert_eq!(full(&lsm.read()), model, "seed {seed}: after reopen");
        for (k, v) in &model {
            assert_eq!(lsm.read().get(k).unwrap().as_ref(), Some(v), "seed {seed}");
        }
    }
}

/// Several background workers flush and compact runs whose values are in
/// blob files while a writer goes on. Every read matches a model, during
/// and after, and after a reopen.
// spec: R-STOR-3
#[test]
fn background_workers_compact_blob_values() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for seed in seeds(3) {
        let mut rng = SimRng::new(seed);
        let vfs = SimVfs::new();
        let opts = LsmOptions {
            memtable_bytes: 64 << 10,
            max_frozen: 3,
            size_ratio: 4,
            ..LsmOptions::default()
        };
        let lsm = Arc::new(Lsm::open(Arc::new(vfs.clone()), "s", opts.clone()).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let (lsm, stop) = (lsm.clone(), stop.clone());
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        if !lsm.background_work().unwrap() {
                            std::thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        let mut model = Model::new();
        for tag in 1..=300u64 {
            lsm.write(|w| {
                for _ in 0..20 {
                    let k = format!("k{:04}", rng.range(0, 2000)).into_bytes();
                    let n = rng.range(400, 1500) as usize;
                    let v = rng.bytes(n);
                    w.insert(&k, &v)?;
                    model.insert(k, v);
                }
                Ok(())
            })
            .unwrap();
            lsm.make_room().unwrap();
            if lsm.active_bytes() >= lsm.memtable_bytes() {
                lsm.freeze(tag);
            }
            if tag % 50 == 0 {
                assert_eq!(full(&lsm.read()), model, "seed {seed} tag {tag}");
            }
        }
        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        assert_eq!(full(&lsm.read()), model, "seed {seed}");
        lsm.freeze(301);
        while lsm.background_work().unwrap() {}
        drop(lsm);
        let lsm = Lsm::open(Arc::new(vfs.clone()), "s", opts).unwrap();
        assert_eq!(full(&lsm.read()), model, "seed {seed}: after reopen");
    }
}

/// A replaced version, and the flushed memtable or removed runs only it
/// holds, is freed by background work, not by whichever reader drops the
/// last view of it: freeing a memtable of small values once took a writer
/// 6 ms (E-0166).
// spec: R-LAT-1
#[test]
fn flushed_memtables_are_freed_in_the_background() {
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", LsmOptions::default()).unwrap();
    lsm.write(|w| w.insert(b"a", b"1")).unwrap();
    let view = lsm.read();
    lsm.freeze(1);
    while lsm.background_work().unwrap() {}
    assert_eq!(
        lsm.retired(),
        1,
        "a view still holds the version before the freeze"
    );
    assert_eq!(view.get(b"a").unwrap(), Some(b"1".to_vec()));
    drop(view);
    assert_eq!(lsm.retired(), 1, "dropping the view does not free it");
    lsm.background_work().unwrap();
    assert_eq!(lsm.retired(), 0, "background work frees it");
}

/// Level 0 is compacted at 4 runs once they hold twice what level 1
/// holds, and otherwise waits for 12 runs (E-0172): small runs over a
/// large level 1 wait, large ones over a small level 1 do not.
// spec: R-STOR-3
#[test]
fn level_zero_waits_for_a_batch_worth_its_cost() {
    let opts = LsmOptions {
        memtable_bytes: 16 << 10,
        max_frozen: 4,
        ..LsmOptions::default()
    };
    let flush_runs = |lsm: &Lsm, from: u64, runs: u64, per: u64, len: usize| {
        for t in from..from + runs {
            lsm.write(|w| {
                for i in 0..per {
                    w.insert(&(t * 1000 + i).to_be_bytes(), &vec![7; len])?;
                }
                Ok(())
            })
            .unwrap();
            lsm.freeze(t);
            lsm.make_room().unwrap();
            while lsm.background_work().unwrap() {}
        }
    };
    // A large level 1 and small runs above it: no compaction until 12.
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", opts.clone()).unwrap();
    lsm.replace_all(1, |w| {
        for i in 0..2000u64 {
            w.insert(&(i * 7919).to_be_bytes(), &[1; 100])?;
        }
        Ok(())
    })
    .unwrap();
    flush_runs(&lsm, 2, 11, 5, 100);
    assert_eq!(lsm.levels()[0].0, 11, "{:?}", lsm.levels());
    flush_runs(&lsm, 13, 1, 5, 100);
    assert_eq!(lsm.levels()[0].0, 0, "at 12 runs: {:?}", lsm.levels());
    // An empty level 1: compacted at 4 runs.
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", opts).unwrap();
    flush_runs(&lsm, 1, 3, 50, 100);
    assert_eq!(lsm.levels()[0].0, 3, "{:?}", lsm.levels());
    flush_runs(&lsm, 4, 1, 50, 100);
    assert_eq!(lsm.levels()[0].0, 0, "at 4 runs: {:?}", lsm.levels());
}

/// The cache holds nothing of the files that compaction and the collection of
/// garbage delete, so to overwrite and read the same records does not fill it.
// spec: R-LAT-3; E-0342
#[test]
fn the_cache_keeps_nothing_of_deleted_files() {
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", LsmOptions::default()).unwrap();
    let key = |i: u64| format!("k{i:04}").into_bytes();
    let mut first = 0;
    for tag in 1..=60u64 {
        lsm.write(|w| {
            for i in 0..100 {
                w.insert(
                    &key(i),
                    &vec![tag as u8; if i % 2 == 0 { 100 } else { 1000 }],
                )?;
            }
            Ok(())
        })
        .unwrap();
        // It still reads what the engine then deletes, and caches it.
        let old = lsm.read();
        lsm.freeze(tag);
        lsm.advance_horizon(u64::MAX, 0);
        while lsm.background_work().unwrap() {}
        let view = lsm.read();
        for i in 0..100 {
            old.get(&key(i)).unwrap().unwrap();
            assert_eq!(view.get(&key(i)).unwrap().unwrap()[0], tag as u8);
        }
        drop((old, view));
        lsm.background_work().unwrap();
        let held = lsm.stats().cache.bytes;
        assert!(held > 0);
        if tag == 5 {
            first = held;
        }
        // Runs wait in level 0 until there are several.
        assert!(tag <= 5 || held < 8 * first, "{first} then {held} bytes");
    }
}

/// The engine counts what flushes and compactions write, how its cache
/// does and which writes had to wait.
// spec: R-OBS-1
#[test]
fn the_engine_counts_its_work() {
    use zeta_core::lsm::Work;
    let opts = LsmOptions {
        max_frozen: 1,
        ..LsmOptions::default()
    };
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", opts).unwrap();
    // Small values, and one large enough for a blob file.
    let fill = |tag: u64| {
        lsm.write(|w| {
            for i in 0..200u64 {
                w.insert(format!("k{i:04}").as_bytes(), &tag.to_be_bytes())?;
            }
            w.insert(format!("big{tag}").as_bytes(), &vec![tag as u8; 100_000])
        })
        .unwrap();
        lsm.freeze(tag);
    };
    assert_eq!(lsm.background_step().unwrap(), None);
    assert_eq!(lsm.stats(), Default::default());
    for tag in 1..=4 {
        fill(tag);
        assert_eq!(lsm.background_step().unwrap(), Some(Work::Flush));
    }
    let s = lsm.stats();
    assert!((400_000..500_000).contains(&s.flushed_bytes), "{s:?}");
    assert_eq!((s.compacted_bytes, s.write_stalls), (0, 0));

    // Compaction rewrites the runs, not the blob files they point into,
    // and what it reads says nothing about the cache.
    lsm.advance_horizon(u64::MAX, 0);
    assert_eq!(lsm.background_step().unwrap(), Some(Work::Compaction));
    let c = lsm.stats();
    assert_eq!(c.flushed_bytes, s.flushed_bytes);
    assert!((1..100_000).contains(&c.compacted_bytes), "{c:?}");
    assert_eq!(
        (c.cache.hits, c.cache.misses),
        (s.cache.hits, s.cache.misses)
    );

    // The first read of a block misses, the next one hits.
    let before = lsm.stats().cache;
    lsm.read().get(b"k0001").unwrap().unwrap();
    let miss = lsm.stats().cache;
    assert_eq!(miss.misses, before.misses + 1);
    assert!(miss.bytes > 0);
    lsm.read().get(b"k0001").unwrap().unwrap();
    let hit = lsm.stats().cache;
    assert_eq!((hit.hits, hit.misses), (miss.hits + 1, miss.misses));

    // Two memtables wait where one may: the writer flushes one itself.
    fill(5);
    lsm.make_room().unwrap();
    assert_eq!(lsm.stats().write_stalls, 0);
    fill(6);
    lsm.make_room().unwrap();
    assert_eq!(lsm.stats().write_stalls, 1);
}

/// Groups that share an engine commit at once. A reader sees each commit
/// whole or not at all, never loses one it saw, and finds in one group all
/// that came before what it sees in another, also while memtables freeze.
// spec: R-PERF-4, R-TXN-1
#[test]
fn groups_commit_at_once() {
    use std::sync::RwLock;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    const GROUPS: u16 = 4;
    const KEYS: u8 = 24;
    const COMMITS: u64 = 4_000;
    let opts = LsmOptions {
        memtable_bytes: 256 << 10,
        ..LsmOptions::default()
    };
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "t", opts).unwrap();
    let key = |r: u16, i: u8| [&r.to_be_bytes()[..], &[i]].concat();
    // Shared while a commit is built, as the node does it.
    let building = RwLock::new(());
    let done = AtomicBool::new(false);
    let latest: Vec<_> = (0..GROUPS).map(|_| AtomicU64::new(0)).collect();
    std::thread::scope(|s| {
        let writers: Vec<_> = (0..GROUPS)
            .map(|r| {
                let (lsm, building, latest) = (&lsm, &building, &latest);
                s.spawn(move || {
                    for n in 1..=COMMITS {
                        let _b = building.read().unwrap();
                        let write = |w: &mut zeta_core::lsm::WriteView| {
                            (0..KEYS).try_for_each(|i| w.insert(&key(r, i), &n.to_be_bytes()))
                        };
                        lsm.write_disjoint(n, write).unwrap();
                        latest[usize::from(r)].store(n, Ordering::SeqCst);
                    }
                })
            })
            .collect();
        for _ in 0..2 {
            s.spawn(|| {
                let mut seen = [0; GROUPS as usize];
                while !done.load(Ordering::SeqCst) {
                    let least: Vec<_> = latest.iter().map(|l| l.load(Ordering::SeqCst)).collect();
                    let view = lsm.read();
                    for r in 0..GROUPS {
                        let at = |i| {
                            let v = view.get(&key(r, i)).unwrap();
                            v.map_or(0, |v| u64::from_be_bytes(v.try_into().unwrap()))
                        };
                        let n = at(0);
                        assert!((1..KEYS).all(|i| at(i) == n), "group {r} has part of {n}");
                        let had = seen[usize::from(r)].max(least[usize::from(r)]);
                        assert!(n >= had, "group {r} went back from {had} to {n}");
                        seen[usize::from(r)] = n;
                    }
                    // The same state in one scan over all of them.
                    let mut all = Vec::new();
                    view.scan(Bound::Unbounded, Bound::Unbounded, false, |k, v| {
                        all.push((k.to_vec(), u64::from_be_bytes(v.try_into().unwrap())));
                        Ok(true)
                    })
                    .unwrap();
                    assert!(all.is_sorted_by(|a, b| a.0 < b.0));
                    for (k, n) in all {
                        let r = usize::from(u16::from_be_bytes([k[0], k[1]]));
                        assert_eq!(n, seen[r], "the scan at {k:?}");
                    }
                }
            });
        }
        s.spawn(|| {
            let mut tag = 0;
            while !done.load(Ordering::SeqCst) {
                if lsm.active_bytes() > lsm.memtable_bytes() {
                    let _b = building.write().unwrap();
                    tag += 1;
                    lsm.freeze(tag);
                }
                lsm.background_work().unwrap();
            }
        });
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::SeqCst);
    });
}

/// A group's state is replaced while others read. Whoever sees a commit that
/// came after sees the new state too.
// spec: R-STOR-5, R-CONS-1
#[test]
fn a_commit_is_not_seen_without_the_state_it_followed() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "t", LsmOptions::default()).unwrap();
    let [state, after, end] = [[0, 1, 0], [0, 1, 1], [0, 2, 0]];
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..16 {
            s.spawn(|| {
                while !done.load(Ordering::SeqCst) {
                    let view = lsm.read();
                    let at = |k: &[u8]| {
                        let v = view.get(k).unwrap();
                        v.map_or(0, |v| u64::from_be_bytes(v.try_into().unwrap()))
                    };
                    let (after, state) = (at(&after), at(&state));
                    assert!(state >= after, "{after} came after {state}");
                }
            });
        }
        for n in 1..=6_000u64 {
            let mut sink = lsm.range_sink();
            lsm.sink_put(&mut sink, &state, n, &n.to_be_bytes())
                .unwrap();
            lsm.install_range(&[(&state, Some(&end))], sink).unwrap();
            lsm.write_disjoint(n, |w| w.insert(&after, &n.to_be_bytes()))
                .unwrap();
            lsm.freeze(n);
            while lsm.background_work().unwrap() {}
        }
        done.store(true, Ordering::SeqCst);
    });
}

/// Flushes that overlap add the late entries of an older memtable before those
/// of a newer one: whoever has them looks for the newest first, and has to find
/// it in one of the two places.
// spec: R-API-6
#[test]
fn late_entries_are_added_oldest_first() {
    use std::sync::Mutex;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::time::Duration;
    use zeta_core::lsm::Late;
    struct Entry {
        n: u64,
        begun: Sender<u64>,
        go: Option<Mutex<Receiver<()>>>,
        done: Arc<Mutex<Vec<u64>>>,
    }
    impl Late for Entry {
        fn ts(&self) -> u64 {
            self.n
        }
        fn each(&self, add: &mut dyn FnMut(&[u8], &[u8])) {
            self.begun.send(self.n).unwrap();
            if let Some(go) = &self.go {
                go.lock().unwrap().recv().unwrap();
            }
            add(b"late", &self.n.to_be_bytes());
        }
        fn done(&self) {
            self.done.lock().unwrap().push(self.n);
        }
    }
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", LsmOptions::default()).unwrap();
    let done = Arc::new(Mutex::new(Vec::new()));
    let (begun, begins) = channel();
    let (go, wait) = channel();
    let mut wait = Some(Mutex::new(wait));
    for n in 1..=2 {
        lsm.write(|w| w.insert(b"a", b"1")).unwrap();
        let (begun, done, go) = (begun.clone(), done.clone(), wait.take());
        let late = Entry { n, begun, go, done };
        lsm.freeze_until(n, Arc::new(|| Ok(())), vec![Arc::new(late)]);
    }
    std::thread::scope(|s| {
        s.spawn(|| lsm.background_work().unwrap());
        assert_eq!(begins.recv().unwrap(), 1);
        // The first flush is at it. The second must wait for it.
        s.spawn(|| lsm.background_work().unwrap());
        let early = begins.recv_timeout(Duration::from_millis(200));
        go.send(()).unwrap();
        assert!(early.is_err(), "the newer one was added first");
    });
    assert_eq!(*done.lock().unwrap(), [1, 2]);
    let late = lsm.read().get(b"late").unwrap();
    assert_eq!(late, Some(2u64.to_be_bytes().to_vec()));
}
