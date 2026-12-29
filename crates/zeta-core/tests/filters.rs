//! Filters on scans (SPEC R-API-12). Those of random scans are compared with the
//! model in `model_based.rs` and `read_at.rs`; here is how much a page does.

use std::ops::Bound;
use std::sync::Arc;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

/// Records 0 to `n`, each with its number modulo 1000 as a key in "by_t", and a
/// large value, or not, in turn.
fn numbered(n: u64) -> Db {
    let opts = DbOptions {
        memtable_bytes: 1 << 20,
        ..DbOptions::default()
    };
    let db = Db::open(Arc::new(SimVfs::new()), "state", opts).unwrap();
    db.create_keyspace(
        "a",
        &[IndexDef::new("by_t", false), IndexDef::new("all", false)],
    )
    .unwrap();
    let put = |pk: u64| WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![pk],
        value: vec![1; if pk.is_multiple_of(2) { 600 } else { 10 }],
        keys: Some(vec![
            IndexKey::new("by_t", tuple![pk % 1000]),
            IndexKey::new("all", tuple![pk]),
        ]),
        cond: None,
        ttl_ms: None,
    };
    let ops: Vec<_> = (0..n).map(put).collect();
    for part in ops.chunks(500) {
        for r in db.write_batch(part).unwrap() {
            r.unwrap();
        }
    }
    db.checkpoint().unwrap();
    while db.background_work().unwrap() {}
    db
}

fn on(index: Option<&str>, start: Bound<Tuple>, end: Bound<Tuple>) -> Filter {
    Filter {
        any: vec![KeySpan {
            index: index.map(Into::into),
            start,
            end,
        }],
        not: false,
    }
}

/// The primary keys on each page of a scan.
fn pages(db: &Db, req: &ScanRequest) -> Vec<Vec<u64>> {
    let mut req = req.clone();
    let mut pages = Vec::new();
    loop {
        let page = db.scan(&req).unwrap();
        let number = |i: ScanItem| match i.record.pk.0[0] {
            Component::U64(n) => n,
            _ => unreachable!("the keys are numbers"),
        };
        pages.push(page.items.into_iter().map(number).collect());
        match page.cursor {
            Some(c) => req.cursor = Some(c),
            None => return pages,
        }
    }
}

/// A page ends after 1000 records that the filter leaves out, wherever those that it
/// returns are among them, and the scan goes on after them: nothing is returned
/// twice or missed, and no more pages are needed than that.
#[test]
fn a_page_passes_over_a_bounded_number_of_records() {
    let db = numbered(5000);
    for index in [None, Some("all")] {
        for on_index in [None, Some("by_t")] {
            for reverse in [false, true] {
                let at = |n: u64| Bound::Included(tuple![n]);
                let mut req = ScanRequest::prefix("a", index, tuple![], 1000);
                req.reverse = reverse;
                // One of a thousand, or 20 in a row.
                let (filter, mut want): (_, Vec<u64>) = match on_index {
                    None => (on(None, at(2490), at(2509)), (2490..2510).collect()),
                    Some(_) => (
                        on(on_index, at(499), at(499)),
                        (0..5).map(|i| i * 1000 + 499).collect(),
                    ),
                };
                req.filters = vec![filter];
                if reverse {
                    want.reverse();
                }
                let got = pages(&db, &req);
                assert_eq!(got.concat(), want, "{req:?}");
                assert!((5..=6).contains(&got.len()), "{} pages: {req:?}", got.len());
                // A limit counts what is returned, not what is visited.
                req.limit = 2;
                let got = pages(&db, &req);
                assert_eq!(got.concat(), want, "{req:?}");
                assert!(got.iter().all(|p| p.len() <= 2), "{req:?}");
                assert!(
                    got.len() <= 6 + want.len() / 2,
                    "{} pages: {req:?}",
                    got.len()
                );
            }
        }
    }
}

/// Long filters shorten a page, as each record is compared with them.
#[test]
fn comparing_with_long_filters_is_bounded_too() {
    let db = numbered(1000);
    let long = "x".repeat(60_000);
    let mut req = ScanRequest::prefix("a", None, tuple![], 1000);
    // No record is in it.
    let long = Bound::Included(tuple![long]);
    let far = on(None, long.clone(), long);
    req.filters = vec![Filter { not: true, ..far }];
    let got = pages(&db, &req);
    assert!(got.concat().into_iter().eq(0..1000));
    assert!(got.len() > 10, "{} pages", got.len());
}

/// A record with several keys in an index is in a span if one of them is, so two
/// filters on one index find what has both.
#[test]
fn filters_combine() {
    let db = Db::open(Arc::new(SimVfs::new()), "state", DbOptions::default()).unwrap();
    db.create_keyspace("a", &[IndexDef::new("tag", false)])
        .unwrap();
    let tags = [
        vec!["red", "sale"],
        vec!["red"],
        vec!["sale", "blue"],
        vec![],
    ];
    for (pk, tags) in tags.iter().enumerate() {
        let put = WriteOp::Put {
            keyspace: "a".into(),
            pk: tuple![pk as u64],
            value: vec![],
            keys: Some(
                tags.iter()
                    .map(|t| IndexKey::new("tag", tuple![*t]))
                    .collect(),
            ),
            cond: None,
            ttl_ms: None,
        };
        db.write(put).unwrap();
    }
    let tag = |t: &str| {
        on(
            Some("tag"),
            Bound::Included(tuple![t]),
            Bound::Included(tuple![t]),
        )
    };
    let not = |f: Filter| Filter { not: true, ..f };
    let any = |a: Filter, b: Filter| Filter {
        any: [a.any, b.any].concat(),
        not: false,
    };
    let find = |filters: Vec<Filter>| {
        let mut req = ScanRequest::prefix("a", None, tuple![], 100);
        req.filters = filters;
        pages(&db, &req).concat()
    };
    assert_eq!(find(vec![tag("red"), tag("sale")]), [0]);
    assert_eq!(find(vec![any(tag("red"), tag("blue"))]), [0, 1, 2]);
    assert_eq!(find(vec![not(tag("red"))]), [2, 3]);
    assert_eq!(find(vec![tag("sale"), not(tag("red"))]), [2]);
    // A scan of the same index returns a record for each key that matches it.
    let mut req = ScanRequest::prefix("a", Some("tag"), tuple![], 100);
    req.filters = vec![tag("sale")];
    assert_eq!(pages(&db, &req).concat(), [2, 0, 0, 2]);
}

/// A page says how many records it visited, those included that it passed over
/// while records before them waited for their values, and which it ended with.
// spec: R-OBS-1
#[test]
fn a_page_says_how_many_records_it_visited() {
    let db = numbered(5000);
    let view = db.at(db.resolved_ts().unwrap()).unwrap();
    for index in [None, Some("all")] {
        // The even ones of a thousand, whose values lie apart.
        let mut req = ScanRequest::prefix("a", index, tuple![], 10);
        req.filters = (0..1000u64)
            .filter(|i| i.is_multiple_of(20))
            .map(|i| {
                on(
                    Some("by_t"),
                    Bound::Included(tuple![i]),
                    Bound::Included(tuple![i]),
                )
            })
            .reduce(|mut a, b| {
                a.any.extend(b.any);
                a
            })
            .into_iter()
            .collect();
        let mut returned = 0;
        let scanned = view
            .scan_each(&req, |_, r| {
                returned += 1;
                Ok(r.value.len())
            })
            .unwrap();
        assert!(scanned.cursor.is_some());
        assert_eq!(returned, 10);
        // 0, 20 and so on up to 180, with all between them.
        assert_eq!(scanned.visited, 181, "{index:?}");
    }
}
