//! What applications store is limited only by what the formats hold
//! (SPEC §2.3): as much goes in, comes out, and survives a restart, and
//! more is refused.

mod common;

use common::*;
use std::ops::Bound;
use std::sync::Arc;
use zeta_core::limits::*;
use zeta_core::model::Model;
use zeta_core::vfs::SimVfs;
use zeta_core::*;

/// A database and the model, which every write goes to alike.
struct Pair {
    vfs: SimVfs,
    db: Db,
    model: Model,
}

impl Pair {
    fn new() -> Pair {
        let vfs = SimVfs::new();
        let db = open(&vfs);
        let mut model = Model::new();
        setup(&db, &mut model);
        Pair { vfs, db, model }
    }

    fn write(&mut self, op: WriteOp) -> Result<WriteOutcome> {
        let got = self
            .db
            .write_batch(std::slice::from_ref(&op))
            .unwrap()
            .remove(0);
        let want = self.model.apply(&op);
        assert!(same(&got, &want), "{got:?}, not {want:?}");
        got
    }

    fn reopen(&mut self) {
        self.db.checkpoint().unwrap();
        while self.db.background_work().unwrap() {}
        self.db = open(&self.vfs);
    }

    fn check(&self, index: Option<&str>, reverse: bool) -> usize {
        let mut req = ScanRequest {
            keyspace: "a".into(),
            index: index.map(Into::into),
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            reverse,
            limit: u32::MAX,
            cursor: None,
            filters: vec![],
        };
        let want = self.model.scan_all(&req).unwrap();
        let mut got = Vec::new();
        loop {
            let page = self.db.scan(&req).unwrap();
            got.extend(page.items);
            req.cursor = page.cursor;
            if req.cursor.is_none() {
                break;
            }
        }
        assert!(got == want, "{} items, not {}", got.len(), want.len());
        got.len()
    }
}

fn open(vfs: &SimVfs) -> Db {
    let opts = DbOptions {
        memtable_bytes: 1 << 20,
        ..DbOptions::default()
    };
    Db::open(Arc::new(vfs.clone()), "state", opts).unwrap()
}

/// A key that takes `len` bytes encoded, `last` telling it from others.
fn key(len: usize, last: u8) -> Tuple {
    let empty = tuple![vec![1u8]].encode().len() - 1;
    let mut bytes = vec![1u8; len - empty];
    *bytes.last_mut().unwrap() = last;
    let t = tuple![bytes];
    assert_eq!(t.encode().len(), len);
    t
}

fn put(pk: Tuple, keys: Vec<IndexKey>) -> WriteOp {
    WriteOp::Put {
        keyspace: "a".into(),
        pk,
        value: b"v".to_vec(),
        keys: Some(keys),
        cond: None,
        ttl_ms: None,
    }
}

// spec: R-DATA-8, R-API-1
#[test]
fn the_longest_keys_can_be_used() {
    let mut p = Pair::new();
    let long = |last| key(MAX_KEY_BYTES, last);
    let refused = Err(Error::LimitExceeded("key size"));
    assert_eq!(p.write(put(key(MAX_KEY_BYTES + 1, 1), vec![])), refused);
    let over = IndexKey::new("uniq", key(MAX_KEY_BYTES + 1, 1));
    assert_eq!(p.write(put(tuple![1u64], vec![over])), refused);
    for i in 1..=100u8 {
        let keys = vec![
            IndexKey::new("uniq", long(i)),
            IndexKey::new("by_t", long(i / 2 + 1)),
        ];
        p.write(put(long(i), keys)).unwrap();
    }
    p.write(WriteOp::Delete {
        keyspace: "a".into(),
        pk: long(7),
        cond: None,
    })
    .unwrap();
    for _ in 0..2 {
        for index in [None, Some("uniq"), Some("by_t")] {
            for reverse in [false, true] {
                assert_eq!(p.check(index, reverse), 99);
            }
        }
        let got = p.db.get_by("a", "uniq", &long(9)).unwrap();
        assert_eq!(got, p.model.get_by("a", "uniq", &long(9)).unwrap());
        p.db.check_changes().unwrap();
        p.reopen();
    }
}

/// As many index keys as a record holds, put at once or added to others,
/// and in reasonable time.
// spec: R-DATA-8, R-API-1
#[test]
fn a_record_may_have_as_many_keys_as_it_holds() {
    let mut p = Pair::new();
    let keys = |from: usize, n: usize| -> Vec<IndexKey> {
        let k = |i| IndexKey::new("by_t", tuple![i as u64]);
        (from..from + n).map(k).collect()
    };
    let refused = Err(Error::LimitExceeded("keys per record"));
    let most = MAX_KEYS_PER_RECORD;
    assert_eq!(p.write(put(tuple![1u64], keys(0, most + 1))), refused);
    p.write(put(tuple![1u64], keys(0, most - 1))).unwrap();
    let add = |keys| WriteOp::AddKeys {
        keyspace: "a".into(),
        pk: tuple![1u64],
        keys,
        cond: None,
    };
    assert_eq!(p.write(add(keys(most, 2))), refused);
    p.write(add(keys(most, 1))).unwrap();
    p.reopen();
    let r = p.db.get("a", &tuple![1u64]).unwrap();
    assert_eq!(r.as_ref().unwrap().keys.len(), most);
    assert_eq!(r, p.model.get("a", &tuple![1u64]).unwrap());
    p.write(WriteOp::RemoveKeys {
        keyspace: "a".into(),
        pk: tuple![1u64],
        keys: keys(1, most),
        cond: None,
    })
    .unwrap();
    assert_eq!(p.check(Some("by_t"), false), 1);
}

/// As many indexes as there are ids, and names as long as can be.
// spec: R-DATA-8, R-DATA-7
#[test]
fn a_keyspace_may_have_as_many_indexes_as_there_are_ids() {
    let vfs = SimVfs::new();
    let db = open(&vfs);
    let index = |i: usize| IndexDef {
        name: format!("i{i}"),
        unique: false,
    };
    let refused = Err(Error::LimitExceeded("indexes per keyspace"));
    let most = MAX_INDEXES_PER_KEYSPACE;
    let mut all: Vec<IndexDef> = (0..=most).map(index).collect();
    assert_eq!(db.create_keyspace("k", &all), refused);
    all.truncate(most - 1);
    let name = "n".repeat(MAX_NAME_BYTES);
    let long = Err(Error::LimitExceeded("name length"));
    assert_eq!(db.create_keyspace(&format!("{name}n"), &all), long);
    db.create_keyspace(&name, &all).unwrap();
    db.create_index(&name, &index(most)).unwrap();
    assert_eq!(db.create_index(&name, &index(most + 1)), refused);
    db.checkpoint().unwrap();
    while db.background_work().unwrap() {}
    let db = open(&vfs);
    let last = format!("i{most}");
    let op = WriteOp::Put {
        keyspace: name.clone(),
        pk: tuple![1u64],
        value: vec![],
        keys: Some(vec![IndexKey::new(&last, tuple![2u64])]),
        cond: None,
        ttl_ms: None,
    };
    db.write_batch(&[op]).unwrap().remove(0).unwrap();
    let r = db.get(&name, &tuple![1u64]).unwrap().unwrap();
    assert_eq!(r.keys, vec![IndexKey::new(&last, tuple![2u64])]);
}

/// A transaction and a page may be as large as anyone asks: a page only
/// ends early.
// spec: R-DATA-8, R-API-4, R-TXN-1
#[test]
fn transactions_and_pages_have_no_count_of_their_own() {
    let mut p = Pair::new();
    let n = 50_000u64;
    let txn = Txn {
        conditions: vec![],
        ops: (0..n).map(|i| put(tuple![i], vec![])).collect(),
    };
    let got = p.db.write_txn(&txn);
    assert!(same_txn(&got, &p.model.apply_txn(&txn)));
    assert_eq!(p.check(None, false), n as usize);
    let pks: Vec<Tuple> = (0..2 * n).map(|i| tuple![i]).collect();
    let mut read = 0;
    while read < pks.len() {
        let (page, _) = p.db.get_many_ts("a", &pks[read..], MAX_SCAN_BYTES).unwrap();
        assert!(!page.is_empty() && page.len() < pks.len(), "a bounded page");
        for (i, r) in (read as u64..).zip(&page) {
            assert_eq!(r.is_some(), i < n);
        }
        read += page.len();
    }
}

/// Keys in as many indexes, found by name in no particular order.
// spec: R-DATA-8
#[test]
fn a_record_may_have_a_key_in_every_index() {
    let vfs = SimVfs::new();
    let db = open(&vfs);
    let name = |i: usize| format!("i{}", i * 7919 % MAX_INDEXES_PER_KEYSPACE);
    let all: Vec<IndexDef> = (0..MAX_INDEXES_PER_KEYSPACE)
        .map(|i| IndexDef {
            name: name(i),
            unique: i % 2 == 0,
        })
        .collect();
    db.create_keyspace("a", &all).unwrap();
    let mut keys: Vec<IndexKey> = (0..all.len())
        .map(|i| IndexKey::new(format!("i{i}"), tuple![i as u64]))
        .collect();
    let op = put(tuple![1u64], keys.clone());
    db.write_batch(&[op]).unwrap().remove(0).unwrap();
    keys.sort();
    let mut got = db.get("a", &tuple![1u64]).unwrap().unwrap().keys;
    got.sort();
    assert!(got == keys);
}

/// A record's index keys count with the primary key, which each of their
/// index entries repeats.
// spec: R-DATA-8
#[test]
fn the_keys_of_a_record_have_a_size_together() {
    let mut p = Pair::new();
    let pk = key(MAX_KEY_BYTES, 1);
    let n = MAX_KEY_SET_BYTES / MAX_KEY_BYTES + 1;
    let keys: Vec<IndexKey> = (0..n)
        .map(|i| IndexKey::new("by_t", tuple![i as u64]))
        .collect();
    let refused = Err(Error::LimitExceeded("keys per record"));
    assert_eq!(p.write(put(pk.clone(), keys.clone())), refused);
    p.write(put(tuple![1u64], keys)).unwrap();
}

/// A small transaction cannot make each replica rewrite or read many large
/// records in one commit; one that carries as much itself may.
// spec: R-TXN-1, R-LAT-2
#[test]
fn a_transaction_does_a_bounded_amount_of_work() {
    const LARGE: usize = 16 << 20;
    let vfs = SimVfs::new();
    let db = open(&vfs);
    db.create_keyspace("a", &[]).unwrap();
    let large = |i: u64| WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![i],
        value: vec![i as u8; LARGE],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let ttl = |i: u64| WriteOp::SetTtl {
        keyspace: "a".into(),
        pk: tuple![i % 2],
        ttl_ms: Some(1_000_000 + i),
        cond: None,
    };
    let exists = |i: u64| TxnCondition {
        keyspace: "a".into(),
        target: Target::Pk(tuple![i % 2]),
        cond: Condition::Exists,
    };
    let run = |conditions, ops| db.write_txn(&Txn { conditions, ops }).unwrap();
    let carried = (MAX_TXN_WRITTEN_BYTES / LARGE) as u64 + 2;
    let done = run(vec![], (0..carried).map(large).collect());
    assert!(matches!(done, TxnOutcome::Committed(o) if o.len() == carried as usize));
    let before = db.get("a", &tuple![0u64]).unwrap();
    let over = |r| match r {
        TxnOutcome::Aborted(f) => {
            assert_eq!(f.len(), 1);
            assert_eq!(f[0].1, Error::LimitExceeded("transaction size"));
            f[0].0
        }
        r => panic!("{r:?}"),
    };
    let part = over(run(vec![], (0..1000).map(ttl).collect()));
    assert_eq!(part, TxnPart::Op(MAX_TXN_WRITTEN_BYTES / LARGE));
    assert_eq!(db.get("a", &tuple![0u64]).unwrap(), before);
    let part = over(run((0..1000).map(exists).collect(), vec![]));
    assert_eq!(part, TxnPart::Condition(MAX_TXN_READ_BYTES / LARGE));
    let done = run((0..30).map(exists).collect(), (0..20).map(ttl).collect());
    assert!(matches!(done, TxnOutcome::Committed(_)));
}
