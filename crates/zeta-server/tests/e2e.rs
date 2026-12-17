//! End-to-end tests: a real server on a real socket, driven by the client.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use zeta_client::Client;
use zeta_core::*;
use zeta_server::{Config, Server};

fn temp_path() -> std::path::PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "zeta-e2e-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ))
}

async fn start() -> (Server, Client) {
    let cfg = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        data: temp_path(),
        tick: Duration::from_millis(10),
        ..Config::default()
    };
    let server = Server::start(cfg).await.unwrap();
    let client = Client::connect(server.addr).await.unwrap();
    (server, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn basic_operations() {
    let (_server, c) = start().await;
    c.create_keyspace(
        "users",
        &[
            IndexDef::new("by_tenant", false),
            IndexDef::new("by_email", true),
        ],
    )
    .await
    .unwrap();
    let keys = vec![
        IndexKey::new("by_tenant", tuple![7u64, 1u64]),
        IndexKey::new("by_email", tuple!["a@x"]),
    ];
    let op = WriteOp::Put {
        keyspace: "users".into(),
        pk: tuple![1u64],
        value: b"alice".to_vec(),
        keys: Some(keys.clone()),
        cond: Some(Condition::NotExists),
    };
    let v1 = match c.write(&op).await.unwrap() {
        WriteOutcome::Written { version } => version,
        o => panic!("{o:?}"),
    };
    // Conditions are enforced and report the current version.
    assert_eq!(
        c.write(&op).await,
        Err(Error::ConditionFailed {
            current_version: Some(v1)
        })
    );
    let r = c.get("users", &tuple![1u64]).await.unwrap().unwrap();
    assert_eq!(r.value, b"alice");
    assert_eq!(r.version, v1);
    let r = c
        .get_by("users", "by_email", &tuple!["a@x"])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.pk, tuple![1u64]);
    // Add a key to an existing record without rewriting the value (R-DATA-9).
    c.write(&WriteOp::AddKeys {
        keyspace: "users".into(),
        pk: tuple![1u64],
        keys: vec![IndexKey::new("by_email", tuple!["alias@x"])],
        cond: None,
    })
    .await
    .unwrap();
    assert!(
        c.get_by("users", "by_email", &tuple!["alias@x"])
            .await
            .unwrap()
            .is_some()
    );
    // Unique constraint.
    let dup = WriteOp::Put {
        keyspace: "users".into(),
        pk: tuple![2u64],
        value: vec![],
        keys: Some(vec![IndexKey::new("by_email", tuple!["a@x"])]),
        cond: None,
    };
    assert!(matches!(
        c.write(&dup).await,
        Err(Error::UniqueViolation { .. })
    ));
    // Scan by tenant prefix.
    let page = c
        .scan(&ScanRequest::prefix(
            "users",
            Some("by_tenant"),
            tuple![7u64],
            10,
        ))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].key, tuple![7u64, 1u64]);
    assert_eq!(
        c.write(&WriteOp::Delete {
            keyspace: "users".into(),
            pk: tuple![1u64],
            cond: None
        })
        .await
        .unwrap(),
        WriteOutcome::Deleted { existed: true }
    );
    assert!(
        c.get_by("users", "by_email", &tuple!["a@x"])
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        c.get("nope", &tuple![1u64]).await,
        Err(Error::KeyspaceNotFound("nope".into()))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writers_all_land() {
    let (_server, c) = start().await;
    c.create_keyspace("k", &[]).await.unwrap();
    let mut tasks = Vec::new();
    for t in 0..32u64 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..100u64 {
                c.put("k", tuple![t, i], vec![1; 100]).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let mut n = 0;
    let mut req = ScanRequest {
        keyspace: "k".into(),
        index: None,
        start: std::ops::Bound::Unbounded,
        end: std::ops::Bound::Unbounded,
        reverse: false,
        limit: 1000,
        cursor: None,
    };
    loop {
        let page = c.scan(&req).await.unwrap();
        n += page.items.len();
        match page.cursor {
            Some(cur) => req.cursor = Some(cur),
            None => break,
        }
    }
    assert_eq!(n, 3200);
}

#[tokio::test(flavor = "multi_thread")]
async fn expired_requests_are_not_executed() {
    let (_server, c) = start().await;
    c.create_keyspace("k", &[]).await.unwrap();
    let fast = c.with_timeout(Duration::from_millis(1));
    // Flood the writer so some requests expire in the queue; every write
    // either lands or reports a deadline/overload error, never both.
    let mut tasks = Vec::new();
    for i in 0..2000u64 {
        let fast = fast.clone();
        tasks.push(tokio::spawn(async move {
            (i, fast.put("k", tuple![i], vec![0; 1000]).await)
        }));
    }
    for t in tasks {
        let (i, r) = t.await.unwrap();
        let stored = c.get("k", &tuple![i]).await.unwrap();
        match r {
            Ok(_) => assert!(stored.is_some(), "acknowledged write {i} missing"),
            // These promise the write was never executed (R-API-5).
            Err(Error::DeadlineExceeded) | Err(Error::Overloaded) => {
                assert!(
                    stored.is_none(),
                    "write {i} reported as not executed was applied"
                )
            }
            // Outcome unknown: either is fine.
            Err(Error::Unavailable(_)) => {}
            Err(e) => panic!("unexpected error {e}"),
        }
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn node_config(id: u64, peers: &BTreeMap<u64, String>, data: &std::path::Path) -> Config {
    Config {
        id,
        listen: peers[&id].parse().unwrap(),
        peers: peers.clone(),
        data: data.join(format!("n{id}")),
        tick: Duration::from_millis(10),
        ..Config::default()
    }
}

async fn wait_for_leader(nodes: &BTreeMap<u64, Server>) -> u64 {
    for _ in 0..500 {
        for (id, s) in nodes {
            if s.leader_id() == *id {
                return *id;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no leader elected");
}

async fn write_range(c: &Client, from: u64, to: u64) {
    let mut tasks = Vec::new();
    for i in from..to {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            c.put("k", tuple![i], i.to_be_bytes().to_vec()).await
        }));
    }
    for t in tasks {
        if let Err(e) = t.await.unwrap() {
            panic!("writing {from}..{to}: {e}");
        }
    }
}

/// Three nodes on real sockets. Losing the leader (a crash) and stopping
/// the next one gracefully both leave the cluster writable, and no
/// acknowledged write is lost.
// spec: R-HA-1, R-HA-3, R-HA-4, R-API-5
#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_survive_leader_loss() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(
            id,
            Server::start(node_config(id, &peers, &data)).await.unwrap(),
        );
    }
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 200).await;

    // Crash the leader; writes resume on a new one.
    let first = wait_for_leader(&nodes).await;
    nodes.remove(&first).unwrap().kill();
    let started = std::time::Instant::now();
    write_range(&c, 200, 400).await;
    eprintln!("writes resumed {:?} after the crash", started.elapsed());

    // The crashed node restarts from its data and catches up.
    nodes.insert(
        first,
        Server::start(node_config(first, &peers, &data))
            .await
            .unwrap(),
    );
    write_range(&c, 400, 500).await;

    // Stop the current leader gracefully: it hands off first.
    let second = wait_for_leader(&nodes).await;
    nodes.remove(&second).unwrap().stop().await;
    write_range(&c, 500, 600).await;

    for i in 0..600u64 {
        let r = c.get("k", &tuple![i]).await.unwrap();
        assert_eq!(
            r.map(|r| r.value),
            Some(i.to_be_bytes().to_vec()),
            "record {i}"
        );
    }
}

/// A transfer between two accounts as a transaction: read the balances with
/// their versions, then commit both updates on the condition that neither
/// changed. A transaction whose condition fails changes nothing and says
/// which condition failed.
// spec: R-TXN-1, R-TXN-3, R-TXN-4, R-TXN-8
#[tokio::test(flavor = "multi_thread")]
async fn transactions_are_all_or_nothing() {
    let (_server, c) = start().await;
    c.create_keyspace("accounts", &[]).await.unwrap();
    let a = c
        .put("accounts", tuple![1u64], 100u64.to_be_bytes())
        .await
        .unwrap();
    let b = c
        .put("accounts", tuple![2u64], 0u64.to_be_bytes())
        .await
        .unwrap();
    let put = |pk: u64, balance: u64| WriteOp::Put {
        keyspace: "accounts".into(),
        pk: tuple![pk],
        value: balance.to_be_bytes().to_vec(),
        keys: None,
        cond: None,
    };
    let when = |pk: u64, version: u64| TxnCondition {
        keyspace: "accounts".into(),
        target: Target::Pk(tuple![pk]),
        cond: Condition::VersionIs(version),
    };
    let transfer = Txn {
        conditions: vec![when(1, a), when(2, b)],
        ops: vec![put(1, 70), put(2, 30)],
    };
    let TxnOutcome::Committed(out) = c.txn(&transfer).await.unwrap() else {
        panic!("the transfer should commit");
    };
    assert_eq!(out.len(), 2);
    // The same transfer again: its conditions now fail, both of them.
    match c.txn(&transfer).await.unwrap() {
        TxnOutcome::Aborted(failed) => {
            let parts: Vec<_> = failed.iter().map(|(p, _)| *p).collect();
            assert_eq!(parts, vec![TxnPart::Condition(0), TxnPart::Condition(1)]);
            assert!(matches!(
                failed[0].1,
                Error::ConditionFailed {
                    current_version: Some(_)
                }
            ));
        }
        o => panic!("expected an abort, got {o:?}"),
    }
    // A failing operation aborts everything before it too.
    let bad = Txn {
        conditions: vec![],
        ops: vec![
            put(1, 0),
            WriteOp::Delete {
                keyspace: "accounts".into(),
                pk: tuple![9u64],
                cond: Some(Condition::Exists),
            },
        ],
    };
    match c.txn(&bad).await.unwrap() {
        TxnOutcome::Aborted(failed) => assert_eq!(failed[0].0, TxnPart::Op(1)),
        o => panic!("expected an abort, got {o:?}"),
    }
    let balance = |r: Option<Record>| u64::from_be_bytes(r.unwrap().value.try_into().unwrap());
    assert_eq!(balance(c.get("accounts", &tuple![1u64]).await.unwrap()), 70);
    assert_eq!(balance(c.get("accounts", &tuple![2u64]).await.unwrap()), 30);
}

/// A transaction over the size limit, or an empty one, is refused as a
/// request, not aborted, and changes nothing.
// spec: R-DATA-8, R-TXN-8
#[tokio::test(flavor = "multi_thread")]
async fn malformed_transactions_are_refused() {
    let (_server, c) = start().await;
    c.create_keyspace("k", &[]).await.unwrap();
    let put = |pk: u64| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![pk],
        value: vec![1],
        keys: None,
        cond: None,
    };
    let exists = |pk: u64| TxnCondition {
        keyspace: "k".into(),
        target: Target::Pk(tuple![pk]),
        cond: Condition::NotExists,
    };
    // Exactly at the limit: conditions and operations count together.
    let at_limit = Txn {
        conditions: (0..56).map(exists).collect(),
        ops: (0..200).map(put).collect(),
    };
    assert!(matches!(
        c.txn(&at_limit).await.unwrap(),
        TxnOutcome::Committed(_)
    ));
    let over = Txn {
        conditions: (0..57).map(exists).collect(),
        ops: (1000..1200).map(put).collect(),
    };
    assert!(matches!(c.txn(&over).await, Err(Error::LimitExceeded(_))));
    assert!(matches!(
        c.txn(&Txn::default()).await,
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(c.get("k", &tuple![1000u64]).await.unwrap(), None);
}
