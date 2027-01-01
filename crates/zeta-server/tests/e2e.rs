//! End-to-end tests: a real server on a real socket, driven by the client.

use std::collections::{BTreeMap, BTreeSet};
use std::future::IntoFuture;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

// Most tests check what the protocol means, with the client in its terms.
use zeta_client::raw::{Client, Node};
use zeta_core::*;
use zeta_server::{Config, Server};

mod ports;
use ports::free_port;

fn temp_path() -> std::path::PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "zeta-e2e-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ))
}

fn single_node_config() -> Config {
    Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        data: temp_path(),
        tick: Duration::from_millis(10),
        // One besides the meta group: enough unless a test needs more.
        groups: 1,
        ..Config::default()
    }
}

async fn start() -> (Server, Client) {
    let server = Server::start(single_node_config()).await.unwrap();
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
        ttl_ms: None,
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
        ttl_ms: None,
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

/// The log on a volume of its own (`log_dir`): its segments go there, not
/// to the data directory, and a node killed mid-stream restarts from the
/// two with every acknowledged write.
// spec: R-STOR-3, R-K8S-4
#[tokio::test(flavor = "multi_thread")]
async fn the_log_can_live_in_its_own_directory() {
    let cfg = Config {
        log_dir: Some(temp_path()),
        ..single_node_config()
    };
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 300).await;
    server.kill();
    let names = |dir: &std::path::Path| -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    };
    let log_dir = cfg.log_dir.clone().unwrap();
    assert!(names(&log_dir).iter().any(|n| n.starts_with("raft-")));
    assert!(!names(&log_dir).iter().any(|n| n.starts_with("state")));
    assert!(!names(&cfg.data).iter().any(|n| n.starts_with("raft-")));

    let server = Server::start(cfg).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    write_range(&c, 300, 400).await;
    for i in 0..400u64 {
        let r = c.get("k", &tuple![i]).await.unwrap();
        assert_eq!(
            r.map(|r| r.value),
            Some(i.to_be_bytes().to_vec()),
            "record {i}"
        );
    }
}

/// Directories that do not belong together are refused, rather than
/// started on with votes or acknowledged writes forgotten.
// spec: R-STOR-3, R-HA-1
#[tokio::test(flavor = "multi_thread")]
async fn a_log_directory_that_does_not_match_is_refused() {
    let refused = |r: Result<Server, Error>| match r {
        Err(Error::InvalidArgument(m)) => m,
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("started"),
    };
    // An existing node, its log in its data directory, given `log_dir`.
    let cfg = single_node_config();
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    server.kill();
    let moved = Config {
        log_dir: Some(temp_path()),
        ..cfg.clone()
    };
    let m = refused(Server::start(moved).await);
    assert!(m.contains("holds log segments"), "{m}");

    // A node with its log apart, then either directory lost.
    let cfg = Config {
        log_dir: Some(temp_path()),
        ..single_node_config()
    };
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    server.kill();
    let lost_log = Config {
        log_dir: Some(temp_path()),
        ..cfg.clone()
    };
    let m = refused(Server::start(lost_log).await);
    assert!(m.contains("no log"), "{m}");
    let lost_data = Config {
        data: temp_path(),
        ..cfg.clone()
    };
    let m = refused(Server::start(lost_data).await);
    assert!(m.contains("no state"), "{m}");
    // Both together still start.
    Server::start(cfg.clone()).await.unwrap().kill();
    // Another node's log, though each directory holds a valid store.
    let other = Config {
        log_dir: Some(temp_path()),
        ..single_node_config()
    };
    let server = Server::start(other.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    server.kill();
    let swapped = Config {
        log_dir: other.log_dir.clone(),
        ..cfg.clone()
    };
    let m = refused(Server::start(swapped).await);
    assert!(m.contains("not one node's"), "{m}");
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
        filters: vec![],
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
            Err(Error::DeadlineExceeded | Error::Overloaded { .. } | Error::Unavailable(_)) => {
                assert!(
                    stored.is_none(),
                    "write {i} reported as not executed was applied"
                )
            }
            // Outcome unknown: either is fine.
            Err(Error::UnknownOutcome(_)) => {}
            Err(e) => panic!("unexpected error {e}"),
        }
    }
}

fn node_config(id: u64, peers: &BTreeMap<u64, String>, data: &std::path::Path) -> Config {
    Config {
        id,
        listen: peers[&id].parse().unwrap(),
        peers: peers.clone(),
        data: data.join(format!("n{id}")),
        tick: Duration::from_millis(10),
        // One besides the meta group: enough unless a test needs more.
        groups: 1,
        ..Config::default()
    }
}

/// The addresses of a cluster of three, and the directory for their data.
fn three_peers() -> (BTreeMap<u64, String>, std::path::PathBuf) {
    let peers = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    (peers, temp_path())
}

/// The group the first keyspace goes to: the lowest besides the meta group.
const FIRST: u32 = 1;

/// The leader of the first keyspace's group once it has settled on the node
/// it prefers (R-PART-5), so that it does not move during a test. For a
/// cluster of three, all up.
async fn wait_for_settled_leader(nodes: &BTreeMap<u64, Server>) -> u64 {
    let preferred = 2;
    for _ in 0..3000 {
        if nodes.values().all(|s| s.leader_of(FIRST) == preferred) {
            return preferred;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the leader never settled on node {preferred}");
}

/// The leader of the first keyspace's group.
async fn wait_for_leader(nodes: &BTreeMap<u64, Server>) -> u64 {
    wait_for_leader_of(nodes, FIRST).await
}

/// The leader of `group`, once it has one. A candidate and then its voter
/// sync to disk before a vote counts, and elections here time out after 100
/// to 200 ms: while a busy machine's syncs take about that long, hardly any
/// succeeds. So this waits far longer than an election takes, for such a
/// spell to pass.
async fn wait_for_leader_of(nodes: &BTreeMap<u64, Server>, group: u32) -> u64 {
    for _ in 0..3000 {
        for (id, s) in nodes {
            if s.leader_of(group) == *id {
                return *id;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no leader elected for group {group}");
}

/// Start a node right after killing it. A kill stops the old node's
/// tasks, which release its ports once they next run: until then, the
/// port is still taken.
async fn start_again(cfg: impl Fn() -> Config) -> Server {
    for _ in 0..100 {
        match Server::start(cfg()).await {
            Err(zeta_core::Error::Unavailable(e)) if e.contains("in use") => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            r => return r.unwrap(),
        }
    }
    panic!("the killed node's port stayed in use");
}

/// Start nodes at once, as a StatefulSet does: a node with empty data
/// waits for every peer before founding the cluster (E-0114).
async fn start_nodes(cfgs: Vec<(u64, Config)>) -> BTreeMap<u64, Server> {
    let mut starts = Starts::new();
    for (id, cfg) in cfgs {
        start_soon(&mut starts, id, cfg);
    }
    started(starts).await
}

/// Nodes that are starting, by their ids.
type Starts = tokio::task::JoinSet<(u64, zeta_core::Result<Server>)>;

fn start_soon(starts: &mut Starts, id: u64, cfg: Config) {
    starts.spawn(async move { (id, Server::start(cfg).await) });
}

/// The nodes once all have started. Panics as soon as one fails to: the
/// others may wait for it for ever.
async fn started(mut starts: Starts) -> BTreeMap<u64, Server> {
    let mut nodes = BTreeMap::new();
    while let Some(start) = starts.join_next().await {
        let (id, node) = start.unwrap();
        let node = node.unwrap_or_else(|e| panic!("node {id} did not start: {e}"));
        nodes.insert(id, node);
    }
    nodes
}

/// A node that cannot start fails its test, rather than leaving the test to
/// wait for the others, which wait for that node.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_cannot_start_fails_its_test() {
    let (peers, data) = three_peers();
    let _taken = std::net::TcpListener::bind(&peers[&2]).unwrap();
    let starts = peers.keys().map(|&id| (id, node_config(id, &peers, &data)));
    let nodes = tokio::spawn(start_nodes(starts.collect()));
    let ended = tokio::time::timeout(Duration::from_secs(20), nodes).await;
    let Err(e) = ended.expect("start_nodes hangs") else {
        panic!("a node started on a port that is taken");
    };
    let why = e.into_panic().downcast::<String>().unwrap();
    assert!(why.starts_with("node 2 did not start"), "{why}");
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
    let mut starts = Vec::new();
    for id in 1..=3 {
        starts.push((id, node_config(id, &peers, &data)));
    }
    let mut nodes = start_nodes(starts).await;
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
        ttl_ms: None,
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

/// With a size to keep deletions within, and no time, a node says what they
/// take and that they are kept for as long as they fit.
// spec: R-CDC-5, R-K8S-4
#[tokio::test(flavor = "multi_thread")]
async fn a_node_knows_how_much_its_deletions_take() {
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        cdc_retention_bytes: Some(1 << 20),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 100).await;
    let everything = std::ops::Bound::Unbounded;
    c.delete_range("k", everything.clone(), everything)
        .await
        .unwrap();
    let admin = server.admin_addr.unwrap();
    let mut taken = 0;
    for _ in 0..200 {
        let (_, page) = admin_get(admin, "/metrics").await;
        assert!(metric(&page, "zeta_change_feed_oldest_deletion_seconds") < 120);
        taken = metric(&page, "zeta_change_feed_deletion_bytes");
        if taken > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!((100 * 40..100 * 200).contains(&taken), "{taken}");
}

/// How long a client waits is for it to say: a request without a deadline is
/// refused.
// spec: R-API-3
#[tokio::test(flavor = "multi_thread")]
async fn a_request_needs_a_deadline() {
    use zeta_proto::pb;
    let (server, c) = start().await;
    // The client tries again until the group has a leader. The raw request
    // below does not.
    let missing = c.get("k", &tuple![1u64]).await;
    assert_eq!(missing.unwrap_err(), Error::KeyspaceNotFound("k".into()));
    let mut s = tokio::net::TcpStream::connect(server.addr).await.unwrap();
    let mut req = pb::Request {
        timeout_ms: 0,
        op: Some(pb::request::Op::Get(pb::GetRequest {
            keyspace: "k".into(),
            pk: Some(zeta_proto::tuple_to_pb(&tuple![1u64])),
        })),
        ..Default::default()
    };
    let error_of = |r: pb::Response| match r.result {
        Some(pb::response::Result::Error(e)) => zeta_proto::error_from_pb(e),
        r => panic!("not an error: {r:?}"),
    };
    let refused = raw_request(&mut s, &req, false).await;
    assert!(matches!(error_of(refused), Error::InvalidArgument(e) if e.contains("timeout")),);
    req.timeout_ms = 5000;
    let answered = raw_request(&mut s, &req, false).await;
    assert_eq!(error_of(answered), Error::KeyspaceNotFound("k".into()));
}

/// An empty transaction is refused as a request, not aborted. One may have
/// as many conditions and operations as a request holds.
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
        ttl_ms: None,
    };
    let exists = |pk: u64| TxnCondition {
        keyspace: "k".into(),
        target: Target::Pk(tuple![pk]),
        cond: Condition::NotExists,
    };
    // As many conditions and operations as fit in a request.
    let large = Txn {
        conditions: (0..200).map(exists).collect(),
        ops: (0..20_000).map(put).collect(),
    };
    assert!(matches!(
        c.txn(&large).await.unwrap(),
        TxnOutcome::Committed(o) if o.len() == 20_000
    ));
    assert!(matches!(
        c.txn(&Txn::default()).await,
        Err(Error::InvalidArgument(_))
    ));
}

fn in_session(session: u128, seq: u64) -> Option<zeta_proto::pb::Origin> {
    let session = zeta_proto::session_to_pb(session);
    Some(zeta_proto::pb::Origin { session, seq })
}

/// One request over a raw connection, as a client that controls its own
/// session and sequence numbers would send it.
async fn raw_call(
    addr: std::net::SocketAddr,
    origin: Option<zeta_proto::pb::Origin>,
    op: zeta_proto::pb::request::Op,
) -> zeta_proto::pb::Response {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    raw_call_on(&mut s, origin, op).await
}

async fn raw_call_on(
    s: &mut tokio::net::TcpStream,
    origin: Option<zeta_proto::pb::Origin>,
    op: zeta_proto::pb::request::Op,
) -> zeta_proto::pb::Response {
    raw_call_flags(s, origin, op, false).await
}

async fn raw_call_flags(
    s: &mut tokio::net::TcpStream,
    origin: Option<zeta_proto::pb::Origin>,
    op: zeta_proto::pb::request::Op,
    no_forward: bool,
) -> zeta_proto::pb::Response {
    use zeta_proto::pb;
    let req = pb::Request {
        timeout_ms: 5000,
        origin,
        op: Some(op),
        ..Default::default()
    };
    raw_request(s, &req, no_forward).await
}

async fn raw_request(
    s: &mut tokio::net::TcpStream,
    req: &zeta_proto::pb::Request,
    no_forward: bool,
) -> zeta_proto::pb::Response {
    use tokio::io::AsyncWriteExt;
    let mut out = bytes::BytesMut::new();
    zeta_proto::request_frame(&mut out, 1, no_forward, req.clone());
    s.write_all(&out).await.unwrap();
    let r = raw_response(s).await;
    assert_eq!(r.id, 1);
    r
}

async fn raw_response(s: &mut tokio::net::TcpStream) -> zeta_proto::pb::Response {
    use prost::Message;
    use tokio::io::AsyncReadExt;
    use zeta_proto::{self as wire, pb};
    // The frame's tag, its length as a varint, then the frame.
    let mut prefix = wire::FramePrefix::default();
    let len = loop {
        if let Some(n) = prefix.push(s.read_u8().await.unwrap()).unwrap() {
            break n as usize;
        }
    };
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).await.unwrap();
    match pb::Frame::decode(&body[..]).unwrap().body {
        Some(pb::frame::Body::Response(r)) => r,
        b => panic!("not a response: {b:?}"),
    }
}

/// While a connection has as many requests in hand as it may, the node reads
/// nothing from it, so no question either. It says by itself that it is there.
// spec: R-HA-3, R-WIRE-1
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_reads_no_further_says_that_it_is_there() {
    use tokio::io::AsyncWriteExt;
    use zeta_proto::{self as wire, pb};
    let (peers, data) = three_peers();
    let cfg = |id| Config {
        max_inflight_per_conn: 1,
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let leader = wait_for_settled_leader(&nodes).await;
    let node = nodes.remove(&leader).unwrap();
    let c = Client::connect(node.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    // Alone it commits nothing, and writes wait until it is too late.
    for (_, n) in nodes {
        n.kill();
    }
    let mut s = tokio::net::TcpStream::connect(node.addr).await.unwrap();
    let mut out = bytes::BytesMut::new();
    for id in 1..=2u64 {
        let put = wire::write_op_to_pb(&WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![id],
            value: vec![1],
            keys: None,
            cond: None,
            ttl_ms: None,
        });
        let req = pb::Request {
            timeout_ms: 1500,
            op: Some(put),
            ..Default::default()
        };
        wire::request_frame(&mut out, id, false, req);
    }
    s.write_all(&out).await.unwrap();
    let mut signs = 0;
    loop {
        let r = raw_response(&mut s).await;
        if r.id > 0 {
            break;
        }
        assert_eq!(r.result, None);
        signs += 1;
    }
    // The first write has 1.5 s.
    assert!((2..=6).contains(&signs), "{signs} signs of life");
    node.kill();
}

/// A write sent twice in a session with the same sequence number, as a
/// retry after a lost answer would be, is applied once: the retry gets the
/// first answer, even though it carries another value. A write in a session
/// never registered is refused unexecuted.
// spec: R-API-6, R-API-5
#[tokio::test(flavor = "multi_thread")]
async fn a_retried_write_is_applied_once() {
    use zeta_proto::{self as wire, pb};
    let (server, c) = start().await;
    c.create_keyspace("k", &[]).await.unwrap();
    let session = 0x5eed_u128;
    let put = |v: u8| {
        wire::write_op_to_pb(&WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![1u64],
            value: vec![v],
            keys: None,
            cond: None,
            ttl_ms: None,
        })
    };
    let unregistered = raw_call(server.addr, in_session(session, 0), put(1)).await;
    let Some(pb::response::Result::Error(e)) = unregistered.result else {
        panic!("{unregistered:?}");
    };
    assert_eq!(wire::error_from_pb(e), Error::SessionExpired);
    assert_eq!(c.get("k", &tuple![1u64]).await.unwrap(), None);

    let register = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
        keyspace: "k".into(),
        session: wire::session_to_pb(session),
    });
    for _ in 0..2 {
        let r = raw_call(server.addr, None, register.clone()).await;
        assert!(
            matches!(r.result, Some(pb::response::Result::Ok(_))),
            "{r:?}"
        );
    }
    let o = in_session(session, 7);
    let first = raw_call(server.addr, o.clone(), put(1)).await;
    let retry = raw_call(server.addr, o.clone(), put(2)).await;
    assert!(matches!(first.result, Some(pb::response::Result::Write(_))));
    // The answer, with the group's timestamp then: no earlier (R-CONS-6).
    assert_eq!(
        first.result, retry.result,
        "the retry gets the first answer"
    );
    assert!(retry.ts >= first.ts);
    let rec = c.get("k", &tuple![1u64]).await.unwrap().unwrap();
    assert_eq!(rec.value, vec![1]);
    // The next sequence number is a new request.
    let next = raw_call(server.addr, in_session(session, 8), put(3)).await;
    assert_ne!(next, first);
    assert_eq!(
        c.get("k", &tuple![1u64]).await.unwrap().unwrap().value,
        vec![3]
    );
}

/// Writes in flight while the leader crashes: the client retries each one
/// in its session, so every write succeeds, and none runs twice. A write
/// that ran twice would fail its `NotExists` condition on the second run.
// spec: R-API-6, R-API-5, R-HA-3
#[tokio::test(flavor = "multi_thread")]
async fn writes_in_flight_survive_a_leader_crash_exactly_once() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let mut starts = Vec::new();
    for id in 1..=3 {
        starts.push((id, node_config(id, &peers, &data)));
    }
    let mut nodes = start_nodes(starts).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds)
        .await
        .unwrap()
        .with_timeout(Duration::from_secs(10));
    c.create_keyspace("k", &[]).await.unwrap();
    let mut tasks = Vec::new();
    for t in 0..32u64 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..40u64 {
                let op = WriteOp::Put {
                    keyspace: "k".into(),
                    pk: tuple![t, i],
                    value: vec![1],
                    keys: None,
                    cond: Some(Condition::NotExists),
                    ttl_ms: None,
                };
                c.write(&op).await.map_err(|e| format!("{t}/{i}: {e}"))?;
            }
            Ok::<_, String>(())
        }));
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    let leader = wait_for_leader(&nodes).await;
    nodes.remove(&leader).unwrap().kill();
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    for t in 0..32u64 {
        for i in 0..40u64 {
            assert!(c.get("k", &tuple![t, i]).await.unwrap().is_some());
        }
    }
}

/// More writes in flight on one client than a session's reply window: the
/// client holds back the newest until the oldest are answered, and all of
/// them succeed.
// spec: R-API-6
#[tokio::test(flavor = "multi_thread")]
async fn more_writes_in_flight_than_the_window() {
    let (_server, c) = start().await;
    let c = c.with_timeout(Duration::from_secs(30));
    c.create_keyspace("k", &[]).await.unwrap();
    let n = 3 * zeta_core::limits::SESSION_WINDOW;
    let mut tasks = Vec::new();
    for i in 0..n {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            c.put("k", tuple![i], i.to_be_bytes()).await
        }));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    for i in 0..n {
        let r = c.get("k", &tuple![i]).await.unwrap().unwrap();
        assert_eq!(r.value, i.to_be_bytes());
    }
}

/// A client whose session was evicted registers a new one by itself and
/// its write goes through, since the refused attempt never ran; a batch of
/// writes too.
// spec: R-API-6, R-API-8
#[tokio::test(flavor = "multi_thread")]
async fn a_client_recovers_from_an_evicted_session() {
    use zeta_proto::{self as wire, pb};
    let (server, c) = start().await;
    c.create_keyspace("k", &[]).await.unwrap();
    c.put("k", tuple![0u64], [0]).await.unwrap();
    let batches = Client::connect(server.addr).await.unwrap();
    batches.put("k", tuple![0u64], [0]).await.unwrap();
    // Register enough other sessions to evict both clients'.
    let mut tasks = Vec::new();
    let per = zeta_core::limits::MAX_SESSIONS as u128 / 64;
    for t in 0..64u128 {
        let addr = server.addr;
        tasks.push(tokio::spawn(async move {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            for i in 0..per {
                let op = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
                    keyspace: "k".into(),
                    session: wire::session_to_pb((1 << 100) + t * per + i),
                });
                let r = raw_call_on(&mut s, None, op).await;
                assert!(
                    matches!(r.result, Some(pb::response::Result::Ok(_))),
                    "{r:?}"
                );
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    c.put("k", tuple![1u64], [1]).await.unwrap();
    assert_eq!(c.get("k", &tuple![1u64]).await.unwrap().unwrap().value, [1]);
    let ops: Vec<WriteOp> = (2..5u64)
        .map(|i| WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![i],
            value: vec![i as u8],
            keys: None,
            cond: None,
            ttl_ms: None,
        })
        .collect();
    for r in batches.batch(&ops).await {
        assert!(r.is_ok(), "{r:?}");
    }
    assert!(c.get("k", &tuple![4u64]).await.unwrap().is_some());
}

/// Balances as numbers: a deposit creates the account, then transfers are
/// transactions of two adds with no read and no version condition. The
/// transfer that would overdraw aborts with the balance it found, and
/// changes nothing. A number written by `put` can be added to; any other
/// value is refused and left as it was.
// spec: R-API-7, R-TXN-8
#[tokio::test(flavor = "multi_thread")]
async fn transfers_with_atomic_add() {
    let (_server, c) = start().await;
    c.create_keyspace("accounts", &[]).await.unwrap();
    let (_, balance) = c
        .increment("accounts", tuple![1u64], 100, None, None)
        .await
        .unwrap();
    assert_eq!(balance, 100, "a missing record counts as zero");
    let a = c.get("accounts", &tuple![1u64]).await.unwrap().unwrap();
    assert!(a.keys.is_empty(), "created with no keys");
    assert_eq!(
        c.increment("accounts", tuple![1u64], -101, Some(0), None)
            .await,
        Err(Error::OutOfRange { value: 100 })
    );
    assert_eq!(
        c.increment("accounts", tuple![1u64], i64::MAX, None, None)
            .await,
        Err(Error::OutOfRange { value: 100 }),
        "never wraps"
    );
    assert!(matches!(
        c.increment("accounts", tuple![1u64], 1, Some(5), Some(4))
            .await,
        Err(Error::InvalidArgument(_))
    ));
    let again = c.get("accounts", &tuple![1u64]).await.unwrap().unwrap();
    assert_eq!(again, a, "refused adds change nothing");
    let transfer = |amount: i64| Txn {
        conditions: vec![],
        ops: vec![
            WriteOp::Add {
                keyspace: "accounts".into(),
                pk: tuple![1u64],
                delta: -amount,
                min: Some(0),
                max: None,
                cond: None,
                ttl_ms: None,
            },
            WriteOp::Add {
                keyspace: "accounts".into(),
                pk: tuple![2u64],
                delta: amount,
                min: None,
                max: None,
                cond: None,
                ttl_ms: None,
            },
        ],
    };
    let TxnOutcome::Committed(out) = c.txn(&transfer(70)).await.unwrap() else {
        panic!("the transfer should commit");
    };
    assert!(matches!(out[1], WriteOutcome::Added { value: 70, .. }));
    match c.txn(&transfer(70)).await.unwrap() {
        TxnOutcome::Aborted(failed) => assert_eq!(
            failed,
            vec![(TxnPart::Op(0), Error::OutOfRange { value: 30 })]
        ),
        o => panic!("expected an abort, got {o:?}"),
    }
    let a = c.get("accounts", &tuple![1u64]).await.unwrap().unwrap();
    let b = c.get("accounts", &tuple![2u64]).await.unwrap().unwrap();
    assert_eq!(
        (a.value.as_slice(), b.value.as_slice()),
        (&encode_number(30)[..], &encode_number(70)[..])
    );
    c.put("accounts", tuple![1u64], encode_number(5).to_vec())
        .await
        .unwrap();
    let (version, balance) = c
        .increment("accounts", tuple![1u64], 1, None, Some(6))
        .await
        .unwrap();
    assert_eq!(balance, 6);
    let a = c.get("accounts", &tuple![1u64]).await.unwrap().unwrap();
    assert_eq!((a.version, decode_number(&a.value)), (version, Some(6)));
    c.put("accounts", tuple![1u64], b"meta".to_vec())
        .await
        .unwrap();
    assert!(matches!(
        c.increment("accounts", tuple![1u64], 1, None, None).await,
        Err(Error::InvalidArgument(_))
    ));
    let a = c.get("accounts", &tuple![1u64]).await.unwrap().unwrap();
    assert_eq!(a.value, b"meta", "a refused add changes nothing");
}

async fn write_values(c: &Client, from: u64, to: u64) {
    let mut tasks = Vec::new();
    for i in from..to {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            c.put("k", tuple![i], vec![i as u8; 200]).await
        }));
    }
    for t in tasks {
        if let Err(e) = t.await.unwrap() {
            panic!("writing {from}..{to}: {e}");
        }
    }
}

/// A follower that missed more than the leader's log still holds catches
/// up from a snapshot, fetched over the network in many chunks, and ends up
/// with exactly the leader's state.
// spec: R-HA-1
#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_follower_catches_up_from_a_snapshot() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    // Small checkpoints and log, so the log is compacted past what the
    // stopped follower has, and small chunks, so the snapshot takes many.
    let config = |id| Config {
        tuning: zeta_server::Tuning {
            checkpoint_bytes: 32 << 10,
            max_log_bytes: 64 << 10,
            segment_bytes: 16 << 10,
            snapshot_chunk_bytes: 8 << 10,
            ..Default::default()
        },
        ..node_config(id, &peers, &data)
    };
    let mut starts = Vec::new();
    for id in 1..=3 {
        starts.push((id, config(id)));
    }
    let mut nodes = start_nodes(starts).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_values(&c, 0, 200).await;

    // Stop a follower and write far more than the log keeps.
    let leader = wait_for_leader(&nodes).await;
    let lagging = (1..=3).find(|id| *id != leader).unwrap();
    nodes.remove(&lagging).unwrap().kill();
    for from in (200..3000).step_by(400) {
        write_values(&c, from, from + 400).await;
    }

    // Restart it, then take away the leader: the group can only commit
    // with the lagging node, so it must have caught up.
    nodes.insert(lagging, Server::start(config(lagging)).await.unwrap());
    let leader = wait_for_leader(&nodes).await;
    nodes.remove(&leader).unwrap().kill();
    write_values(&c, 3000, 3200).await;

    // Bring the old leader back and take away the third node: the last
    // writes now exist only on the lagging node, and every record must
    // still read back as written.
    let other = *nodes.keys().find(|id| **id != lagging).unwrap();
    nodes.insert(leader, Server::start(config(leader)).await.unwrap());
    nodes.remove(&other).unwrap().kill();
    for i in 0..3200u64 {
        let r = c.get("k", &tuple![i]).await.unwrap();
        assert_eq!(r.map(|r| r.value), Some(vec![i as u8; 200]), "record {i}");
    }
}

/// A register per key, for checking real histories (R-VER-3).
struct Register;

#[derive(Clone, Debug)]
enum RegOp {
    Put(u64),
    Get,
}

impl zeta_core::linearize::Model for Register {
    type State = Option<u64>;
    type Input = RegOp;
    type Output = Option<u64>;

    fn step(&self, s: &Option<u64>, i: &RegOp, o: Option<&Option<u64>>) -> Option<Option<u64>> {
        match i {
            RegOp::Put(v) => Some(Some(*v)),
            RegOp::Get => match o {
                Some(seen) if seen != s => None,
                _ => Some(*s),
            },
        }
    }

    fn read_only(&self, i: &RegOp, _: Option<&Option<u64>>) -> bool {
        matches!(i, RegOp::Get)
    }
}

/// Clients with their own sessions read and overwrite a few keys on a real
/// three-node cluster while its leader is killed. What the clients saw must
/// be linearizable, key by key (T-024). A write that returned an error may
/// or may not have happened; a read that failed is left out.
// spec: R-VER-3, R-HA-1, R-API-6
#[tokio::test(flavor = "multi_thread")]
async fn a_real_cluster_history_is_linearizable() {
    real_cluster_history(1, 0, &["r"], false).await;
}

/// The same with four groups and keyspaces in three of them: each group
/// elects its own leader, and clients follow each group's leader and keep
/// a session in each.
// spec: R-VER-3, R-HA-1, R-API-6, R-PART-5
#[tokio::test(flavor = "multi_thread")]
async fn a_real_cluster_of_groups_history_is_linearizable() {
    let names = three_keyspaces_in_three_groups();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    real_cluster_history(3, 0, &names, false).await;
}

/// The same while the keyspaces' shards move from group to group.
// spec: R-VER-3, R-HA-1, R-API-6, R-PART-8
#[tokio::test(flavor = "multi_thread")]
async fn a_real_cluster_whose_shards_move_is_linearizable() {
    let names = three_keyspaces_in_three_groups();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    real_cluster_history(3, 0, &names, true).await;
}

/// Move the shards of `names` between groups 1 to `groups`, one after the
/// other, until `stop`. Returns how many arrived.
fn keep_moving(
    c: Client,
    names: Vec<String>,
    groups: u32,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<u32> {
    tokio::spawn(async move {
        let (mut i, mut moved, mut longest) = (0, 0, Duration::ZERO);
        while !stop.load(Ordering::Relaxed) {
            i += 1;
            let to = 1 + (i * 7 / 3) as u32 % groups;
            let began = std::time::Instant::now();
            if c.move_shard(&names[i % names.len()], to).await.is_ok() {
                moved += 1;
                longest = longest.max(began.elapsed());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        eprintln!("{moved} of {i} moves done, the longest in {longest:?}");
        moved
    })
}

/// The same with two replica threads, each driving two of the groups, so
/// threads apply groups concurrently and also interleave several of their
/// own (R-PERF-4).
// spec: R-VER-3, R-HA-1, R-PART-5, R-PERF-4
#[tokio::test(flavor = "multi_thread")]
async fn groups_on_shared_replica_threads_stay_linearizable() {
    let names = three_keyspaces_in_three_groups();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    real_cluster_history(3, 2, &names, false).await;
}

/// A register: its keyspace and key.
type RegKey = (String, u64);
type RegHistOp = zeta_core::linearize::Op<RegOp, Option<u64>>;

/// Each group's leader, once every group has one.
async fn group_leaders(nodes: &BTreeMap<u64, Server>, groups: u32) -> Vec<u64> {
    let mut v = Vec::new();
    for r in 0..groups {
        v.push(wait_for_leader_of(nodes, r).await);
    }
    v
}

/// Three keyspace names. Created in a cluster of at least three groups
/// that holds no other keyspaces, they land in three different groups:
/// the meta group places each in the group with the fewest (R-PART-6).
fn three_keyspaces_in_three_groups() -> Vec<String> {
    (0..3).map(|i| format!("ks{i}")).collect()
}

/// The group node `addr` says keyspace `ks` lives in.
async fn placed(addr: std::net::SocketAddr, ks: &str) -> u32 {
    use zeta_proto::pb;
    // This node may still have to learn of the keyspace.
    for _ in 0..500 {
        let op = pb::request::Op::Topology(pb::TopologyRequest {
            keyspaces: vec![ks.to_string()],
        });
        match raw_call(addr, None, op).await.result {
            Some(pb::response::Result::Topology(t)) => {
                if let Some(group) = t.placements[0].group {
                    return group;
                }
            }
            r => panic!("{r:?}"),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{ks} is not placed")
}

async fn real_cluster_history(groups: u32, threads: u32, keyspaces: &[&str], moves: bool) {
    use zeta_core::linearize::{Op, Verdict, check};
    const KEYS: u64 = 3;
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let config = |id| Config {
        groups,
        replica_threads: threads,
        ..node_config(id, &peers, &data)
    };
    let mut starts = Vec::new();
    for id in 1..=3 {
        starts.push((id, config(id)));
    }
    let mut nodes = start_nodes(starts).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let admin = Client::connect_cluster(&seeds).await.unwrap();
    for ks in keyspaces {
        admin.create_keyspace(ks, &[]).await.unwrap();
    }
    let keyspaces: Vec<String> = keyspaces.iter().map(|s| s.to_string()).collect();
    let epoch = std::time::Instant::now();
    let now = move || epoch.elapsed().as_nanos() as u64;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tasks = Vec::new();
    for t in 0..8u64 {
        let seeds = seeds.clone();
        let stop = stop.clone();
        let keyspaces = keyspaces.clone();
        tasks.push(tokio::spawn(async move {
            let c = Client::connect_cluster(&seeds)
                .await
                .unwrap()
                .with_timeout(Duration::from_secs(3));
            let mut h: Vec<(RegKey, RegHistOp)> = Vec::new();
            let mut x = t.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                // Key, keyspace and operation from separate bits, so that
                // every key is both written and read.
                let key = (x >> 16) % KEYS;
                let ks = keyspaces[((x >> 8) % keyspaces.len() as u64) as usize].clone();
                let call = now();
                if x % 3 == 0 {
                    n += 1;
                    let v = t << 32 | n;
                    let op = WriteOp::Put {
                        keyspace: ks.clone(),
                        pk: tuple![key],
                        value: v.to_be_bytes().to_vec(),
                        keys: None,
                        cond: None,
                        ttl_ms: None,
                    };
                    let ok = c.write(&op).await.is_ok();
                    h.push((
                        (ks, key),
                        Op {
                            call,
                            ret: ok.then(now),
                            input: RegOp::Put(v),
                            output: ok.then_some(None),
                        },
                    ));
                } else if let Ok(r) = c.get(&ks, &tuple![key]).await {
                    let seen = r.map(|r| u64::from_be_bytes(r.value[..8].try_into().unwrap()));
                    h.push((
                        (ks, key),
                        Op {
                            call,
                            ret: Some(now()),
                            input: RegOp::Get,
                            output: Some(seen),
                        },
                    ));
                }
            }
            h
        }));
    }
    let mover = moves.then(|| keep_moving(admin, keyspaces.clone(), groups, stop.clone()));
    // Three failovers: kill a group's leader (each round another group),
    // and restart it once a new one leads, so that every round has a
    // quorum and writes in flight.
    for round in 0..3u32 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let group = round % (groups + 1);
        let leaders: Vec<u64> = group_leaders(&nodes, groups + 1).await;
        eprintln!("round {round}: group leaders {leaders:?}");
        let leader = leaders[group as usize];
        nodes.remove(&leader).unwrap().kill();
        wait_for_leader_of(&nodes, group).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        nodes.insert(leader, Server::start(config(leader)).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::Relaxed);
    if let Some(m) = mover {
        assert!(m.await.unwrap() > 0, "no shard ever moved");
    }
    let mut by_key: BTreeMap<RegKey, Vec<RegHistOp>> = BTreeMap::new();
    for t in tasks {
        for (k, op) in t.await.unwrap() {
            by_key.entry(k).or_default().push(op);
        }
    }
    let mut total = 0;
    for (k, h) in &by_key {
        total += h.len();
        let v = check(&Register, None, h, 50_000_000);
        assert_eq!(
            v,
            Verdict::Linearizable,
            "key {k:?}: {} operations",
            h.len()
        );
    }
    let after = by_key
        .values()
        .flatten()
        .filter(|o| o.call > 1_000_000_000 && o.ret.is_some())
        .count();
    eprintln!("checked {total} operations, {after} completed after the failovers began");
    assert!(after > 0, "nothing completed after the failovers began");
    for (k, h) in &by_key {
        let read = |o: &&Op<RegOp, Option<u64>>| {
            matches!(o.input, RegOp::Get) && matches!(o.output, Some(Some(_)))
        };
        assert!(h.iter().any(|o| read(&o)), "key {k:?} was never read back");
    }
    assert_eq!(
        by_key.len(),
        keyspaces.len() * KEYS as usize,
        "every key was used"
    );
}

/// A transaction may span groups (R-TXN-6), all or nothing. The settings say
/// only how many groups the cluster is founded with.
// spec: R-PART-5, R-TXN-1, R-TXN-6
#[tokio::test(flavor = "multi_thread")]
async fn transactions_span_groups() {
    use zeta_proto::{self as wire, pb};
    let names = three_keyspaces_in_three_groups();
    let cfg = Config {
        groups: 3,
        ..single_node_config()
    };
    let data = cfg.data.clone();
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let put = |ks: &str, v: u8| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![1u64],
        value: vec![v],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let one = zeta_core::Txn {
        conditions: vec![],
        ops: vec![put(&names[0], 1), put(&names[0], 2)],
    };
    assert!(matches!(
        c.txn(&one).await.unwrap(),
        zeta_core::TxnOutcome::Committed(_)
    ));
    let across = zeta_core::Txn {
        conditions: vec![],
        ops: vec![put(&names[0], 3), put(&names[1], 3)],
    };
    let zeta_core::TxnOutcome::Committed(results) = c.txn(&across).await.unwrap() else {
        panic!("a transaction across two groups commits");
    };
    assert_eq!(results.len(), 2);
    // One that fails a condition in one group does nothing in either.
    let refused = zeta_core::Txn {
        conditions: vec![zeta_core::TxnCondition {
            keyspace: names[1].clone(),
            target: zeta_core::Target::Pk(tuple![1u64]),
            cond: zeta_core::Condition::NotExists,
        }],
        ops: vec![put(&names[0], 4), put(&names[2], 4)],
    };
    assert!(matches!(
        c.txn(&refused).await.unwrap(),
        zeta_core::TxnOutcome::Aborted(f) if f.len() == 1
    ));
    // A client that does not route sends it anywhere: the node coordinates.
    let raw = raw_call(
        server.addr,
        None,
        pb::request::Op::Txn(wire::txn_to_pb(&across)),
    )
    .await;
    assert!(
        matches!(&raw.result, Some(pb::response::Result::Txn(t)) if t.committed),
        "{raw:?}"
    );
    for (i, ks) in names.iter().enumerate() {
        let want = (i < 2).then(|| vec![3u8]);
        let got = c.get(ks, &tuple![1u64]).await.unwrap().map(|r| r.value);
        assert_eq!(got, want, "{ks}");
    }
    server.stop().await;
    let again = Server::start(Config {
        groups: 1,
        data,
        ..single_node_config()
    })
    .await
    .unwrap();
    assert_eq!(again.groups(), 3);
    let c = Client::connect(again.addr).await.unwrap();
    assert_eq!(
        c.get(&names[0], &tuple![1u64])
            .await
            .unwrap()
            .map(|r| r.value),
        Some(vec![3u8])
    );
}

/// `raw_call`, retried on `NOT_LEADER`: the request was not executed, and
/// the node asked will know the new leader shortly (an election, or a
/// leader moved by balancing). A simple client's only duty (R-WIRE-2).
async fn raw_call_retrying(
    addr: std::net::SocketAddr,
    origin: Option<zeta_proto::pb::Origin>,
    op: zeta_proto::pb::request::Op,
) -> zeta_proto::pb::Response {
    use zeta_proto::pb;
    for _ in 0..100 {
        let r = raw_call(addr, origin.clone(), op.clone()).await;
        match &r.result {
            Some(pb::response::Result::Error(e)) if e.code == pb::ErrorCode::NotLeader as i32 => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            _ => return r,
        }
    }
    panic!("no leader for 2 s");
}

/// The nodes holding each group, as the node says (R-WIRE-2).
async fn holders(addr: std::net::SocketAddr) -> Vec<Vec<u64>> {
    use zeta_proto::pb;
    let ask = pb::request::Op::Topology(pb::TopologyRequest::default());
    let r = raw_call(addr, None, ask).await;
    let Some(pb::response::Result::Topology(t)) = r.result else {
        panic!("{r:?}");
    };
    t.holders.into_iter().map(|h| h.slots).collect()
}

/// Wait until the node says that these nodes hold each group.
async fn wait_for_holders(addr: std::net::SocketAddr, want: &[Vec<u64>]) {
    let mut held = Vec::new();
    for _ in 0..500 {
        held = holders(addr).await;
        if held == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(held, want);
}

/// A client that does not follow leaders is served by any node: each
/// forwards a request to its group's leader once. One that asks for
/// redirects gets them.
// spec: R-WIRE-2, R-PART-5
#[tokio::test(flavor = "multi_thread")]
async fn any_node_forwards_to_the_group_leader() {
    use zeta_proto::{self as wire, pb};
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let mut starts = Vec::new();
    for id in 1..=3 {
        let cfg = Config {
            groups: 3,
            ..node_config(id, &peers, &data)
        };
        starts.push((id, cfg));
    }
    let nodes = start_nodes(starts).await;
    let leaders = group_leaders(&nodes, 4).await;
    let names = three_keyspaces_in_three_groups();
    let addr = |id: u64| peers[&id].parse::<std::net::SocketAddr>().unwrap();
    // Each keyspace is created through a node that does not lead the
    // meta group, where schema changes go (R-PART-6).
    for ks in &names {
        let group = zeta_core::layout::META_GROUP;
        let other = (1..=3).find(|id| *id != leaders[group as usize]).unwrap();
        let op = pb::request::Op::CreateKeyspace(pb::CreateKeyspaceRequest {
            name: ks.clone(),
            ..Default::default()
        });
        let r = raw_call_retrying(addr(other), None, op).await;
        assert!(
            matches!(r.result, Some(pb::response::Result::Ok(_))),
            "{r:?}"
        );
    }
    // Every node takes writes and strong reads for every group.
    for (i, ks) in names.iter().enumerate() {
        for id in 1..=3u64 {
            let v = vec![i as u8, id as u8];
            let put = wire::write_op_to_pb(&WriteOp::Put {
                keyspace: ks.clone(),
                pk: tuple![1u64],
                value: v.clone(),
                keys: None,
                cond: None,
                ttl_ms: None,
            });
            let r = raw_call_retrying(addr(id), None, put).await;
            assert!(
                matches!(r.result, Some(pb::response::Result::Write(_))),
                "{r:?}"
            );
            for reader in 1..=3u64 {
                let get = pb::request::Op::Get(pb::GetRequest {
                    keyspace: ks.clone(),
                    pk: Some(wire::tuple_to_pb(&tuple![1u64])),
                });
                let r = raw_call_retrying(addr(reader), None, get).await;
                let Some(pb::response::Result::Get(g)) = r.result else {
                    panic!("{r:?}");
                };
                assert_eq!(g.record.map(|r| r.value.to_vec()), Some(v.clone()));
            }
        }
    }
    // Every node says of a keyspace that is nowhere that it does not exist,
    // also if only a part of a transaction is about it (R-PART-6).
    let put = |ks: &str| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![2u64],
        value: b"v".to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let both = zeta_core::Txn {
        conditions: vec![],
        ops: vec![put(&names[0]), put("nowhere")],
    };
    let get = pb::request::Op::Get(pb::GetRequest {
        keyspace: "nowhere".into(),
        pk: Some(wire::tuple_to_pb(&tuple![2u64])),
    });
    let stale = pb::ReadMode {
        mode: Some(pb::read_mode::Mode::BoundedMs(600_000)),
    };
    for id in 1..=3u64 {
        for (op, read) in [
            (wire::write_op_to_pb(&put("nowhere")), None),
            (pb::request::Op::Txn(wire::txn_to_pb(&both)), None),
            (get.clone(), None),
            (get.clone(), Some(stale)),
        ] {
            for no_forward in [false, true] {
                let req = pb::Request {
                    timeout_ms: 5000,
                    op: Some(op.clone()),
                    read,
                    ..Default::default()
                };
                let mut s = tokio::net::TcpStream::connect(addr(id)).await.unwrap();
                let r = raw_request(&mut s, &req, no_forward).await;
                let e = match r.result {
                    Some(pb::response::Result::Error(e)) => e,
                    // It did nothing, and says which part is why.
                    Some(pb::response::Result::Txn(t)) if !t.committed => {
                        assert_eq!(t.failed.len(), 1, "{t:?}");
                        assert_eq!(t.failed[0].index, 1, "{t:?}");
                        t.failed[0].error.clone().unwrap()
                    }
                    r => panic!("node {id}: {r:?}"),
                };
                let e = wire::error_from_pb(e);
                // Asked not to forward, a node may name a leader first.
                let named = no_forward && matches!(e, Error::NotLeader { leader: Some(_) });
                let nowhere = matches!(&e, Error::KeyspaceNotFound(k) if k == "nowhere");
                assert!(nowhere || named, "node {id}, {op:?}: {e}");
            }
        }
    }
    // Every node learns from the leaders which nodes hold each group.
    for id in 1..=3 {
        wait_for_holders(addr(id), &vec![vec![1, 2, 3]; 4]).await;
    }
    // Asking for a redirect gets one, naming the leader. Leaders move
    // until each group has its preferred one (R-PART-3), node r mod 3 + 1;
    // wait for that, and for another node to know it.
    let group = placed(addr(1), &names[0]).await;
    let leader = 1 + u64::from(group) % 3;
    let other = (1..=3).find(|id| *id != leader).unwrap();
    for _ in 0..500 {
        if nodes[&leader].leader_of(group) == leader && nodes[&other].leader_of(group) == leader {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut s = tokio::net::TcpStream::connect(addr(other)).await.unwrap();
    let get = pb::request::Op::Get(pb::GetRequest {
        keyspace: names[0].clone(),
        pk: Some(wire::tuple_to_pb(&tuple![1u64])),
    });
    let r = raw_call_flags(&mut s, None, get, true).await;
    let Some(pb::response::Result::Error(e)) = r.result else {
        panic!("{r:?}");
    };
    assert_eq!(
        wire::error_from_pb(e),
        Error::NotLeader {
            leader: Some(peers[&leader].clone())
        }
    );
}

/// Nodes that found a cluster wait until each has recorded that it does,
/// before any votes: here nodes 1 and 2 did, and the others start late, with
/// a node more than those two counted on. They go by what is recorded, and
/// the new node joins. Were the late ones to join, a group on two of them
/// could never elect a leader. No node starts with another replication
/// factor than the cluster's.
// spec: R-REPL-4a, R-K8S-6, R-HA-1
#[tokio::test(flavor = "multi_thread")]
async fn founders_that_start_late_still_found_the_cluster() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=6)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id: u64, of: u64| {
        let of = peers.range(..=of).map(|(k, v)| (*k, v.clone())).collect();
        Config {
            groups: 5,
            ..node_config(id, &of, &data)
        }
    };
    let mut starts = Starts::new();
    for id in [1, 2] {
        let dir = data.join(format!("n{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        let text = format!("{id}\nreplicas 3\ngroups 6\nfounders 1 2 3 4 5\n");
        std::fs::write(dir.join("NODE"), text).unwrap();
        start_soon(&mut starts, id, cfg(id, 5));
    }
    // Several election timeouts.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(starts.try_join_next().is_none(), "did not wait");
    for id in 3..=6 {
        start_soon(&mut starts, id, cfg(id, 6));
    }
    let mut nodes = started(starts).await;
    group_leaders(&nodes, 6).await;
    for (id, n) in &nodes {
        let founded = n.id() == *id;
        assert_eq!(founded, *id != 6, "node {id}: {}", n.id());
    }

    nodes.remove(&5).unwrap().kill();
    let other = |id: u64| Config {
        replication_factor: 5,
        ..cfg(id, 6)
    };
    // What the cluster was created with counts, not the settings a node is
    // started with later, be it with empty data.
    nodes.insert(5, start_again(|| other(5)).await);
    let c = Client::connect(nodes[&5].addr).await.unwrap();
    assert_eq!(c.replication_factor().await.unwrap(), 3);
    nodes.remove(&5).unwrap().kill();
    std::fs::remove_dir_all(data.join("n5")).unwrap();
    nodes.insert(5, start_again(|| other(5)).await);
    let c = Client::connect(nodes[&5].addr).await.unwrap();
    assert_eq!(c.replication_factor().await.unwrap(), 3);
}

/// The replication factor of a running cluster goes up and down, and beyond
/// the number of nodes, while clients write; a node alone has one too.
// spec: R-HA-1, R-PART-7
#[tokio::test(flavor = "multi_thread")]
async fn the_replication_factor_changes() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=5)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 5,
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=5).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    // At once: it waits until the new cluster has placed its replicas.
    c.set_replication_factor(4).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    assert!(c.set_replication_factor(0).await.is_err());
    let mut written = 0;
    for (factor, each) in [(5, 5), (1, 1), (9, 5), (3, 3)] {
        c.set_replication_factor(factor).await.unwrap();
        assert_eq!(c.replication_factor().await.unwrap(), factor);
        let even = |n: &[Node]| n.iter().all(|n| n.replicas == each);
        let done = wait_nodes(&c, "every group has its replicas", even);
        let writes = async {
            write_range(&c, written, written + 200).await;
            written += 200;
        };
        tokio::join!(done, writes);
    }
    nodes.remove(&2).unwrap().kill();
    write_range(&c, written, written + 100).await;
    check_values(&c, written + 100).await;

    let (_alone, c) = start().await;
    let c = c.with_timeout(Duration::from_secs(5));
    for _ in 0..500 {
        if let Ok(3) = c.replication_factor().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{:?}", c.replication_factor().await);
}

/// Losing a node that leads some groups and follows others, by a crash and
/// then by a graceful stop, leaves every group writable, and no
/// acknowledged write in any group is lost.
// spec: R-PART-5, R-HA-3, R-HA-4, R-API-5
#[tokio::test(flavor = "multi_thread")]
async fn groups_survive_losing_their_leaders() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 3,
        ..node_config(id, &peers, &data)
    };
    let mut starts = Vec::new();
    for id in 1..=3 {
        starts.push((id, cfg(id)));
    }
    let mut nodes = start_nodes(starts).await;
    let names = three_keyspaces_in_three_groups();
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let write = |from: u64, to: u64| {
        let c = c.clone();
        let names = names.clone();
        async move {
            let mut tasks = Vec::new();
            for ks in names {
                for i in from..to {
                    let c = c.clone();
                    let ks = ks.clone();
                    tasks.push(tokio::spawn(async move {
                        c.put(&ks, tuple![i], i.to_be_bytes().to_vec()).await
                    }));
                }
            }
            for t in tasks {
                t.await.unwrap().unwrap();
            }
        }
    };
    write(0, 100).await;

    // Crash the node that leads the most groups.
    let leaders = group_leaders(&nodes, 4).await;
    let busiest = (1..=3u64)
        .max_by_key(|id| leaders.iter().filter(|l| *l == id).count())
        .unwrap();
    nodes.remove(&busiest).unwrap().kill();
    write(100, 200).await;
    nodes.insert(busiest, Server::start(cfg(busiest)).await.unwrap());
    write(200, 300).await;
    // A node refuses votes for its first election timeout (lease safety),
    // so a hand-off to a peer right after its restart needs an election.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Stop a node that leads a group gracefully: it hands its groups off,
    // and returns early only once it leads none. Waiting out its time
    // limit (3 s) means a hand-off failed.
    let leaders = group_leaders(&nodes, 4).await;
    let group = placed(peers[&1].parse().unwrap(), &names[0]).await;
    let leaving = leaders[group as usize];
    let started = std::time::Instant::now();
    nodes.remove(&leaving).unwrap().stop().await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the stop took {:?}: a group was not handed off",
        started.elapsed()
    );
    group_leaders(&nodes, 4).await;
    write(300, 400).await;

    for ks in &names {
        for i in 0..400u64 {
            let r = c.get(ks, &tuple![i]).await.unwrap();
            assert_eq!(
                r.map(|r| r.value),
                Some(i.to_be_bytes().to_vec()),
                "{ks} record {i}"
            );
        }
    }
}

/// Transfers between accounts in different groups keep the total, while
/// the node leading the most groups crashes and comes back (R-TXN-6).
/// The groups finish what it had begun, so every account stays readable.
// spec: R-TXN-6, R-TXN-1, R-HA-1
#[tokio::test(flavor = "multi_thread")]
async fn transfers_across_groups_keep_the_total_through_a_crash() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 3,
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let names = three_keyspaces_in_three_groups();
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    const ACCOUNTS: u64 = 10;
    const FUNDS: i64 = 1000;
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
        for a in 0..ACCOUNTS {
            c.put(ks, tuple![a], encode_number(FUNDS).to_vec())
                .await
                .unwrap();
        }
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for w in 0..8u64 {
        let (c, names, stop, committed) =
            (c.clone(), names.clone(), stop.clone(), committed.clone());
        tasks.push(tokio::spawn(async move {
            let mut i = w;
            while !stop.load(Ordering::Relaxed) {
                i = i
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let from = (i >> 33) as usize % 3;
                let to = (from + 1 + (i >> 40) as usize % 2) % 3;
                let amount = 1 + (i >> 50) as i64 % 50;
                let add = |ks: &str, a: u64, d: i64| WriteOp::Add {
                    keyspace: ks.into(),
                    pk: tuple![a],
                    delta: d,
                    min: Some(0),
                    max: None,
                    cond: None,
                    ttl_ms: None,
                };
                let t = Txn {
                    conditions: vec![],
                    ops: vec![
                        add(&names[from], (i >> 20) % ACCOUNTS, -amount),
                        add(&names[to], (i >> 24) % ACCOUNTS, amount),
                    ],
                };
                if let Ok(TxnOutcome::Committed(_)) = c.txn(&t).await {
                    committed.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let leaders = group_leaders(&nodes, 4).await;
    let busiest = (1..=3u64)
        .max_by_key(|id| leaders.iter().filter(|l| *l == id).count())
        .unwrap();
    nodes.remove(&busiest).unwrap().kill();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    nodes.insert(busiest, Server::start(cfg(busiest)).await.unwrap());
    tokio::time::sleep(Duration::from_millis(1500)).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.await.unwrap();
    }
    assert!(
        committed.load(Ordering::Relaxed) > 50,
        "transfers committed"
    );
    let mut total = 0;
    for ks in &names {
        for a in 0..ACCOUNTS {
            let r = c.get(ks, &tuple![a]).await.unwrap().unwrap();
            let bal = decode_number(&r.value).unwrap();
            assert!(bal >= 0, "{ks} {a} overdrawn");
            total += bal;
        }
    }
    assert_eq!(
        total,
        3 * ACCOUNTS as i64 * FUNDS,
        "money is neither made nor lost"
    );
}

/// A session write retried through other nodes, each forwarding it to the
/// group's leader, is applied once: the retry gets the first answer.
// spec: R-WIRE-2, R-API-6, R-PART-5
#[tokio::test(flavor = "multi_thread")]
async fn a_forwarded_retry_is_applied_once() {
    use zeta_proto::{self as wire, pb};
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let mut starts = Vec::new();
    for id in 1..=3 {
        let cfg = Config {
            groups: 3,
            ..node_config(id, &peers, &data)
        };
        starts.push((id, cfg));
    }
    let nodes = start_nodes(starts).await;
    group_leaders(&nodes, 4).await;
    let addr = |id: u64| peers[&id].parse::<std::net::SocketAddr>().unwrap();
    let ks = three_keyspaces_in_three_groups().swap_remove(1);
    let create = pb::request::Op::CreateKeyspace(pb::CreateKeyspaceRequest {
        name: ks.clone(),
        ..Default::default()
    });
    let r = raw_call_retrying(addr(1), None, create).await;
    assert!(
        matches!(r.result, Some(pb::response::Result::Ok(_))),
        "{r:?}"
    );
    let session = 0x5eed_u128;
    let register = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
        keyspace: ks.clone(),
        session: wire::session_to_pb(session),
    });
    let r = raw_call_retrying(addr(2), None, register).await;
    assert!(
        matches!(r.result, Some(pb::response::Result::Ok(_))),
        "{r:?}"
    );
    let put = |v: u8| {
        wire::write_op_to_pb(&WriteOp::Put {
            keyspace: ks.clone(),
            pk: tuple![1u64],
            value: vec![v],
            keys: None,
            cond: None,
            ttl_ms: None,
        })
    };
    let o = in_session(session, 7);
    // Sent through every node in turn: whichever leads, the others forward.
    let first = raw_call_retrying(addr(1), o.clone(), put(1)).await;
    assert!(
        matches!(first.result, Some(pb::response::Result::Write(_))),
        "{first:?}"
    );
    for id in [2, 3] {
        let retry = raw_call_retrying(addr(id), o.clone(), put(id as u8)).await;
        assert_eq!(
            first.result, retry.result,
            "the retry through node {id} gets the first answer"
        );
        assert!(retry.ts >= first.ts);
    }
    let get = pb::request::Op::Get(pb::GetRequest {
        keyspace: ks.clone(),
        pk: Some(wire::tuple_to_pb(&tuple![1u64])),
    });
    let r = raw_call_retrying(addr(3), None, get).await;
    let Some(pb::response::Result::Get(g)) = r.result else {
        panic!("{r:?}");
    };
    assert_eq!(g.record.map(|r| r.value.to_vec()), Some(vec![1]));
}

/// A transaction across groups, sent again in its session through any node, gets
/// its first answer, whether it was applied or not, and does not run again. A
/// session that its first keyspace does not know is refused, and nothing of the
/// transaction is applied in any group.
// spec: R-API-5, R-API-6, R-TXN-4, R-PART-5
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_across_groups_sent_again_gets_its_first_answer() {
    use zeta_proto::{self as wire, pb};
    let server = Server::start(Config {
        groups: 3,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let names = three_keyspaces_in_three_groups();
    let (a, b) = (&names[1], &names[0]);
    for ks in [a, b] {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let add = |ks: &str, delta| WriteOp::Add {
        keyspace: ks.into(),
        pk: tuple![1u64],
        delta,
        min: None,
        max: None,
        cond: None,
        ttl_ms: None,
    };
    let txn = |delta, least: Option<Vec<u8>>| {
        let there = |value| TxnCondition {
            keyspace: b.clone(),
            target: Target::Pk(tuple![value]),
            cond: Condition::Exists,
        };
        pb::request::Op::Txn(wire::txn_to_pb(&Txn {
            conditions: least
                .into_iter()
                .flatten()
                .map(u64::from)
                .map(there)
                .collect(),
            ops: vec![add(a, delta), add(b, delta), add(a, 1)],
        }))
    };
    let session = 0x5eed_u128;
    let error = |r: pb::Response| match r.result {
        Some(pb::response::Result::Error(e)) => wire::error_from_pb(e),
        r => panic!("{r:?}"),
    };
    let r = raw_call(server.addr, in_session(session, 0), txn(1, None)).await;
    assert_eq!(error(r), Error::SessionExpired);
    for ks in [a, b] {
        assert_eq!(c.get(ks, &tuple![1u64]).await.unwrap(), None);
        let register = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
            session: wire::session_to_pb(session),
            keyspace: ks.clone(),
        });
        let r = raw_call(server.addr, None, register).await;
        assert!(
            matches!(r.result, Some(pb::response::Result::Ok(_))),
            "{r:?}"
        );
    }
    let first = raw_call(server.addr, in_session(session, 7), txn(5, None)).await;
    let Some(pb::response::Result::Txn(t)) = &first.result else {
        panic!("{first:?}");
    };
    assert!(t.committed && t.results.len() == 3, "{t:?}");
    for delta in [6, 7] {
        let again = raw_call(server.addr, in_session(session, 7), txn(delta, None)).await;
        assert_eq!(again.result, first.result);
    }
    // One that is not applied: what it requires of either comes later. Its first
    // keyspace is the other one, which has a session of its own.
    let needs = Some(vec![2, 3]);
    let first = raw_call(server.addr, in_session(session, 7), txn(100, needs.clone())).await;
    let Some(pb::response::Result::Txn(t)) = &first.result else {
        panic!("{first:?}");
    };
    assert!(!t.committed && t.failed.len() == 2, "{t:?}");
    for i in [2u64, 3] {
        c.put(b, tuple![i], []).await.unwrap();
    }
    let again = raw_call(server.addr, in_session(session, 7), txn(100, needs.clone())).await;
    assert_eq!(again.result, first.result);
    let next = raw_call(server.addr, in_session(session, 8), txn(100, needs)).await;
    assert!(matches!(&next.result, Some(pb::response::Result::Txn(t)) if t.committed));
    for (ks, sum) in [(a, 107), (b, 105)] {
        let v = c.get(ks, &tuple![1u64]).await.unwrap().unwrap().value;
        assert_eq!(decode_number(&v), Some(sum), "{ks}");
    }
}

/// Sessions are per keyspace: evicting a client's session of one leaves its
/// others alone, and the client registers again only where it must; its writes
/// everywhere go through.
// spec: R-API-6, R-PART-5
#[tokio::test(flavor = "multi_thread")]
async fn a_session_evicted_in_one_keyspace_leaves_the_others() {
    use zeta_proto::{self as wire, pb};
    let server = Server::start(Config {
        groups: 3,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let names = three_keyspaces_in_three_groups();
    let (a, b) = (&names[0], &names[1]);
    for ks in [a, b] {
        c.create_keyspace(ks, &[]).await.unwrap();
        c.put(ks, tuple![0u64], [0]).await.unwrap();
    }
    // Fill keyspace a's session table with others, evicting the client's.
    let mut tasks = Vec::new();
    let per = zeta_core::limits::MAX_SESSIONS as u128 / 64;
    for t in 0..64u128 {
        let (addr, ks) = (server.addr, a.clone());
        tasks.push(tokio::spawn(async move {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            for i in 0..per {
                let op = pb::request::Op::RegisterSession(pb::RegisterSessionRequest {
                    keyspace: ks.clone(),
                    session: wire::session_to_pb((1 << 100) + t * per + i),
                });
                let r = raw_call_on(&mut s, None, op).await;
                assert!(
                    matches!(r.result, Some(pb::response::Result::Ok(_))),
                    "{r:?}"
                );
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    for i in 1..20u64 {
        for ks in [a, b] {
            c.put(ks, tuple![i], [i as u8]).await.unwrap();
        }
    }
    for ks in [a, b] {
        for i in 0..20u64 {
            let v = c.get(ks, &tuple![i]).await.unwrap().unwrap().value;
            assert_eq!(v, [i as u8], "{ks} record {i}");
        }
    }
}

/// GET `path` from an admin endpoint: the status code and the body.
async fn admin_get(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: zeta\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).await.unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").unwrap();
    let code = head.split(' ').nth(1).unwrap().parse().unwrap();
    (code, body.to_string())
}

/// The admin endpoint of a three-node cluster: liveness answers at once,
/// readiness once a leader is known and the node has caught up, metrics
/// count requests by operation, and the status page names each group's
/// leader.
// spec: R-WIRE-3, R-K8S-5, R-OBS-1, R-OBS-3
#[tokio::test(flavor = "multi_thread")]
async fn the_admin_endpoint_reports_health_readiness_and_metrics() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let mut starts = Vec::new();
    for id in 1..=3 {
        let cfg = Config {
            groups: 2,
            admin: Some("127.0.0.1:0".parse().unwrap()),
            ..node_config(id, &peers, &data)
        };
        starts.push((id, cfg));
    }
    let nodes = start_nodes(starts).await;
    let admin = nodes[&1].admin_addr.unwrap();
    assert_eq!(admin_get(admin, "/healthz").await, (200, "ok\n".into()));
    wait_for_leader_of(&nodes, 0).await;
    wait_for_leader_of(&nodes, 1).await;
    for n in nodes.values() {
        let mut ready = (0, String::new());
        for _ in 0..500 {
            ready = admin_get(n.admin_addr.unwrap(), "/readyz").await;
            if ready.0 == 200 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(ready, (200, "ready\n".into()));
    }

    let c = Client::connect(nodes[&1].addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 10).await;
    assert!(c.get("missing", &tuple![1u64]).await.is_err());
    // The client sends each request to its group's leader, so add up
    // what the three nodes counted.
    let mut metrics = Vec::new();
    for n in nodes.values() {
        let (code, m) = admin_get(n.admin_addr.unwrap(), "/metrics").await;
        assert_eq!(code, 200);
        // 0 for a moment if a group's leadership moves meanwhile.
        assert!(m.contains("\nzeta_ready "), "{m}");
        assert!(m.contains("zeta_group_has_leader{group=\"1\"}"), "{m}");
        // Queues, background work, pacing and how far each group's
        // resolved timestamp trails the clock (R-OBS-1).
        for series in [
            "\nzeta_queued_requests ",
            "\nzeta_waiting_bytes ",
            "zeta_replica_thread_busy_seconds_total{thread=\"0\"} ",
            "\nzeta_storage_background_seconds_total{work=\"flush\"} ",
            "\nzeta_storage_cache_hits_total ",
            "\nzeta_disk_free_bytes{dir=\"log\"} ",
            "\nzeta_storage_background_workers 3\n",
            "zeta_group_resolved_lag_seconds{group=\"1\"} ",
        ] {
            assert!(m.contains(series), "{series} missing from {m}");
        }
        metrics.push(m);
    }
    let total = |series: &str| -> u64 {
        metrics
            .iter()
            .flat_map(|m| m.lines())
            .filter_map(|l| l.strip_prefix(series))
            .map(|v| v.trim().parse::<u64>().unwrap())
            .sum()
    };
    // Each group's leader, and only it, says how many replicas vote and
    // how many of those it hears from. A change of leader takes a moment.
    let mut voters = Vec::new();
    for _ in 0..500 {
        voters.clear();
        for n in nodes.values() {
            let (_, m) = admin_get(n.admin_addr.unwrap(), "/metrics").await;
            let of = |l: &str| {
                l.starts_with("zeta_group_voters") || l.starts_with("zeta_group_live_voters")
            };
            voters.extend(m.lines().filter(|l| of(l)).map(str::to_string));
        }
        voters.sort();
        if voters.len() == 6 && voters.iter().all(|l| l.ends_with(" 3")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        voters,
        [
            "zeta_group_live_voters{group=\"0\"} 3",
            "zeta_group_live_voters{group=\"1\"} 3",
            "zeta_group_live_voters{group=\"2\"} 3",
            "zeta_group_voters{group=\"0\"} 3",
            "zeta_group_voters{group=\"1\"} 3",
            "zeta_group_voters{group=\"2\"} 3",
        ]
    );
    // At least the ten puts: one sent to a node that just lost its group's
    // leadership is answered `NOT_LEADER` and sent again.
    let puts = total("zeta_request_duration_seconds_count{op=\"put\"}");
    // Each write waited for a thread and for a majority (R-OBS-4), and the client's trip to the node is not among the stages.
    // To be applied is part of the commit.
    for stage in ["queue", "commit"] {
        let series = format!("zeta_request_stage_duration_seconds_count{{stage=\"{stage}\"}}");
        assert!(total(&series) >= 10, "{stage}: {metrics:?}");
    }
    let redirected = total("zeta_request_errors_total{op=\"put\",code=\"not_leader\"}");
    assert_eq!(puts - redirected, 10, "{metrics:?}");
    assert_eq!(
        total("zeta_request_errors_total{op=\"get\",code=\"keyspace_not_found\"}"),
        1,
        "{metrics:?}"
    );
    // Errors that have not happened are 0, or the first would not show.
    let none = "\nzeta_request_errors_total{op=\"put\",code=\"storage\"} 0\n";
    assert!(metrics.iter().any(|m| m.contains(none)), "{metrics:?}");

    let (code, status) = admin_get(admin, "/status").await;
    assert_eq!(code, 200);
    assert!(status.contains("node 1"), "{status}");
    assert!(
        status.lines().any(|l| l.trim_start().starts_with("1 ")),
        "{status}"
    );
    assert_eq!(admin_get(admin, "/nothing").await.0, 404);
    for (_, n) in nodes {
        n.kill();
    }
}

/// One series' value in a Prometheus text page.
fn metric(page: &str, series: &str) -> u64 {
    page.lines()
        .find_map(|l| l.strip_prefix(series))
        .unwrap_or_else(|| panic!("no {series} in {page}"))
        .trim()
        .parse()
        .unwrap()
}

/// Every metric says what it is, is named as Prometheus names them, has
/// only labels with few values known in advance, and is in the guide.
// spec: R-OBS-1
#[tokio::test(flavor = "multi_thread")]
async fn metrics_are_well_formed_and_documented() {
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 10).await;
    assert!(c.get("missing", &tuple![1u64]).await.is_err());
    let (_, page) = admin_get(server.admin_addr.unwrap(), "/metrics").await;
    let guide = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/cluster.md");
    let guide = std::fs::read_to_string(guide).unwrap();
    let mut kinds = BTreeMap::new();
    let mut current = "";
    for l in page.lines() {
        if let Some(help) = l.strip_prefix("# HELP ") {
            let (name, text) = help.split_once(' ').unwrap();
            assert!(text.ends_with('.'), "{l}");
            assert!(
                guide.contains(&format!("`{name}")),
                "{name} is not in the guide"
            );
            current = name;
        } else if let Some(kind) = l.strip_prefix("# TYPE ") {
            let (name, kind) = kind.split_once(' ').unwrap();
            assert_eq!(name, current, "its help comes first");
            assert!(kinds.insert(name, kind).is_none(), "{name} comes twice");
            assert_eq!(kind == "counter", name.ends_with("_total"), "{l}");
            assert!(kind != "histogram" || name.ends_with("_seconds"), "{l}");
        } else {
            let (series, value) = l.rsplit_once(' ').unwrap();
            assert!(value.parse::<f64>().unwrap() >= 0.0, "{l}");
            let (name, labels) = series.split_once('{').unwrap_or((series, ""));
            let part = name.strip_prefix(current).unwrap_or_else(|| panic!("{l}"));
            let histogram = kinds[current] == "histogram";
            assert!(
                part.is_empty() || histogram && ["_bucket", "_sum", "_count"].contains(&part),
                "{l}"
            );
            for label in labels.trim_end_matches('}').split_terminator("\",") {
                let (label, _) = label.split_once("=\"").unwrap();
                assert!(METRIC_LABELS.contains(&label), "{l}");
            }
        }
    }
    // The dashboard (deploy/observability) asks for none that is not there.
    let dashboard = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/observability/grafana/dashboards/zeta.json"
    );
    let dashboard = std::fs::read_to_string(dashboard).unwrap();
    let words = dashboard.split(|c: char| !c.is_ascii_alphanumeric() && c != '_');
    let asked: BTreeSet<_> = words.filter(|w| w.starts_with("zeta_")).collect();
    assert!(asked.len() > 40, "{asked:?}");
    for name in asked {
        let family = ["_bucket", "_sum", "_count"]
            .iter()
            .find_map(|part| name.strip_suffix(part))
            .unwrap_or(name);
        assert!(kinds.contains_key(family), "{name} does not exist");
    }
    server.kill();
}

/// The labels metrics may have: none has a value for each key, keyspace,
/// session or client.
const METRIC_LABELS: [&str; 16] = [
    "code", "dir", "le", "level", "link", "node", "op", "peer", "group", "reason", "region",
    "stage", "thread", "version", "work", "zone",
];

/// A node that restarts behind is not ready until it has applied what its
/// leader had committed: knowing the leader, and applying what the node
/// itself knows to be committed, is not enough, since a follower learns
/// only the commit index of entries it already holds.
// spec: R-K8S-5
#[tokio::test(flavor = "multi_thread")]
async fn a_node_behind_is_not_ready_until_it_catches_up() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let leader = wait_for_leader(&nodes).await;
    // Node 3 stops before the writes, unless it leads.
    let behind = if leader == 3 { 2 } else { 3 };
    nodes.remove(&behind).unwrap().kill();
    let c = Client::connect(nodes[&leader].addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    for i in 0..20 {
        write_range(&c, i * 100, (i + 1) * 100).await;
    }
    let (_, page) = admin_get(nodes[&leader].admin_addr.unwrap(), "/metrics").await;
    let committed = metric(&page, "zeta_group_commit_index{group=\"0\"}");

    let late = Server::start(cfg(behind)).await.unwrap();
    let admin = late.admin_addr.unwrap();
    let mut became_ready = false;
    for _ in 0..1000 {
        if admin_get(admin, "/readyz").await.0 == 200 {
            let (_, page) = admin_get(admin, "/metrics").await;
            let applied = metric(&page, "zeta_group_applied_index{group=\"0\"}");
            assert!(applied >= committed, "ready at {applied} of {committed}");
            became_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(became_ready, "never ready");
    late.kill();
    for (_, n) in nodes {
        n.kill();
    }
}

/// Wait until a node's admin endpoint says it is ready; its status page
/// at that moment.
async fn wait_ready(server: &Server, what: &str) -> String {
    let admin = server.admin_addr.unwrap();
    for _ in 0..30000 {
        if admin_get(admin, "/readyz").await.0 == 200 {
            return admin_get(admin, "/status").await.1;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let (_, status) = admin_get(admin, "/status").await;
    panic!("{what} never became ready:\n{status}");
}

/// Wait until the server knows that each of the first `groups` groups has this
/// many voters.
async fn wait_for_votes(server: &Server, groups: usize, voters: usize) {
    let mut status = String::new();
    for _ in 0..3000 {
        status = admin_get(server.admin_addr.unwrap(), "/status").await.1;
        let members = status.split("group  voters  (learners)\n").nth(1).unwrap();
        // A group's number, its voters, and its learners in brackets.
        let vote = |l: &str| {
            l.split_whitespace()
                .skip(1)
                .filter(|t| !t.starts_with('('))
                .count()
        };
        let mut lines = members.lines().take(groups);
        if lines.all(|l| vote(l) == voters) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("not {voters} voters in each group:\n{status}");
}

async fn check_values(c: &Client, to: u64) {
    for i in 0..to {
        let r = c.get("k", &tuple![i]).await.unwrap();
        assert_eq!(
            r.map(|r| r.value),
            Some(i.to_be_bytes().to_vec()),
            "record {i}"
        );
    }
}

/// A node whose data was lost comes back as a new replica of its slot: it
/// joins every group as a learner, is made a voter once caught up, and the
/// replica it replaces is removed. Only then is it ready; afterwards the
/// cluster survives losing another node, which it would not if the lost
/// replica still counted towards each quorum.
// spec: R-REPL-4, R-REPL-4a, R-K8S-5, R-K8S-6, R-HA-1
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_lost_its_data_rejoins_as_a_new_replica() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 2,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    assert!(
        nodes.iter().all(|(slot, n)| n.id() == *slot),
        "founders keep their slots"
    );
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 300).await;

    nodes.remove(&3).unwrap().kill();
    std::fs::remove_dir_all(data.join("n3")).unwrap();
    write_range(&c, 300, 400).await;

    let back = Server::start(cfg(3)).await.unwrap();
    assert_eq!(zeta_server::slot_of(back.id()), 3);
    assert_ne!(back.id(), 3, "a node with lost data is a new replica");
    // Ready only once the lost replica is out of every group.
    let status = wait_ready(&back, "the rejoined node").await;
    // Each line of the members table: the group, then its members.
    let members = status.split("group  voters  (learners)\n").nth(1).unwrap();
    let ids: Vec<&str> = members
        .split("\n\n")
        .next()
        .unwrap()
        .lines()
        .flat_map(|l| l.split_whitespace().skip(1))
        .map(|t| t.trim_matches(|c| c == '(' || c == ')'))
        .collect();
    assert!(
        !ids.contains(&"3"),
        "ready with replica 3 still a member:\n{status}"
    );
    assert!(ids.contains(&back.id().to_string().as_str()), "{status}");
    // Named by its slot, as before.
    wait_for_holders(back.addr, &vec![vec![1, 2, 3]; 3]).await;
    nodes.insert(3, back);

    // A restart keeps the new identity.
    let id = nodes[&3].id();
    nodes.remove(&3).unwrap().kill();
    let again = start_again(|| cfg(3)).await;
    assert_eq!(again.id(), id);
    wait_ready(&again, "the restarted node").await;
    nodes.insert(3, again);

    // Voters are now 1, 2 and the new replica: two of them form a quorum.
    nodes.remove(&1).unwrap().kill();
    write_range(&c, 400, 500).await;
    check_values(&c, 500).await;
}

/// A node added to a cluster joins it, though the others started without
/// its address: it announces the address while joining, and again when it comes
/// back under another one.
// spec: R-REPL-4a, R-K8S-6
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_grows_by_a_node() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=4)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let three: BTreeMap<u64, String> = peers.range(1..=3).map(|(k, v)| (*k, v.clone())).collect();
    let cfg = |id, peers: &BTreeMap<u64, String>| Config {
        // As many as there are founders. The fourth learns of them.
        groups: 0,
        // Room for the fourth node in every group.
        replication_factor: 4,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id, &three))).collect()).await;
    let seeds: Vec<String> = three.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 300).await;

    let fourth = Server::start(cfg(4, &peers)).await.unwrap();
    assert_eq!(zeta_server::slot_of(fourth.id()), 4);
    wait_ready(&fourth, "the added node").await;
    nodes.insert(4, fourth);
    let counts: Vec<u32> = nodes.values().map(Server::groups).collect();
    assert_eq!(counts, [3; 4]);

    nodes.remove(&4).unwrap().kill();
    write_range(&c, 300, 350).await;
    let mut moved = peers.clone();
    moved.insert(4, format!("127.0.0.1:{}", free_port()));
    let fourth = start_again(|| cfg(4, &moved)).await;
    wait_ready(&fourth, "the node with another address").await;
    nodes.insert(4, fourth);

    // Four voters: losing one leaves a quorum of three.
    nodes.remove(&1).unwrap().kill();
    let c = Client::connect(nodes[&4].addr).await.unwrap();
    write_range(&c, 350, 400).await;
    check_values(&c, 400).await;
}

/// A node on its own has one group unless told otherwise, and keeps to that as
/// it becomes a cluster: neither it nor the one that joins needs to be told.
// spec: R-PART-5, R-REPL-4a
#[tokio::test(flavor = "multi_thread")]
async fn a_lone_node_becomes_a_cluster() {
    let data = temp_path();
    let two: BTreeMap<u64, String> = (1..=2)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let one = two.range(..=1).map(|(k, v)| (*k, v.clone())).collect();
    let cfg = |id, peers: &BTreeMap<u64, String>| Config {
        groups: 0,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, peers, &data)
    };
    let alone = Server::start(cfg(1, &one)).await.unwrap();
    assert_eq!(alone.groups(), 1);
    let c = Client::connect(alone.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 100).await;
    alone.stop().await;

    let first = start_again(|| cfg(1, &two)).await;
    let second = Server::start(cfg(2, &two)).await.unwrap();
    wait_ready(&second, "the added node").await;
    assert_eq!((first.groups(), second.groups()), (1, 1));
    let c = Client::connect(second.addr).await.unwrap();
    write_range(&c, 100, 200).await;
    check_values(&c, 200).await;
    first.kill();
    second.kill();
}

/// Five nodes with three replicas of each group: every node serves every
/// request, whatever it holds; losing a node loses nothing, nor does losing
/// its disk; and a node that is added when every group has its replicas
/// serves without any.
// spec: R-HA-1, R-PART-6, R-REPL-4a, R-WIRE-2, R-CONS-3, R-K8S-5
#[tokio::test(flavor = "multi_thread")]
async fn groups_are_on_some_of_the_nodes() {
    use zeta_client::raw::ReadMode;
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=6)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let five: BTreeMap<u64, String> = peers.range(1..=5).map(|(k, v)| (*k, v.clone())).collect();
    let cfg = |id, peers: &BTreeMap<u64, String>| Config {
        groups: 5,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, peers, &data)
    };
    let mut nodes = start_nodes((1..=5).map(|id| (id, cfg(id, &five))).collect()).await;
    for n in nodes.values() {
        wait_ready(n, "a founder").await;
    }
    let founded = [
        vec![1, 2, 3, 4, 5],
        vec![2, 3, 4],
        vec![3, 4, 5],
        vec![1, 4, 5],
        vec![1, 2, 5],
        vec![1, 2, 3],
    ];
    for n in nodes.values() {
        wait_for_holders(n.addr, &founded).await;
    }
    // Only its own groups show in a node's metrics.
    let (_, page) = admin_get(nodes[&1].admin_addr.unwrap(), "/metrics").await;
    let shown = |name: &str| -> Vec<String> {
        let of = page.lines().filter(|l| l.starts_with(name));
        of.map(|l| l[name.len()..].to_string()).collect()
    };
    assert_eq!(shown("zeta_group_has_leader{").len(), 6, "{page}");
    let applied = shown("zeta_group_applied_index{group=");
    let groups: Vec<&str> = applied.iter().map(|l| &l[1..2]).collect();
    assert_eq!(groups, ["0", "3", "4", "5"], "{page}");

    // A keyspace in each group.
    let ks = |i: usize| format!("k{i}");
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds[..5]).await.unwrap();
    for i in 0..5 {
        c.create_keyspace(&ks(i), &[]).await.unwrap();
    }
    let mut round = 0u64;
    // Through each node alone: a write, a strong and a session read and a
    // scan in every group, and a transaction across all of them.
    let mut serve = async |nodes: &BTreeMap<u64, Server>, what: &str| {
        for (id, n) in nodes {
            round += 1;
            let value = round.to_be_bytes().to_vec();
            let c = Client::connect(n.addr).await.unwrap();
            let session = c.with_read_mode(ReadMode::Session);
            for i in 0..5 {
                let at = format!("{what}: node {id}, {}", ks(i));
                let put = c.put(&ks(i), tuple![1u64], value.clone()).await;
                put.unwrap_or_else(|e| panic!("{at}: {e}"));
                for c in [&c, &session] {
                    let got = c.get(&ks(i), &tuple![1u64]).await;
                    let got = got.unwrap_or_else(|e| panic!("{at}: {e}")).unwrap();
                    assert_eq!(got.value, value, "{at}");
                    let all = ScanRequest::prefix(ks(i), None, tuple![], 10);
                    let page = c.scan(&all).await.unwrap_or_else(|e| panic!("{at}: {e}"));
                    assert_eq!(page.items[0].record.value, value, "{at}");
                }
            }
            let puts = (0..5).map(|i| WriteOp::Put {
                keyspace: ks(i),
                pk: tuple![2u64],
                value: value.clone(),
                keys: None,
                cond: None,
                ttl_ms: None,
            });
            let txn = Txn {
                ops: puts.collect(),
                ..Txn::default()
            };
            let done = c.txn(&txn).await;
            let done = done.unwrap_or_else(|e| panic!("{what}: node {id}: {e}"));
            assert!(matches!(done, TxnOutcome::Committed(_)), "{what}: {done:?}");
        }
    };
    serve(&nodes, "all up").await;

    // Any one node may go, with its disk.
    nodes.remove(&1).unwrap().kill();
    serve(&nodes, "node 1 down").await;
    std::fs::remove_dir_all(data.join("n1")).unwrap();
    let back = Server::start(cfg(1, &five)).await.unwrap();
    wait_ready(&back, "the node that lost its disk").await;
    wait_for_holders(back.addr, &founded).await;
    nodes.insert(1, back);
    serve(&nodes, "node 1 back").await;
    nodes.remove(&2).unwrap().kill();
    serve(&nodes, "node 2 down").await;
    nodes.insert(2, start_again(|| cfg(2, &five)).await);
    wait_ready(&nodes[&2], "the restarted node").await;

    // Two nodes down, and group 1 with them: one alone of its three cannot
    // go on. A node removed then stays until it is back and the group has
    // another in its place.
    for id in [2, 3] {
        nodes.remove(&id).unwrap().kill();
    }
    let down = |n: &[Node]| n.iter().filter(|n| !n.live).count() == 2;
    wait_nodes(&c, "two nodes are down", down).await;
    c.remove_nodes(&[2]).await.unwrap();
    let n = wait_nodes(&c, "all but the stuck groups left node 2", |n| {
        n.iter().any(|n| n.slot == 2 && n.replicas == 2 && !n.live)
    })
    .await;
    assert!(n.iter().any(|n| n.slot == 2 && n.member), "{n:?}");
    let moving = async |n: &Server, groups: &str| {
        let line = format!("zeta_moving_groups {groups}\n");
        let mut page = String::new();
        for _ in 0..500 {
            page = admin_get(n.admin_addr.unwrap(), "/metrics").await.1;
            if page.contains(&line) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("not {groups} moving: {page}");
    };
    moving(&nodes[&4], "2").await;
    for id in [2, 3] {
        nodes.insert(id, start_again(|| cfg(id, &five)).await);
    }
    let out = |slot| {
        move |n: &[Node]| {
            let left = |n: &Node| n.slot == slot && n.removed && !n.member && n.replicas == 0;
            n.iter().any(left)
        }
    };
    wait_nodes(&c, "node 2 is out", out(2)).await;
    nodes.remove(&2).unwrap().kill();
    // Who holds the groups, as their leaders say once a second: each is on so
    // many nodes, and all of them on these only.
    let on = async |n: &Server, factor: usize, nodes: &[u64]| {
        let mut held = Vec::new();
        for _ in 0..500 {
            held = holders(n.addr).await;
            let these = |h: &Vec<u64>| h.iter().all(|s| nodes.contains(s));
            if held[0] == nodes && held[1..].iter().all(|h| h.len() == factor && these(h)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("not on {factor} of {nodes:?} each: {held:?}");
    };
    on(&nodes[&4], 3, &[1, 3, 4, 5]).await;
    serve(&nodes, "node 2 removed").await;

    // A sixth node takes its share of the replicas.
    let sixth = Server::start(cfg(6, &peers)).await.unwrap();
    wait_ready(&sixth, "the added node").await;
    nodes.insert(6, sixth);
    let even = |n: &[Node]| n.iter().filter(|n| n.replicas == 3).count() == 5;
    wait_nodes(&c, "every node has as many replicas", even).await;
    on(&nodes[&6], 3, &[1, 3, 4, 5, 6]).await;
    moving(&nodes[&6], "0").await;
    serve(&nodes, "with a sixth node").await;

    // A removal can be taken back while the node still has replicas; one that
    // is not ends with the node out, though it is up. Down to fewer nodes than
    // the factor, the groups are on those that are left.
    c.remove_nodes(&[3]).await.unwrap();
    c.admit_nodes(&[3]).await.unwrap();
    wait_nodes(&c, "node 3 stays", even).await;
    wait_ready(&nodes[&3], "node 3").await;
    for id in [1, 3, 4] {
        c.remove_nodes(&[id]).await.unwrap();
        wait_nodes(&c, "a node is out", out(id)).await;
        let (code, why) = admin_get(nodes[&id].admin_addr.unwrap(), "/readyz").await;
        assert!(code == 503 && why.contains("removed"), "{why}");
        nodes.remove(&id).unwrap().kill();
        serve(&nodes, &format!("node {id} removed")).await;
    }
    on(&nodes[&5], 2, &[5, 6]).await;
}

/// The nodes, once `is` says they are as they are to be.
async fn wait_nodes(c: &Client, what: &str, is: impl Fn(&[Node]) -> bool) -> Vec<Node> {
    let mut last = Err(Error::DeadlineExceeded);
    for _ in 0..3000 {
        last = c.nodes().await;
        if let Ok(n) = &last
            && is(n)
        {
            return last.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}: {last:?}");
}

/// Nodes of three zones: every group has a replica in each, and every node as
/// many as the others.
// spec: R-PART-7, R-HA-5
#[tokio::test(flavor = "multi_thread")]
async fn replicas_spread_over_the_zones() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=6)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    // Where they are founded, two of three are in one zone.
    let zone = |id: u64| ["a", "b", "c"][(id as usize - 1) / 2];
    let cfg = |id| Config {
        groups: 4,
        zone: Some(zone(id).into()),
        ..node_config(id, &peers, &data)
    };
    let nodes = start_nodes((1..=6).map(|id| (id, cfg(id))).collect()).await;
    let c = Client::connect(nodes[&1].addr).await.unwrap();
    let even = |n: &[Node]| n.len() == 6 && n.iter().all(|n| n.replicas == 2);
    let mut held = Vec::new();
    for _ in 0..3000 {
        wait_nodes(&c, "every node has two replicas", even).await;
        held = holders(nodes[&1].addr).await;
        let spread = |h: &Vec<u64>| {
            let zones: std::collections::BTreeSet<_> = h.iter().map(|&s| zone(s)).collect();
            h.len() == 3 && zones.len() == 3
        };
        if held[1..].iter().all(spread) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("not in every zone: {held:?}");
}

/// A read in a mode on node `addr`, asked not to be forwarded if `no_forward`.
async fn raw_read(
    addr: std::net::SocketAddr,
    mode: zeta_proto::pb::read_mode::Mode,
    op: zeta_proto::pb::request::Op,
    no_forward: bool,
) -> zeta_proto::pb::Response {
    use zeta_proto::pb;
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = pb::Request {
        timeout_ms: 5000,
        read: Some(pb::ReadMode { mode: Some(mode) }),
        op: Some(op),
        ..Default::default()
    };
    raw_request(&mut s, &req, no_forward).await
}

/// Reads in every mode (R-CONS-3): a follower serves a snapshot it has
/// resolved, and sends what it cannot serve to the leader, by a redirect
/// or by forwarding; a session reads its own writes and never goes back;
/// a read at a timestamp sees the state then, wherever it is served; and
/// every response reports its timestamp (R-CONS-4..6).
// spec: R-CONS-3, R-CONS-4, R-CONS-5, R-CONS-6
#[tokio::test(flavor = "multi_thread")]
async fn reads_in_every_mode() {
    use zeta_client::raw::ReadMode;
    use zeta_proto::{self as wire, pb};
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let nodes = start_nodes(
        (1..=3)
            .map(|id| (id, node_config(id, &peers, &data)))
            .collect(),
    )
    .await;
    // Another would hand the group over midway, and the redirects below
    // would name a stale one.
    let leader = wait_for_settled_leader(&nodes).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let session = c.with_read_mode(ReadMode::Session);
    // Read-your-writes and monotonic reads, from whichever replica.
    let mut seen = 0;
    let mut stamps = Vec::new();
    for i in 1..=60u64 {
        c.put("k", tuple![1u64], i.to_be_bytes().to_vec())
            .await
            .unwrap();
        let t = c.session_ts();
        assert!(t > seen, "a write's timestamp is reported and grows");
        seen = t;
        stamps.push((t, i));
        let got = session.get("k", &tuple![1u64]).await.unwrap().unwrap();
        assert_eq!(
            got.value,
            i.to_be_bytes().to_vec(),
            "the session reads its write"
        );
        assert!(session.session_ts() >= t);
    }
    // A snapshot at an earlier timestamp is the state then, from any node.
    for &(t, i) in stamps.iter().step_by(7) {
        let r = c
            .with_read_mode(ReadMode::AsOf(t))
            .get("k", &tuple![1u64])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.value, i.to_be_bytes().to_vec(), "as of {t}");
    }
    // A bounded read gives one of the values written, never an unknown one.
    let bounded = c.with_read_mode(ReadMode::Bounded(Duration::from_secs(5)));
    for _ in 0..10 {
        let r = bounded.get("k", &tuple![1u64]).await.unwrap().unwrap();
        assert!(
            stamps
                .iter()
                .any(|(_, i)| r.value == i.to_be_bytes().to_vec())
        );
    }
    // Each read reports its own snapshot's timestamp, whoever serves it: one
    // at that timestamp finds the same.
    for mode in [&session, &bounded] {
        for _ in 0..10 {
            let (r, ts) = mode.get_ts("k", &tuple![1u64]).await.unwrap();
            let then = c.with_read_mode(ReadMode::AsOf(ts));
            let again = then.get_ts("k", &tuple![1u64]).await.unwrap();
            assert_eq!(again, (r, ts));
        }
    }
    // A scan in a mode reports its snapshot's timestamp.
    let page = c
        .with_read_mode(ReadMode::AsOf(stamps[10].0))
        .scan(&ScanRequest {
            keyspace: "k".into(),
            index: None,
            start: std::ops::Bound::Unbounded,
            end: std::ops::Bound::Unbounded,
            reverse: false,
            limit: 10,
            cursor: None,
            filters: vec![],
        })
        .await
        .unwrap();
    assert_eq!(page.ts, stamps[10].0);
    assert_eq!(page.items[0].record.value, 11u64.to_be_bytes().to_vec());
    // A follower serves a snapshot it has resolved itself.
    let follower = (1..=3).find(|id| *id != leader).unwrap();
    let addr = |id: u64| peers[&id].parse::<std::net::SocketAddr>().unwrap();
    let get = || {
        pb::request::Op::Get(pb::GetRequest {
            keyspace: "k".into(),
            pk: Some(wire::tuple_to_pb(&tuple![1u64])),
        })
    };
    let (t, _) = stamps[5];
    let mut served = None;
    for _ in 0..200 {
        let r = raw_read(addr(follower), pb::read_mode::Mode::AsOf(t), get(), true).await;
        match r.result {
            Some(pb::response::Result::Get(g)) => {
                served = Some((g, r.ts));
                break;
            }
            _ => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    let (g, ts) = served.expect("the follower resolves the timestamp");
    assert_eq!(ts, t);
    assert_eq!(
        g.record.unwrap().value.to_vec(),
        6u64.to_be_bytes().to_vec()
    );
    // One it is not fresh enough for goes to the leader: a redirect naming
    // it, or forwarded there and served as a strong read.
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let ahead = pb::read_mode::Mode::Session(hlc::from_millis(wall + 400));
    let r = raw_read(addr(follower), ahead, get(), true).await;
    let Some(pb::response::Result::Error(e)) = r.result else {
        panic!("{r:?}")
    };
    assert_eq!(e.code, pb::ErrorCode::NotLeader as i32);
    assert_eq!(e.message, peers[&leader]);
    // So does a timestamp it has not resolved: never an older snapshot.
    let later = pb::read_mode::Mode::AsOf(hlc::from_millis(wall + 800));
    let r = raw_read(addr(follower), later, get(), true).await;
    let Some(pb::response::Result::Error(e)) = r.result else {
        panic!("{r:?}")
    };
    assert_eq!(e.code, pb::ErrorCode::NotLeader as i32);
    let r = raw_read(addr(follower), ahead, get(), false).await;
    let Some(pb::response::Result::Get(g)) = r.result else {
        panic!("{r:?}")
    };
    assert_eq!(
        g.record.unwrap().value.to_vec(),
        60u64.to_be_bytes().to_vec()
    );
    assert!(
        r.ts >= seen,
        "a strong read is at least as new as every write"
    );
    // A timestamp no node's clock could have given out is refused, by
    // the leader as by a follower: no wait would resolve it (T-066).
    for id in [leader, follower] {
        for forged in [
            pb::read_mode::Mode::Session(u64::MAX / 2),
            pb::read_mode::Mode::AsOf(hlc::from_millis(wall + 60_000)),
        ] {
            let r = raw_read(addr(id), forged, get(), false).await;
            let Some(pb::response::Result::Error(e)) = r.result else {
                panic!("{r:?}")
            };
            assert_eq!(e.code, pb::ErrorCode::InvalidArgument as i32);
        }
    }
    // Only reads take a mode.
    let put = wire::write_op_to_pb(&WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![2u64],
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    });
    let r = raw_read(addr(leader), pb::read_mode::Mode::AsOf(t), put, false).await;
    let Some(pb::response::Result::Error(e)) = r.result else {
        panic!("{r:?}")
    };
    assert_eq!(e.code, pb::ErrorCode::InvalidArgument as i32);
    for (_, n) in nodes {
        n.kill();
    }
}

/// A subscription to keyspaces in several groups, served by any replica,
/// holds the database's state at every watermark, across them all: with
/// cross-group transfers running, its balances always add up. Resumed
/// from any event's cursor, it carries on (R-CDC-1..4, R-CDC-6).
// spec: R-CDC-1, R-CDC-2, R-CDC-3, R-CDC-4, R-CDC-6
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_holds_the_state_at_each_watermark() {
    subscription(false).await;
}

/// The same while the shards move from group to group.
// spec: R-CDC-1, R-CDC-3, R-PART-8, R-TXN-6
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_goes_on_while_shards_move() {
    subscription(true).await;
}

/// Keyspaces with nothing new do not hold up one that has: a subscription
/// pauses after a round of all of them, not after each.
// spec: R-CDC-1
#[tokio::test(flavor = "multi_thread")]
async fn quiet_keyspaces_do_not_hold_up_a_busy_one() {
    use zeta_client::{Event, SubscribeFrom};
    let (server, c) = start().await;
    let names: Vec<String> = (0..40).map(|i| format!("k{i:02}")).collect();
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let mut sub = c
        .api()
        .subscribe(names.iter().map(String::as_str), SubscribeFrom::Now)
        .await
        .unwrap();
    let mut longest = Duration::ZERO;
    for i in 0..3u64 {
        // It pauses for longer each time that nothing comes.
        let quiet = tokio::time::sleep(Duration::from_millis(1500));
        tokio::pin!(quiet);
        loop {
            tokio::select! {
                _ = &mut quiet => break,
                e = sub.next() => assert!(matches!(e.unwrap(), Event::Watermark(_))),
            }
        }
        let written = std::time::Instant::now();
        c.put(&names[20], tuple![i], [1]).await.unwrap();
        while matches!(sub.next().await.unwrap(), Event::Watermark(_)) {}
        longest = longest.max(written.elapsed());
    }
    // Up to eight seconds with a pause after each.
    assert!(longest < Duration::from_secs(2), "{longest:?}");
    server.kill();
}

/// One page of keyspace `a`'s feed, which may wait, and how long that took.
async fn feed_page(
    addr: std::net::SocketAddr,
    from: zeta_proto::pb::changes_request::From,
    wait_ms: u32,
    upto: Option<u64>,
) -> (zeta_proto::pb::ChangesResponse, Duration) {
    use zeta_proto::pb;
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = pb::Request {
        timeout_ms: 30_000,
        op: Some(pb::request::Op::Changes(pb::ChangesRequest {
            keyspace: "a".into(),
            from: Some(from),
            limit: 10,
            upto,
            wait_ms,
            ..Default::default()
        })),
        ..Default::default()
    };
    let began = std::time::Instant::now();
    loop {
        match raw_request(&mut s, &req, false).await.result {
            Some(pb::response::Result::Changes(p)) => return (p, began.elapsed()),
            // It reads only so many pages at once.
            Some(pb::response::Result::Error(e)) if e.code == pb::ErrorCode::Overloaded as i32 => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            r => panic!("{r:?}"),
        }
    }
}

/// Less than the 10 s that requests here may wait, and far more than one takes that
/// does not.
const NOT_WAITED: Duration = Duration::from_secs(5);

/// A request for a feed's next page waits until there is a change, but not for
/// other writes to the same group, and no longer than it asked to. That is not
/// counted as time the node took. A node with no place for it answers at once.
// spec: R-CDC-6, R-OBS-1
#[tokio::test(flavor = "multi_thread")]
async fn a_feed_waits_for_a_change() {
    use zeta_proto::pb;
    use zeta_proto::pb::changes_request::From;
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    for ks in ["a", "b"] {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let admin = server.admin_addr.unwrap();
    let start = From::Beginning(pb::Empty {});
    let (first, took) = feed_page(server.addr, start.clone(), 0, None).await;
    assert!(first.changes.is_empty() && took < NOT_WAITED);

    // Writes to another keyspace of the group.
    let other = tokio::spawn({
        let c = c.clone();
        async move {
            loop {
                c.put("b", tuple![1u64], [1]).await.unwrap();
            }
        }
    });
    let at = From::Cursor(first.cursor.clone());
    let (none, took) = feed_page(server.addr, at, 1500, None).await;
    other.abort();
    assert!(none.changes.is_empty(), "{none:?}");
    assert!(took >= Duration::from_millis(1500), "{took:?}");
    assert!(none.watermark > first.watermark, "the watermark moved on");

    let at = From::Cursor(none.cursor.clone());
    let waiting = tokio::spawn(feed_page(server.addr, at, 10_000, None));
    while !admin_get(admin, "/metrics")
        .await
        .1
        .contains("\nzeta_feed_waits 1\n")
    {
        assert!(!waiting.is_finished(), "it does not wait");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    c.put("a", tuple![7u64], [1]).await.unwrap();
    let (page, took) = waiting.await.unwrap();
    assert_eq!(page.changes.len(), 1);
    assert!(page.watermark >= Some(page.changes[0].ts));
    assert!(took < NOT_WAITED, "{took:?}");
    let (_, m) = admin_get(admin, "/metrics").await;
    assert!(m.contains("\nzeta_feed_waits 0\n"));
    let sum = "zeta_request_duration_seconds_sum{op=\"changes\"} ";
    let sum = m.lines().find_map(|l| l.strip_prefix(sum)).unwrap();
    assert!(sum.parse::<f64>().unwrap() < 1.4, "{sum} s without waiting");

    // Where the round is to end, there is nothing to wait for.
    let at = From::Cursor(page.cursor.clone());
    let (_, took) = feed_page(server.addr, at, 10_000, page.watermark).await;
    assert!(took < NOT_WAITED, "{took:?}");
    server.kill();

    let server = Server::start(Config {
        max_inflight_per_conn: 1,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("a", &[]).await.unwrap();
    let (_, took) = feed_page(server.addr, start, 10_000, None).await;
    assert!(took < NOT_WAITED, "{took:?}");
    server.kill();
}

/// Requests for a feed wait at any replica, more of them than it reads pages at
/// once, and all get the change.
// spec: R-CDC-6
#[tokio::test(flavor = "multi_thread")]
async fn a_feed_waits_at_every_replica() {
    use zeta_proto::pb;
    use zeta_proto::pb::changes_request::From;
    let (peers, data) = three_peers();
    let cfgs = (1..=3).map(|id| (id, node_config(id, &peers, &data)));
    let nodes = start_nodes(cfgs.collect()).await;
    wait_for_settled_leader(&nodes).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("a", &[]).await.unwrap();
    let mut waiting = tokio::task::JoinSet::new();
    for n in nodes.values() {
        let start = From::Beginning(pb::Empty {});
        let (page, _) = feed_page(n.addr, start, 0, None).await;
        assert!(page.changes.is_empty());
        for _ in 0..20 {
            let at = From::Cursor(page.cursor.clone());
            waiting.spawn(feed_page(n.addr, at, 10_000, None));
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(waiting.try_join_next().is_none(), "one does not wait");
    c.put("a", tuple![7u64], [1]).await.unwrap();
    for (page, took) in waiting.join_all().await {
        assert_eq!(page.changes.len(), 1, "{page:?}");
        assert!(took < NOT_WAITED, "{took:?}");
    }
    for (_, n) in nodes {
        n.kill();
    }
}

async fn subscription(moves: bool) {
    use zeta_client::{Change, Event, SubscribeFrom};
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 3,
        ..node_config(id, &peers, &data)
    };
    let nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let names = three_keyspaces_in_three_groups();
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    const ACCOUNTS: u64 = 10;
    const FUNDS: i64 = 1000;
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
        for a in 0..ACCOUNTS {
            c.put(ks, tuple![a], encode_number(FUNDS).to_vec())
                .await
                .unwrap();
        }
    }
    let total = 3 * ACCOUNTS as i64 * FUNDS;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tasks = Vec::new();
    for w in 0..4u64 {
        let (c, names, stop) = (c.clone(), names.clone(), stop.clone());
        tasks.push(tokio::spawn(async move {
            let mut i = w;
            while !stop.load(Ordering::Relaxed) {
                i = i
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let from = (i >> 33) as usize % 3;
                let to = (from + 1 + (i >> 40) as usize % 2) % 3;
                let amount = 1 + (i >> 50) as i64 % 50;
                let add = |ks: &str, a: u64, d: i64| WriteOp::Add {
                    keyspace: ks.into(),
                    pk: tuple![a],
                    delta: d,
                    min: Some(0),
                    max: None,
                    cond: None,
                    ttl_ms: None,
                };
                let t = Txn {
                    conditions: vec![],
                    ops: vec![
                        add(&names[from], (i >> 20) % ACCOUNTS, -amount),
                        add(&names[to], (i >> 24) % ACCOUNTS, amount),
                    ],
                };
                let _ = c.txn(&t).await;
            }
        }));
    }
    let mover = moves.then(|| keep_moving(c.clone(), names.clone(), 3, stop.clone()));
    let keyspaces: Vec<&str> = names.iter().map(|s| s.as_str()).collect();
    let subscribe = |from| {
        let sub = c.api().subscribe(keyspaces.iter().copied(), from);
        sub.into_future()
    };
    let mut sub = subscribe(SubscribeFrom::Beginning).await.unwrap();
    let mut state: BTreeMap<(String, Tuple), i64> = BTreeMap::new();
    let mut watermarks = Vec::new();
    let mut resumed = false;
    let mut events = 0u64;
    let started = std::time::Instant::now();
    // Long enough for several moves, too.
    while watermarks.len() < 12 || moves && started.elapsed() < Duration::from_secs(1) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "watermarks keep coming"
        );
        match tokio::time::timeout(Duration::from_secs(10), sub.next())
            .await
            .expect("an event within 10 s")
            .unwrap()
        {
            Event::Change(Change {
                keyspace,
                pk,
                record,
                cursor,
                ..
            }) => {
                match record {
                    Some(r) => state.insert((keyspace, pk), decode_number(&r.value).unwrap()),
                    None => state.remove(&(keyspace, pk)),
                };
                events += 1;
                // Once, stop after a change and resume from its cursor.
                if !resumed && watermarks.len() >= 4 {
                    resumed = true;
                    drop(sub);
                    sub = subscribe(SubscribeFrom::Cursor(cursor)).await.unwrap();
                }
            }
            Event::Watermark(w) => {
                let ts = u64::from(w.ts);
                assert!(watermarks.last().is_none_or(|w| ts > *w));
                assert_eq!(state.len(), 3 * ACCOUNTS as usize, "at {ts}");
                assert_eq!(
                    state.values().sum::<i64>(),
                    total,
                    "the balances add up at watermark {ts}"
                );
                watermarks.push(ts);
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    if let Some(m) = mover {
        assert!(m.await.unwrap() > 3, "shards moved");
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert!(resumed && events > 3 * ACCOUNTS, "{events} events");
    // Caught up past the last write, it holds the database's state.
    let last = c.session_ts();
    let w = loop {
        match sub.next().await.unwrap() {
            Event::Watermark(w) if u64::from(w.ts) >= last => break u64::from(w.ts),
            Event::Change(Change {
                keyspace,
                pk,
                record,
                ..
            }) => {
                match record {
                    Some(r) => state.insert((keyspace, pk), decode_number(&r.value).unwrap()),
                    None => state.remove(&(keyspace, pk)),
                };
            }
            _ => {}
        }
    };
    for ((ks, pk), v) in &state {
        let then = c
            .with_read_mode(zeta_client::raw::ReadMode::AsOf(w))
            .get(ks, pk)
            .await
            .unwrap()
            .unwrap();
        let r = c.get(ks, pk).await.unwrap().unwrap();
        assert_eq!(
            decode_number(&then.value),
            Some(*v),
            "{ks} {pk:?} as of {w}"
        );
        assert_eq!(decode_number(&r.value), Some(*v), "{ks} {pk:?}");
    }
    for (_, n) in nodes {
        n.kill();
    }
}

/// Keyspaces that transactions use together but that lie apart are in the
/// report, with the move that brings them together.
// spec: R-OBS-7
#[tokio::test(flavor = "multi_thread")]
async fn the_report_names_the_move_that_helps() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 3,
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    for ks in ["accounts", "transfers", "other"] {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let add = |ks: &str| WriteOp::Add {
        keyspace: ks.into(),
        pk: tuple![1u64],
        delta: 1,
        min: None,
        max: None,
        cond: None,
        ttl_ms: None,
    };
    let txn = Txn {
        conditions: vec![],
        ops: vec![add("accounts"), add("transfers")],
    };
    for _ in 0..1_000 {
        let r = c.txn(&txn).await.unwrap();
        assert!(matches!(r, TxnOutcome::Committed(_)), "{r:?}");
    }
    // Each write of a batch counts once, though a batch is a request too.
    for i in 0..40u64 {
        let put = |k| WriteOp::Put {
            keyspace: "other".into(),
            pk: tuple![i, k],
            value: vec![1],
            keys: None,
            cond: None,
            ttl_ms: None,
        };
        let all: Vec<_> = (0..100u64).map(put).collect();
        for r in c.batch(&all).await {
            r.unwrap();
        }
    }
    let r = c.shard_report().await.unwrap();
    assert!(r.silent.is_empty(), "{r:?}");
    let [t] = &r.together[..] else {
        panic!("{r:?}");
    };
    assert_eq!((t.keyspaces.len(), t.groups.len()), (2, 2), "{r:?}");
    let writes: f64 = r.groups.iter().map(|g| g.writes).sum();
    // A transaction is in both of its groups' figures. 4,000 of the others.
    let others = writes / t.transactions - 2.0;
    assert!((2.5..6.5).contains(&others), "{r:?}");
    let best = &r.moves[0];
    assert!(best.crossing > 0.0 && best.crossing_after == 0.0, "{r:?}");
    c.move_shard(&best.keyspace, best.to).await.unwrap();
    let r = c.shard_report().await.unwrap();
    assert_eq!(r.together[0].groups, [best.to]);
    assert!(r.moves.iter().all(|m| m.crossing_after == 0.0), "{r:?}");

    // One node is gone: the report says so.
    nodes.remove(&3).unwrap().kill();
    let r = c.with_timeout(Duration::from_secs(20)).shard_report().await;
    assert_eq!(r.unwrap().silent, [3]);
    for (_, n) in nodes {
        n.kill();
    }
}

/// An operator moves a keyspace to another group, and every client finds it
/// there, also one that learned where it was before.
// spec: R-PART-8, R-WIRE-2, R-API-6
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_is_moved_and_clients_find_it() {
    use zeta_client::raw::ReadMode;
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 3,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let names = three_keyspaces_in_three_groups();
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    let old = Client::connect_cluster(&seeds).await.unwrap();
    let put = |ks: &str, k: u64| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![k],
        value: k.to_be_bytes().to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
        old.write(&put(ks, 0)).await.unwrap();
    }
    let ts = old.session_ts();
    let at = |shards: &[zeta_client::Shard], ks: &str| {
        shards.iter().find(|s| s.keyspace == ks).unwrap().group
    };
    let before = c.shards().await.unwrap();
    assert_eq!(before.len(), 3);
    let (a, b) = (&names[0], &names[1]);
    let to = at(&before, b);
    assert_ne!(at(&before, a), to);
    c.move_shard(a, to).await.unwrap();
    c.move_shard(a, to).await.unwrap(); // It is there.
    let after = c.shards().await.unwrap();
    assert_eq!(at(&after, a), to);
    assert!(after.iter().all(|s| s.moving_to.is_none()));

    // All kinds of requests of a client that has not heard of it.
    assert!(old.get(a, &tuple![0u64]).await.unwrap().is_some());
    let stale = old.with_read_mode(ReadMode::AsOf(ts));
    assert!(stale.get(a, &tuple![0u64]).await.unwrap().is_some());
    c.move_shard(a, at(&before, a)).await.unwrap();
    let batch: Vec<_> = (1..=60).map(|k| put(&names[k as usize % 3], k)).collect();
    assert!(old.batch(&batch).await.iter().all(Result::is_ok));
    c.move_shard(b, at(&before, &names[2])).await.unwrap();
    let txn = Txn {
        conditions: vec![],
        ops: names.iter().map(|ks| put(ks, 100)).collect(),
    };
    let r = old.txn(&txn).await.unwrap();
    assert!(matches!(r, TxnOutcome::Committed(_)), "{r:?}");
    old.create_index(
        b,
        &IndexDef {
            name: "i".into(),
            unique: true,
        },
    )
    .await
    .unwrap();
    let all = std::ops::Bound::Unbounded;
    let deleted = old.delete_range(b, all.clone(), all).await.unwrap();
    assert_eq!(deleted, 22);

    // An index can be used once it is there, wherever the shard is by then.
    let done = std::sync::atomic::AtomicBool::new(false);
    let moves = async {
        let mut n = 0;
        while !done.load(Ordering::Relaxed) {
            n += 1;
            let to = at(&before, &names[n % 3]);
            c.move_shard(b, to).await.unwrap();
        }
        n
    };
    let indexes = async {
        for i in 0..40 {
            let name = format!("i{i}");
            let def = IndexDef {
                name: name.clone(),
                unique: true,
            };
            old.create_index(b, &def).await.unwrap();
            let got = old.get_by(b, &name, &tuple![1u64]).await;
            assert_eq!(got, Ok(None), "{name}");
        }
        done.store(true, Ordering::Relaxed);
    };
    // Every write is done once, wherever the shard is, and holds nothing of
    // the budget once it is.
    let writes = async {
        let mut n = 1_000;
        while !done.load(Ordering::Relaxed) {
            n += 50;
            let batch: Vec<_> = (n..n + 50).map(|k| put(b, k)).collect();
            for r in old.batch(&batch).await {
                r.unwrap();
            }
        }
    };
    let (moved, (), ()) = tokio::join!(moves, indexes, writes);
    for n in nodes.values() {
        for held in ["zeta_waiting_bytes", "zeta_requests"] {
            let mut left = 1;
            for _ in 0..500 {
                let (_, page) = admin_get(n.admin_addr.unwrap(), "/metrics").await;
                left = metric(&page, held);
                if left == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(left, 0, "{held}");
        }
    }
    assert!(moved > 10, "{moved} moves");
    c.move_shard(b, at(&before, &names[2])).await.unwrap();

    // What cannot be.
    let bad = |r: Result<(), zeta_core::Error>| {
        assert!(
            matches!(r, Err(zeta_core::Error::InvalidArgument(_))),
            "{r:?}"
        );
    };
    bad(c.move_shard(a, 0).await);
    bad(c.move_shard(a, 9).await);
    let missing = c.move_shard("nowhere", 1).await;
    assert!(matches!(
        missing,
        Err(zeta_core::Error::KeyspaceNotFound(_))
    ));

    // With a node down it stays where it is, and serves on. It goes once the
    // node is back, though nobody asks again.
    let down = *nodes.keys().next().unwrap();
    nodes.remove(&down).unwrap().kill();
    group_leaders(&nodes, 4).await;
    let from = at(&c.shards().await.unwrap(), a);
    let to = 1 + from % 3;
    let r = c
        .with_timeout(Duration::from_secs(8))
        .move_shard(a, to)
        .await;
    assert!(r.is_err(), "moved with a node down");
    old.write(&put(a, 7)).await.unwrap();
    nodes.insert(down, Server::start(cfg(down)).await.unwrap());
    wait_shards(&c, |s| at(s, a) == to).await;
    assert!(old.get(a, &tuple![7u64]).await.unwrap().is_some());
    for (_, n) in nodes {
        n.kill();
    }
}

/// The shards, once none is on its way and `is` says they are where they are to
/// be.
async fn wait_shards(c: &Client, is: impl Fn(&[zeta_client::Shard]) -> bool) {
    let mut last = Err(Error::DeadlineExceeded);
    for _ in 0..6000 {
        last = c.shards().await;
        if let Ok(s) = &last
            && s.iter().all(|s| s.moving_to.is_none())
            && is(s)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("shards never get there: {last:?}");
}

/// A cluster gets more nodes and as many groups, its keyspaces spread to them,
/// and all of it shrinks again, while it is used: through a restart of every
/// node, and by clients that know only the groups there were.
// spec: R-PART-5, R-PART-7, R-PART-8, R-API-5, R-WIRE-2
#[tokio::test(flavor = "multi_thread")]
async fn groups_follow_the_number_of_nodes() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=5)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id: u64| {
        // As few as were there when it was added.
        let of = peers.range(..=id.max(1)).map(|(k, v)| (*k, v.clone()));
        Config {
            groups: 0,
            admin: Some("127.0.0.1:0".parse().unwrap()),
            ..node_config(id, &of.collect(), &data)
        }
    };
    let mut nodes = BTreeMap::from([(1, Server::start(cfg(1)).await.unwrap())]);
    let c = Client::connect(nodes[&1].addr).await.unwrap();
    let c = c.with_timeout(Duration::from_secs(30));
    let names: Vec<String> = (0..5).map(|i| format!("k{i}")).collect();
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    assert_eq!(c.groups().await.unwrap(), 1);
    // Every round adds one to a record of each, in one transaction.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (c, names, stop) = (c.clone(), names.clone(), stop.clone());
        tokio::spawn(async move {
            let mut n = 0i64;
            while !stop.load(Ordering::Relaxed) {
                let add = |ks: &String| WriteOp::Add {
                    keyspace: ks.clone(),
                    pk: tuple![1u64],
                    delta: 1,
                    min: None,
                    max: None,
                    cond: None,
                    ttl_ms: None,
                };
                let txn = Txn {
                    ops: names.iter().map(add).collect(),
                    ..Txn::default()
                };
                let done = c.txn(&txn).await.unwrap();
                assert!(matches!(done, TxnOutcome::Committed(_)), "{done:?}");
                n += 1;
            }
            n
        })
    };
    for id in 2..=5 {
        let n = Server::start(cfg(id)).await.unwrap();
        wait_ready(&n, "an added node").await;
        nodes.insert(id, n);
    }
    c.set_groups(5).await.unwrap();
    assert_eq!(c.groups().await.unwrap(), 5);
    let spread = |n: &[Node]| n.len() == 5 && n.iter().all(|n| n.replicas == 3);
    wait_nodes(&c, "every node has three replicas", spread).await;
    // To groups on other nodes too.
    for (i, ks) in names.iter().enumerate() {
        c.move_shard(ks, i as u32 + 1).await.unwrap();
    }
    let apart = |s: &[zeta_client::Shard]| (1..).zip(s).all(|(g, s)| s.group == g);
    wait_shards(&c, apart).await;

    // A restarted node opens the groups that its data names.
    for id in 1..=5 {
        nodes.remove(&id).unwrap().stop().await;
        nodes.insert(id, start_again(|| cfg(id)).await);
        wait_ready(&nodes[&id], "a restarted node").await;
    }
    wait_shards(&c, apart).await;

    c.set_groups(2).await.unwrap();
    let two = |s: &[zeta_client::Shard]| s.iter().all(|s| s.group <= 2);
    wait_shards(&c, two).await;
    for id in [5, 4] {
        c.remove_nodes(&[id]).await.unwrap();
        let out = |n: &[Node]| {
            n.iter()
                .any(|n| n.slot == id && !n.member && n.replicas == 0)
        };
        wait_nodes(&c, "a node is out", out).await;
        nodes.remove(&id).unwrap().kill();
    }
    // The groups that were emptied are used again.
    c.set_groups(3).await.unwrap();
    c.move_shard(&names[0], 3).await.unwrap();
    for n in [0, 5000] {
        let r = c.set_groups(n).await;
        assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    }

    stop.store(true, Ordering::Relaxed);
    let n = writer.await.unwrap();
    assert!(n > 100, "{n} rounds");
    let old = Client::connect(nodes[&2].addr).await.unwrap();
    for ks in &names {
        let got = old.get(ks, &tuple![1u64]).await.unwrap().unwrap();
        assert_eq!(got.value, n.to_le_bytes(), "{ks}");
    }
    for (_, n) in nodes {
        n.kill();
    }
}

/// Groups are led in the regions of their home, best first: as soon as one is
/// set, through restarts of every node there, and again once they are back. A
/// keyspace goes to a group with the home it names.
// spec: R-PART-9, R-PART-6, R-HA-4
#[tokio::test(flavor = "multi_thread")]
async fn groups_are_led_at_home() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=5)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let region = |id: u64| ["a", "a", "b", "b", "c"][id as usize - 1];
    let cfg = |id| Config {
        groups: 2,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        region: Some(region(id).into()),
        replication_factor: 5,
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=5).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    wait_nodes(&c, "all said where they are", |n| {
        n.len() == 5 && n.iter().all(|n| !n.region.is_empty() && n.replicas == 2)
    })
    .await;
    let homes = async || {
        let h = c.homes().await.unwrap();
        (h.cluster, h.groups)
    };
    assert_eq!(homes().await, (vec![], BTreeMap::new()));
    for (group, regions) in [
        (None, &["a"][..]),
        (None, &["a", "x"]),
        (Some(3), &["a", "b"]),
        (Some(0), &["a", "b"]),
    ] {
        let r = c.set_home(group, regions).await;
        assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    }
    c.set_home(None, &["a", "b"]).await.unwrap();
    c.set_home(Some(2), &["b", "a"]).await.unwrap();
    let own = BTreeMap::from([(2, vec!["b".to_string(), "a".into()])]);
    assert_eq!(homes().await, (vec!["a".to_string(), "b".into()], own));

    async fn wait_led(nodes: &BTreeMap<u64, Server>, region: fn(u64) -> &'static str, want: &str) {
        let mut led = String::new();
        for _ in 0..3000 {
            led = group_leaders(nodes, 3)
                .await
                .into_iter()
                .map(region)
                .collect();
            if led == want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("led in {led}, not in {want}");
    }
    wait_led(&nodes, region, "aab").await;

    c.create_keyspace_with("k", &[], None, "").await.unwrap();
    c.create_keyspace_with("near", &[], None, "b")
        .await
        .unwrap();
    assert_eq!(placed(nodes[&1].addr, "k").await, 1);
    assert_eq!(placed(nodes[&1].addr, "near").await, 2);
    let r = c.create_keyspace_with("far", &[], None, "c").await;
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    let r = c.set_groups(1).await;
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");

    // Clients say where they are, and the report where each keyspace is used. It does
    // so by a sample, but of this many there are always some.
    for (region, n) in [("a", 300u64), ("b", 2700)] {
        let c = Client::connect_cluster(&seeds).await.unwrap();
        let c = c.with_region(region);
        c.put("k", tuple![1u64], b"v".to_vec()).await.unwrap();
        for _ in 0..n {
            c.get("k", &tuple![1u64]).await.unwrap();
        }
    }
    let used = async || {
        let all = c.shard_report().await.unwrap().from;
        all.into_iter().find(|u| u.keyspace == "k").unwrap()
    };
    let u = used().await;
    assert_eq!((u.group, &*u.led_in, u.nearer), (1, "a", Some(2)), "{u:?}");
    let of: Vec<_> = u.regions.iter().map(|(r, _)| &**r).collect();
    assert_eq!(of, ["b", "a"], "{u:?}");
    let away = async |n: &Server, group: u32| {
        let (_, m) = admin_get(n.admin_addr.unwrap(), "/metrics").await;
        metric(&m, &format!("zeta_group_away{{group=\"{group}\"}}"))
    };
    let leads = wait_for_leader_of(&nodes, 1).await;
    assert_eq!(away(&nodes[&leads], 1).await, 0);

    // A node that stops hands over to the other one at home.
    let first = wait_for_leader_of(&nodes, 1).await;
    nodes.remove(&first).unwrap().stop().await;
    let other = 3 - first;
    assert_eq!(wait_for_leader_of(&nodes, 1).await, other);
    nodes.remove(&other).unwrap().stop().await;
    wait_led(&nodes, region, "bbb").await;
    let leads = wait_for_leader_of(&nodes, 1).await;
    assert_eq!(away(&nodes[&leads], 1).await, 1);
    c.put("k", tuple![1u64], b"v".to_vec()).await.unwrap();
    for id in [first, other] {
        nodes.insert(id, start_again(|| cfg(id)).await);
    }
    wait_led(&nodes, region, "aab").await;
    assert!(c.get("k", &tuple![1u64]).await.unwrap().is_some());

    c.set_home(Some(2), &[]).await.unwrap();
    wait_led(&nodes, region, "aaa").await;
    for (_, n) in nodes {
        n.kill();
    }
}

/// A transaction across groups that are led in two regions goes to the leader in the
/// client's region. So the only trips between the regions are those between the
/// leaders: none of its requests goes to the other region.
// spec: R-WIRE-2, R-PART-9, R-TXN-6
#[tokio::test(flavor = "multi_thread")]
async fn a_near_leader_coordinates_transactions_across_regions() {
    let (peers, data) = three_peers();
    let cfg = |id: u64| Config {
        groups: 2,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        region: Some(["a", "b", "c"][id as usize - 1].into()),
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    wait_nodes(&c, "all said where they are", |n| {
        n.len() == 3 && n.iter().all(|n| !n.region.is_empty() && n.replicas == 2)
    })
    .await;
    c.set_home(None, &["a", "b"]).await.unwrap();
    c.set_home(Some(2), &["b", "a"]).await.unwrap();
    for i in 0.. {
        if group_leaders(&nodes, 3).await[1..] == [1, 2] {
            break;
        }
        assert!(i < 3000, "not led at home");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    c.create_keyspace_with("here", &[], None, "").await.unwrap();
    c.create_keyspace_with("there", &[], None, "b")
        .await
        .unwrap();
    let put = |ks: &str, i: u64| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![i],
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    // How many transactions each node was sent.
    let sent = async |id: u64| {
        let (_, m) = admin_get(nodes[&id].admin_addr.unwrap(), "/metrics").await;
        let count = "zeta_request_duration_seconds_count{op=\"txn\"}";
        // Not there before the first one.
        if m.contains(count) {
            metric(&m, count)
        } else {
            0
        }
    };
    let mut near = None;
    // Both ways: the first group that it names is the far one, or the near one.
    // And with nothing led in its region, to the first one's.
    for (region, node, other) in [("b", 2, 1), ("a", 1, 2), ("c", 1, 2)] {
        let c = Client::connect_cluster(&seeds).await.unwrap();
        let c = c.with_region(region);
        let run = async |i: u64| {
            let txn = Txn {
                conditions: vec![],
                ops: vec![put("here", i), put("there", i)],
            };
            let r = c.txn(&txn).await.unwrap();
            assert!(matches!(r, TxnOutcome::Committed(_)), "{r:?}");
        };
        run(0).await;
        tokio::time::sleep(Duration::from_millis(500)).await; // The nodes are listed.
        let before = (sent(node).await, sent(other).await, sent(3).await);
        for i in 1..=20 {
            run(i).await;
        }
        let after = (sent(node).await, sent(other).await, sent(3).await);
        assert_eq!(after, (before.0 + 20, before.1, before.2), "{region}");
        if region == "b" {
            // Without the near leader, another node coordinates.
            near = Some(c);
        }
    }
    nodes.remove(&2).unwrap().kill();
    let txn = Txn {
        conditions: vec![],
        ops: vec![put("here", 1), put("there", 1)],
    };
    let r = near.unwrap().txn(&txn).await.unwrap();
    assert!(matches!(r, TxnOutcome::Committed(_)), "{r:?}");
    for (_, n) in nodes {
        n.kill();
    }
}

/// Over three regions, every group has a replica in each, so that none stops with
/// one of them. The cluster says so, and what else would stop with a second loss.
/// Once a region is evacuated, its replicas go to the others.
// spec: R-PART-9, R-HA-1, R-HA-5, R-OBS-3
#[tokio::test(flavor = "multi_thread")]
async fn replicas_spread_over_the_regions() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=6)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let region = |id: u64| ["a", "a", "b", "b", "c", "c"][id as usize - 1];
    let cfg = |id| Config {
        groups: 2,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        region: Some(region(id).into()),
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=6).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    wait_nodes(&c, "all said where they are", |n| {
        n.len() == 6 && n.iter().all(|n| !n.region.is_empty())
    })
    .await;
    c.set_home(None, &["b", "a"]).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    // Which regions would stop which groups.
    let wait_risks = async |what: &str, want: &[(&str, &[u32])]| {
        let want: Vec<(String, Vec<u32>)> = want
            .iter()
            .map(|(r, g)| (r.to_string(), g.to_vec()))
            .collect();
        let mut last = Vec::new();
        for _ in 0..3000 {
            if let Ok(risks) = c.region_risks().await {
                last = risks.into_iter().map(|r| (r.region, r.groups)).collect();
                if last == want {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{what}: {last:?}");
    };
    wait_risks("three regions", &[]).await;
    wait_nodes(&c, "one replica of each group in each region", |n| {
        let of = |r: &str| -> u32 {
            let there = n.iter().filter(|n| n.region == r);
            there.map(|n| n.replicas).sum()
        };
        ["a", "b", "c"].iter().all(|r| of(r) == 2)
    })
    .await;
    // What the group's leader says of it, which hears from the others by itself.
    let shows = async |nodes: &BTreeMap<u64, Server>, want: &str| {
        let mut last = None;
        for _ in 0..1000 {
            let leader = wait_for_leader_of(nodes, 1).await;
            let (_, page) = admin_get(nodes[&leader].admin_addr.unwrap(), "/metrics").await;
            let name = "zeta_group_survives_region{group=\"1\"} ";
            last = page
                .lines()
                .find_map(|l| l.strip_prefix(name).map(str::to_string));
            if last.as_deref() == Some(want) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{last:?} and not {want}");
    };
    shows(&nodes, "1").await;

    for id in [5, 6] {
        nodes.remove(&id).unwrap().kill();
    }
    c.put("k", tuple![1u64], b"v".to_vec()).await.unwrap();
    // Of three replicas, two are up, one in each region.
    wait_risks("without c", &[("a", &[0, 1, 2]), ("b", &[0, 1, 2])]).await;
    shows(&nodes, "0").await;

    let r = c.evacuate_region("x").await;
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    c.evacuate_region("c").await.unwrap();
    // Two of the three are in the first region then.
    wait_nodes(&c, "c is out", |n| {
        n.iter()
            .all(|n| n.region != "c" || !n.member && n.replicas == 0)
            && n.iter()
                .filter(|n| n.region == "b")
                .all(|n| n.replicas == 2)
    })
    .await;
    c.put("k", tuple![1u64], b"w".to_vec()).await.unwrap();
    for (_, n) in nodes {
        n.kill();
    }
}

/// The meta group places each new keyspace in the group with the fewest,
/// whichever node the request reaches, and a keyspace or an index is in
/// place in its group as soon as its creation is answered.
// spec: R-PART-6
#[tokio::test(flavor = "multi_thread")]
async fn the_meta_group_places_keyspaces_and_their_groups_install_them() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let mut starts = Vec::new();
    for id in 1..=3 {
        let cfg = Config {
            groups: 3,
            ..node_config(id, &peers, &data)
        };
        starts.push((id, cfg));
    }
    let nodes = start_nodes(starts).await;
    group_leaders(&nodes, 4).await;
    let addr = |id: u64| peers[&id].parse::<std::net::SocketAddr>().unwrap();
    // A client per node, each knowing only its own: creation goes through
    // whichever node it reaches, and is forwarded to the meta group.
    let mut clients = Vec::new();
    for id in 1..=3u64 {
        clients.push(Client::connect(addr(id)).await.unwrap());
    }
    let names: Vec<String> = (0..8).map(|i| format!("p{i}")).collect();
    for (i, ks) in names.iter().enumerate() {
        let c = &clients[i % 3];
        c.create_keyspace(ks, &[]).await.unwrap();
        // Written and read at once, through another node.
        let other = &clients[(i + 1) % 3];
        other.put(ks, tuple![1u64], [i as u8]).await.unwrap();
        let rec = other.get(ks, &tuple![1u64]).await.unwrap().unwrap();
        assert_eq!(rec.value, vec![i as u8]);
    }
    // Spread over the three groups, none in the meta group, and every node
    // agrees once it has caught up.
    let mut per_group = [0; 4];
    for ks in &names {
        per_group[placed(addr(1), ks).await as usize] += 1;
    }
    assert_eq!(per_group, [0, 3, 3, 2]);
    for ks in &names {
        let at = placed(addr(1), ks).await;
        for id in 2..=3 {
            for _ in 0..200 {
                use zeta_proto::pb;
                let op = pb::request::Op::Topology(pb::TopologyRequest {
                    keyspaces: vec![ks.clone()],
                });
                if let Some(pb::response::Result::Topology(t)) =
                    raw_call(addr(id), None, op).await.result
                    && t.placements[0].group == Some(at)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(placed(addr(id), ks).await, at, "node {id} on {ks}");
        }
    }
    // An index is usable at once.
    let ks = names[1].clone();
    let idx = IndexDef::new("by_x", true);
    clients[2].create_index(&ks, &idx).await.unwrap();
    clients[0]
        .write(&WriteOp::Put {
            keyspace: ks.clone(),
            pk: tuple![2u64],
            value: vec![9],
            keys: Some(vec![IndexKey::new("by_x", tuple![5u64])]),
            cond: None,
            ttl_ms: None,
        })
        .await
        .unwrap();
    let rec = clients[1]
        .get_by(&ks, "by_x", &tuple![5u64])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rec.value, vec![9]);
    // The same definition again is fine; another one is refused.
    clients[1].create_index(&ks, &idx).await.unwrap();
    clients[0].create_keyspace(&names[0], &[]).await.unwrap();
    assert!(matches!(
        clients[0].create_keyspace(&names[0], &[idx]).await,
        Err(zeta_core::Error::AlreadyExists(_))
    ));
    // An unknown keyspace is answered as such.
    assert!(matches!(
        clients[1].get("nowhere", &tuple![1u64]).await,
        Err(zeta_core::Error::KeyspaceNotFound(_))
    ));
}

/// A node reports the zone and region it was given on its status page and in its
/// metrics; one without them says so.
// spec: R-K8S-3, R-OBS-3
#[tokio::test(flavor = "multi_thread")]
async fn a_node_reports_its_zone() {
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        zone: Some("eu-west-1b".into()),
        region: Some("eu-west-1".into()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let admin = server.admin_addr.unwrap();
    let (_, status) = admin_get(admin, "/status").await;
    assert!(
        status.contains("zone eu-west-1b · region eu-west-1 "),
        "{status}"
    );
    let (_, m) = admin_get(admin, "/metrics").await;
    assert!(
        m.contains("zeta_node_info{node=\"1\",zone=\"eu-west-1b\",region=\"eu-west-1\"} 1"),
        "{m}"
    );
    server.kill();
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let admin = server.admin_addr.unwrap();
    let (_, status) = admin_get(admin, "/status").await;
    assert!(status.contains("zone unknown · region unknown"), "{status}");
    let (_, m) = admin_get(admin, "/metrics").await;
    assert!(m.contains(",zone=\"\",region=\"\"} 1"), "{m}");
}

/// Nodes report their zones; removing nodes is refused when the nodes
/// left would not hold a live majority; a zone is evacuated though its
/// node is down; a removed node takes no part and refuses to start with
/// its old data; once admitted it comes back with empty data as a new
/// replica. No acknowledged write is lost.
// spec: R-REPL-4b, R-HA-5, R-K8S-3
#[tokio::test(flavor = "multi_thread")]
async fn nodes_are_removed_evacuated_and_admitted() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=4)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let zone = |id: u64| ["a", "a", "b", "c"][id as usize - 1].to_string();
    let cfg = |id| Config {
        groups: 2,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        zone: Some(zone(id)),
        // One cannot tell its region.
        region: (id != 4).then(|| "r".to_string()),
        replication_factor: 4,
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=4).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 200).await;
    let wait = |what: &'static str, f: fn(&[zeta_client::raw::Node]) -> bool| {
        let c = c.clone();
        async move {
            for _ in 0..3000 {
                if let Ok(n) = c.nodes().await
                    && f(&n)
                {
                    return n;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("never: {what}: {:?}", c.nodes().await);
        }
    };
    // Live as the meta group's leader sees them, whichever node is asked.
    let n = wait("every node reported its zone and is live", |n| {
        n.len() == 4 && n.iter().all(|n| !n.zone.is_empty() && n.member && n.live)
    })
    .await;
    assert_eq!(
        n.iter().map(|n| n.region.as_str()).collect::<Vec<_>>(),
        ["r", "r", "r", ""]
    );
    assert_eq!(
        n.iter().map(|n| n.zone.as_str()).collect::<Vec<_>>(),
        ["a", "a", "b", "c"]
    );

    let refused = |r: Result<Vec<zeta_client::raw::Node>, zeta_core::Error>, what: &str| {
        let e = r.expect_err("refused");
        assert!(e.to_string().contains(what), "{e}");
    };
    refused(c.remove_nodes(&[9]).await, "no node 9");
    refused(c.admit_nodes(&[3]).await, "not removed");
    refused(c.evacuate_zone("z").await, "zone");

    // Node 4 down: removing 1 and 2 would leave only 3 live of 3 and 4.
    nodes.remove(&4).unwrap().kill();
    wait("node 4 is down", |n| {
        n.iter().any(|n| n.slot == 4 && !n.live)
    })
    .await;
    refused(c.remove_nodes(&[1, 2]).await, "not a majority");

    // Its zone is evacuated though it is down, once the groups it led have
    // other leaders: until then most of their nodes could be down.
    let mut n = c.evacuate_zone("c").await;
    for _ in 0..1000 {
        match &n {
            Err(e) if e.to_string().contains("no live leader") => {}
            _ => break,
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        n = c.evacuate_zone("c").await;
    }
    let n = n.unwrap();
    assert!(n.iter().any(|n| n.slot == 4 && n.removed), "{n:?}");
    wait("node 4 left", |n| {
        n.iter().any(|n| n.slot == 4 && !n.member)
    })
    .await;
    write_range(&c, 200, 300).await;

    // Down when it was removed, it starts on its old data, learns of the
    // removal from the meta group's leader, and marks its data (T-070).
    c.create_keyspace("later", &[]).await.unwrap();
    // In a group that the meta group's leader does not lead: that one can
    // only say where it is.
    let at = placed(nodes[&1].addr, "later").await;
    for i in 0.. {
        let meta = wait_for_leader_of(&nodes, 0).await;
        if meta != wait_for_leader_of(&nodes, at).await {
            break;
        }
        assert!(i < 1000, "one node goes on leading both groups");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let ghost = start_again(|| cfg(4)).await;
    let admin4 = ghost.admin_addr.unwrap();
    // No leader sends to its replicas any more. It still passes on what it
    // is asked, as the leaders announce themselves to every node: requests
    // for a keyspace it knows and for one it never heard of, and a read that
    // need not be strong but is fresher than what it has. Or names the
    // leader, if asked to (R-WIRE-2).
    {
        use zeta_proto::{self as wire, pb};
        for ks in ["k", "later"] {
            let put = wire::write_op_to_pb(&WriteOp::Put {
                keyspace: ks.into(),
                pk: tuple![1000u64],
                value: b"passed on".to_vec(),
                keys: None,
                cond: None,
                ttl_ms: None,
            });
            let r = raw_call_retrying(ghost.addr, None, put).await;
            assert!(
                matches!(r.result, Some(pb::response::Result::Write(_))),
                "{ks}: {r:?}"
            );
            let get = pb::request::Op::Get(pb::GetRequest {
                keyspace: ks.into(),
                pk: Some(wire::tuple_to_pb(&tuple![1000u64])),
            });
            // Strong; fresher than what it has; and as stale as it is, which
            // it would serve itself if it knew the keyspace.
            for bounded in [None, Some(1), Some(600_000)] {
                if bounded == Some(600_000) && ks == "k" {
                    continue; // It has this one, without the write.
                }
                let mode = pb::read_mode::Mode::BoundedMs(bounded.unwrap_or(0));
                let req = pb::Request {
                    timeout_ms: 5000,
                    op: Some(get.clone()),
                    read: bounded.map(|_| pb::ReadMode { mode: Some(mode) }),
                    ..Default::default()
                };
                let mut s = tokio::net::TcpStream::connect(ghost.addr).await.unwrap();
                let r = raw_request(&mut s, &req, false).await;
                let Some(pb::response::Result::Get(g)) = r.result else {
                    panic!("{ks}: {r:?}");
                };
                let value = g.record.map(|r| r.value.to_vec());
                assert_eq!(value.as_deref(), Some(&b"passed on"[..]), "{ks}");
            }
            let mut s = tokio::net::TcpStream::connect(ghost.addr).await.unwrap();
            let r = raw_call_flags(&mut s, None, get, true).await;
            let Some(pb::response::Result::Error(e)) = r.result else {
                panic!("{ks}: {r:?}");
            };
            let e = wire::error_from_pb(e);
            let named = matches!(&e, Error::NotLeader { leader: Some(_) });
            assert!(named, "{ks}: {e}");
        }
    }
    let mut told = false;
    for _ in 0..1500 {
        let (_, body) = admin_get(admin4, "/readyz").await;
        if body.contains("removed") {
            told = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(told, "node 4 never learned it was removed");
    let n = c.nodes().await.unwrap();
    assert!(
        n.iter().any(|n| n.slot == 4 && !n.member),
        "re-added: {n:?}"
    );
    ghost.kill();
    match start_again_result(|| cfg(4)).await {
        Err(e) => assert!(e.to_string().contains("removed"), "{e}"),
        Ok(_) => panic!("node 4 started on data marked removed"),
    }

    // Node 3 removed while it runs: it learns so, and is not ready.
    c.remove_nodes(&[3]).await.unwrap();
    wait("node 3 left", |n| {
        n.iter().any(|n| n.slot == 3 && n.removed && !n.member)
    })
    .await;
    let admin = nodes[&3].admin_addr.unwrap();
    let (code, body) = admin_get(admin, "/readyz").await;
    assert_ne!(code, 200, "{body}");
    assert!(body.contains("removed"), "{body}");
    // Two voters left, both live.
    write_range(&c, 300, 400).await;
    // The others no longer count it among the nodes to reach (R-OBS-1).
    let admin = nodes[&1].admin_addr.unwrap();
    let mut page = String::new();
    for _ in 0..500 {
        page = admin_get(admin, "/metrics").await.1;
        if !page.contains("zeta_peer_connected{peer=\"3\"}") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!page.contains("zeta_peer_connected{peer=\"3\"}"), "{page}");
    assert!(page.contains("zeta_peer_connected{peer=\"2\"} 1"), "{page}");

    // Told so by the others, it marks its data and refuses to start with it
    // from then on, admitted or not.
    let marked = data.join("n3").join("REMOVED");
    for _ in 0..1500 {
        if marked.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    nodes.remove(&3).unwrap().kill();
    let refused_start = |r: Result<Server, zeta_core::Error>| match r {
        Err(e) => assert!(e.to_string().contains("removed"), "{e}"),
        Ok(_) => panic!("a removed node started"),
    };
    refused_start(start_again_result(|| cfg(3)).await);
    c.admit_nodes(&[3]).await.unwrap();
    refused_start(start_again_result(|| cfg(3)).await);

    // With empty data it joins as a new replica.
    std::fs::remove_dir_all(data.join("n3")).unwrap();
    let back = Server::start(cfg(3)).await.unwrap();
    assert_ne!(back.id(), 3);
    wait_ready(&back, "the admitted node").await;
    nodes.insert(3, back);
    let n = c.nodes().await.unwrap();
    assert!(
        n.iter().any(|n| n.slot == 3 && n.member && !n.removed),
        "{n:?}"
    );
    // Voters 1, 2 and 3's new replica, once each group took that in, which a
    // node that is ready may still wait for: losing one leaves a quorum.
    wait_for_votes(&nodes[&2], 3, 3).await;
    wait_for_votes(&nodes[&3], 3, 3).await;
    nodes.remove(&1).unwrap().kill();
    write_range(&c, 400, 500).await;
    check_values(&c, 500).await;
}

/// A node is removed and admitted again, sooner or later. Either it stays, and
/// then a restart brings it back with all it has; or it is out for good, says
/// so, and comes back only with empty data. It never holds data that it will
/// not start on.
// spec: R-REPL-4b, R-PART-7
#[tokio::test(flavor = "multi_thread")]
async fn a_node_admitted_late_is_in_or_out() {
    use zeta_proto::pb;
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=5)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id| Config {
        groups: 1,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=5).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 100).await;
    let n = wait_nodes(&c, "all are in", |n| {
        n.len() == 5 && n.iter().all(|n| n.member && n.live)
    })
    .await;
    // One without a replica of the only group: it is out as soon as the removal
    // applies.
    let slot = n.iter().find(|n| n.replicas == 0).unwrap().slot;
    // A strong read that comes to it is told at once where to go.
    let mut s = tokio::net::TcpStream::connect(nodes[&slot].addr)
        .await
        .unwrap();
    let get = pb::request::Op::Get(pb::GetRequest {
        keyspace: "k".into(),
        pk: Some(zeta_proto::tuple_to_pb(&tuple![1u64])),
    });
    let r = raw_call_flags(&mut s, None, get, true).await;
    let Some(pb::response::Result::Error(e)) = r.result else {
        panic!("{r:?}");
    };
    let e = zeta_proto::error_from_pb(e);
    assert!(matches!(e, Error::NotLeader { leader: Some(_) }), "{e}");
    let (mut stayed, mut went) = (0, 0);
    for wait in [0, 20, 100, 2000] {
        let id = nodes[&slot].id();
        c.remove_nodes(&[slot]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(wait)).await;
        c.admit_nodes(&[slot]).await.unwrap();
        let marked = data.join(format!("n{slot}")).join("REMOVED");
        // Until it is clear which: the others keep it, or it says it is out,
        // which it asks about every ten seconds.
        let mut kept = 0;
        for _ in 0..2000 {
            let n = c.nodes().await.unwrap_or_default();
            let member = n.iter().any(|n| n.slot == slot && n.member && n.live);
            kept = if member { kept + 1 } else { 0 };
            if kept == 100 || marked.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let out = marked.exists();
        assert_eq!(out, kept < 100, "after {wait} ms");
        let (code, body) = admin_get(nodes[&slot].admin_addr.unwrap(), "/readyz").await;
        assert_eq!(code == 200, !out, "after {wait} ms: {body}");
        nodes.remove(&slot).unwrap().kill();
        if out {
            went += 1;
            std::fs::remove_dir_all(data.join(format!("n{slot}"))).unwrap();
        } else {
            stayed += 1;
        }
        let back = start_again(|| cfg(slot)).await;
        assert_eq!(back.id() == id, !out, "after {wait} ms");
        wait_ready(&back, "the admitted node").await;
        nodes.insert(slot, back);
        wait_nodes(&c, "it is in", |n| {
            n.iter().any(|n| n.slot == slot && n.member && n.live)
        })
        .await;
    }
    assert!(stayed > 0 && went > 0, "{stayed} stayed, {went} went");
    check_values(&c, 100).await;
}

/// As [`start_again`], but the start's result as it is.
async fn start_again_result(cfg: impl Fn() -> Config) -> Result<Server, zeta_core::Error> {
    for _ in 0..100 {
        match Server::start(cfg()).await {
            Err(zeta_core::Error::Unavailable(e)) if e.contains("in use") => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            r => return r,
        }
    }
    panic!("the killed node's port stayed in use");
}

/// A scan's snapshot is held on the node serving its pages, so its history
/// outlives the plain window while pages keep coming (E-0152).
// spec: R-CONS-2
#[tokio::test(flavor = "multi_thread")]
async fn a_paged_scan_holds_its_snapshot() {
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 10).await;
    let admin = server.admin_addr.unwrap();
    let held = || async {
        let (_, m) = admin_get(admin, "/metrics").await;
        m.lines()
            .find_map(|l| l.strip_prefix("zeta_storage_held_snapshots "))
            .map(|v| v.parse::<u64>().unwrap())
            .unwrap()
    };
    assert_eq!(held().await, 0);
    let mut req = zeta_core::ScanRequest {
        keyspace: "k".into(),
        index: None,
        start: std::ops::Bound::Unbounded,
        end: std::ops::Bound::Unbounded,
        reverse: false,
        limit: 3,
        cursor: None,
        filters: vec![],
    };
    let page = c.scan(&req).await.unwrap();
    assert_eq!(held().await, 1);
    req.cursor = page.cursor;
    let mut n = page.items.len();
    while req.cursor.is_some() {
        let p = c.scan(&req).await.unwrap();
        n += p.items.len();
        req.cursor = p.cursor;
    }
    assert_eq!(n, 10);
    // One snapshot, renewed by every page.
    assert_eq!(held().await, 1);
}

/// An idle group is advanced about once a second, so a follower could
/// not serve a `bounded` read of 50 ms. Once its leader serves such a
/// read as a strong one, it advances the group every 200 ms instead
/// (E-0154).
// spec: R-CONS-3, R-CONS-5, R-TXN-10
#[tokio::test(flavor = "multi_thread")]
async fn bounded_reads_at_the_leader_keep_an_idle_group_fresher() {
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 1).await;
    let admin = server.admin_addr.unwrap();
    // The most the keyspace's resolved timestamp trailed the clock, sampled
    // every 50 ms for `ms`.
    let max_lag = |ms: u64| async move {
        let mut max = 0f64;
        for _ in 0..ms / 50 {
            let (_, m) = admin_get(admin, "/metrics").await;
            let lag: f64 = m
                .lines()
                .find_map(|l| l.strip_prefix("zeta_group_resolved_lag_seconds{group=\"1\"} "))
                .unwrap()
                .parse()
                .unwrap();
            max = max.max(lag);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        max
    };
    let idle = max_lag(2_500).await;
    assert!(
        idle > 0.7,
        "idle, the group trails by up to a second: {idle}"
    );
    let bounded = c.with_read_mode(zeta_client::raw::ReadMode::Bounded(Duration::from_millis(
        50,
    )));
    for _ in 0..5 {
        bounded.get("k", &tuple![0u64]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let wanted = max_lag(2_500).await;
    assert!(
        wanted < 0.6,
        "with bounded reads, it trails by less: {wanted}"
    );
}

/// A client told its zone sends reads in the follower modes to the nodes
/// there, and strong ones wherever the leader is.
// spec: R-CONS-3
#[tokio::test(flavor = "multi_thread")]
async fn follower_reads_go_to_the_clients_zone() {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let cfg = |id: u64| Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        zone: Some(["a", "b", "c"][id as usize - 1].to_string()),
        ..node_config(id, &peers, &data)
    };
    let nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 10).await;
    let mut known = false;
    for _ in 0..3000 {
        known = c
            .nodes()
            .await
            .unwrap()
            .iter()
            .all(|n| n.live && !n.zone.is_empty());
        if known {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(known, "all are live, with a zone: {:?}", c.nodes().await);
    let gets = |id: u64| {
        let admin = nodes[&id].admin_addr.unwrap();
        async move {
            let (_, m) = admin_get(admin, "/metrics").await;
            m.lines()
                .find_map(|l| l.strip_prefix("zeta_request_duration_seconds_count{op=\"get\"} "))
                .map_or(0, |v| v.parse::<u64>().unwrap())
        }
    };
    let bounded = c.with_read_mode(zeta_client::raw::ReadMode::Bounded(Duration::from_secs(5)));
    let bounded = bounded.with_zone("b");
    // The first read has the nodes listed.
    bounded.get("k", &tuple![0u64]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = [gets(1).await, gets(2).await, gets(3).await];
    for i in 0..30 {
        bounded.get("k", &tuple![i % 10]).await.unwrap();
    }
    let after = [gets(1).await, gets(2).await, gets(3).await];
    assert_eq!(after[1] - before[1], 30, "every read went to zone b");
    assert_eq!((after[0] - before[0], after[2] - before[2]), (0, 0));
    // Nothing near: any node.
    let bounded = c.with_read_mode(zeta_client::raw::ReadMode::Bounded(Duration::from_secs(5)));
    let bounded = bounded.with_zone("z");
    for i in 0..30 {
        bounded.get("k", &tuple![i % 10]).await.unwrap();
    }
    let last = [gets(1).await, gets(2).await, gets(3).await];
    assert!(last[0] > after[0] && last[2] > after[2], "{last:?}");
    // Every page of a scan goes to one node, which holds its snapshot
    // (E-0152): one held snapshot in the cluster, not one per page.
    let held = |id: u64| {
        let admin = nodes[&id].admin_addr.unwrap();
        async move {
            let (_, m) = admin_get(admin, "/metrics").await;
            m.lines()
                .find_map(|l| l.strip_prefix("zeta_storage_held_snapshots "))
                .map_or(0, |v| v.parse::<u64>().unwrap())
        }
    };
    let mut req = ScanRequest {
        keyspace: "k".into(),
        index: None,
        start: std::ops::Bound::Unbounded,
        end: std::ops::Bound::Unbounded,
        reverse: false,
        limit: 2,
        cursor: None,
        filters: vec![],
    };
    loop {
        let p = bounded.scan(&req).await.unwrap();
        match p.cursor {
            Some(cur) => req.cursor = Some(cur),
            None => break,
        }
    }
    let total = held(1).await + held(2).await + held(3).await;
    assert_eq!(total, 1, "the scan's pages went to one node");
}

/// Have the kernel drop what it keeps of a node's files, so that reads need the disk.
/// Only Linux can say what it keeps: elsewhere all reads are taken to need it.
fn forget_files(data: &std::path::Path) {
    #[cfg(target_os = "linux")]
    for f in std::fs::read_dir(data).unwrap() {
        let path = f.unwrap().path();
        // One may be gone by now.
        if let Ok(f) = std::fs::File::open(&path)
            && path.is_file()
        {
            f.sync_all().unwrap();
            rustix::fs::fadvise(&f, 0, None, rustix::fs::Advice::DontNeed).unwrap();
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = data;
}

/// Reads of records that memory does not hold find them like any others: one, by
/// a key, in a scan, and many, which several threads read and which take more than
/// one response.
// spec: R-LAT-1, R-API-8
#[tokio::test(flavor = "multi_thread")]
async fn reads_find_what_is_only_on_disk() {
    let mut cfg = single_node_config();
    (cfg.db.memtable_bytes, cfg.db.cache_bytes) = (256 << 10, 0);
    let data = cfg.data.clone();
    let server = Server::start(cfg).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[IndexDef::new("by", true)])
        .await
        .unwrap();
    // 8 MiB, every other one large enough for a blob file.
    let value = |i: u64| vec![i as u8; if i.is_multiple_of(2) { 40_000 } else { 100 }];
    for i in 0..400u64 {
        let put = WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![i],
            value: value(i),
            keys: Some(vec![IndexKey::new("by", tuple![1000 + i])]),
            cond: None,
            ttl_ms: None,
        };
        c.write(&put).await.unwrap();
    }
    forget_files(&data);
    for i in (0..400u64).step_by(37) {
        let r = c.get("k", &tuple![i]).await.unwrap().unwrap();
        assert_eq!(r.value, value(i), "{i}");
        let r = c.get_by("k", "by", &tuple![1000 + i]).await.unwrap();
        assert_eq!(r.unwrap().value, value(i), "{i} by its key");
    }
    forget_files(&data);
    // Backwards, and some that are not there.
    let pks: Vec<Tuple> = (0..410u64).rev().map(|i| tuple![i]).collect();
    let got = c.get_many("k", &pks).await.unwrap();
    assert_eq!(got.len(), pks.len());
    for (r, i) in got.iter().zip((0..410u64).rev()) {
        let want = (i < 400).then(|| value(i));
        assert_eq!(r.as_ref().map(|r| &r.value), want.as_ref(), "{i} of many");
    }
    forget_files(&data);
    let first = ScanRequest::prefix("k", None, Tuple::default(), 20);
    let items = c.scan(&first).await.unwrap().items;
    let got: Vec<_> = items.into_iter().map(|i| i.record.value).collect();
    assert_eq!(got, (0..20).map(value).collect::<Vec<_>>());
}

/// Many records at one snapshot in one request, continued at the same
/// timestamp once values fill a response (R-API-8).
// spec: R-API-8, R-CONS-3
#[tokio::test(flavor = "multi_thread")]
async fn get_many_reads_records_in_order() {
    let server = Server::start(Config {
        max_key_bytes: zeta_core::limits::MAX_KEY_BYTES,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 20).await;
    let pks: Vec<Tuple> = (0..25u64).rev().map(|i| tuple![i]).collect();
    for mode in [
        zeta_client::raw::ReadMode::Strong,
        zeta_client::raw::ReadMode::Bounded(Duration::from_secs(5)),
    ] {
        let got = c.with_read_mode(mode).get_many("k", &pks).await.unwrap();
        let want: Vec<Option<Vec<u8>>> = (0..25u64)
            .rev()
            .map(|i| (i < 20).then(|| i.to_be_bytes().to_vec()))
            .collect();
        assert_eq!(
            got.into_iter()
                .map(|r| r.map(|r| r.value))
                .collect::<Vec<_>>(),
            want
        );
    }
    // Six values of 1 MiB do not fit one response.
    c.create_keyspace("big", &[]).await.unwrap();
    for i in 0..6u64 {
        c.put("big", tuple![i], vec![i as u8; 1 << 20])
            .await
            .unwrap();
    }
    let pks: Vec<Tuple> = (0..6u64).map(|i| tuple![i]).collect();
    let got = c.get_many("big", &pks).await.unwrap();
    assert_eq!(got.len(), 6);
    for (i, r) in got.iter().enumerate() {
        assert_eq!(r.as_ref().unwrap().value, vec![i as u8; 1 << 20]);
    }
    // More than one request asks for, by count and by size.
    let many: Vec<Tuple> = (0..3000u64).map(|i| tuple![i]).collect();
    let got = c.get_many("k", &many).await.unwrap();
    assert_eq!(got.len(), many.len());
    for (i, r) in got.iter().enumerate() {
        assert_eq!(r.is_some(), i < 20, "{i}");
    }
    c.create_keyspace("many", &[]).await.unwrap();
    let ops: Vec<WriteOp> = (0..3000u64)
        .map(|i| WriteOp::Put {
            keyspace: "many".into(),
            pk: tuple![i],
            value: vec![],
            keys: None,
            cond: Some(Condition::NotExists),
            ttl_ms: None,
        })
        .collect();
    let written = c.batch(&ops).await;
    assert_eq!(written.len(), ops.len());
    assert!(written.iter().all(Result::is_ok));
    let long: Vec<Tuple> = (0..300u64).map(|i| tuple![i, vec![1u8; 60_000]]).collect();
    let ops: Vec<WriteOp> = long
        .iter()
        .map(|pk| WriteOp::Put {
            keyspace: "k".into(),
            pk: pk.clone(),
            value: vec![],
            keys: None,
            cond: None,
            ttl_ms: None,
        })
        .collect();
    for r in c.batch(&ops).await {
        r.unwrap();
    }
    let got = c.get_many("k", &long).await.unwrap();
    assert!(
        got.iter()
            .zip(&long)
            .all(|(r, pk)| r.as_ref().unwrap().pk == *pk)
    );
}

/// Write all of `ops`, in batches.
async fn load(c: &Client, ops: impl Iterator<Item = WriteOp>) {
    let ops: Vec<WriteOp> = ops.collect();
    for part in ops.chunks(1000) {
        for r in c.batch(part).await {
            r.unwrap();
        }
    }
}

/// Independent writes in one request per group, each with its own
/// result; many of them; deleting a prefix in steps (R-API-8).
// spec: R-API-8, R-API-4
#[tokio::test(flavor = "multi_thread")]
async fn batched_writes_load_and_range_deletes() {
    let server = Server::start(Config {
        groups: 2,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("a", &[IndexDef::new("email", true)])
        .await
        .unwrap();
    c.create_keyspace("b", &[]).await.unwrap();
    let put = |ks: &str, pk: Tuple, v: u8, cond| WriteOp::Put {
        keyspace: ks.into(),
        pk,
        value: vec![v],
        keys: None,
        cond,
        ttl_ms: None,
    };
    // Mixed keyspaces; the third fails its condition and nothing else.
    let ops = vec![
        put("a", tuple![1u64], 1, None),
        put("b", tuple![1u64], 2, None),
        put("a", tuple![2u64], 3, Some(Condition::Exists)),
        WriteOp::Add {
            keyspace: "b".into(),
            pk: tuple![2u64],
            delta: 5,
            min: None,
            max: None,
            cond: None,
            ttl_ms: None,
        },
    ];
    let r = c.batch(&ops).await;
    assert!(r[0].is_ok() && r[1].is_ok() && r[3].is_ok(), "{r:?}");
    assert!(matches!(r[2], Err(Error::ConditionFailed { .. })), "{r:?}");
    assert_eq!(
        c.get("a", &tuple![1u64]).await.unwrap().unwrap().value,
        vec![1]
    );
    assert_eq!(
        c.get("b", &tuple![1u64]).await.unwrap().unwrap().value,
        vec![2]
    );
    assert!(c.get("a", &tuple![2u64]).await.unwrap().is_none());

    // A load of 5000 records, in five groups, each with a unique key.
    let ops = (0..5000u64).map(|i| WriteOp::Put {
        keyspace: "a".into(),
        pk: tuple![i % 5, i],
        value: i.to_be_bytes().to_vec(),
        keys: Some(vec![IndexKey::new("email", tuple![format!("u{i}")])]),
        cond: None,
        ttl_ms: None,
    });
    load(&c, ops).await;
    let count = |start: std::ops::Bound<Tuple>, end: std::ops::Bound<Tuple>| {
        let c = c.clone();
        async move {
            let mut req = ScanRequest {
                keyspace: "a".into(),
                index: None,
                start,
                end,
                reverse: false,
                limit: 1000,
                cursor: None,
                filters: vec![],
            };
            let mut n = 0;
            loop {
                let p = c.scan(&req).await.unwrap();
                n += p.items.len();
                match p.cursor {
                    Some(cur) => req.cursor = Some(cur),
                    None => return n,
                }
            }
        }
    };
    use std::ops::Bound::*;
    // The record written before, and the load.
    assert_eq!(count(Unbounded, Unbounded).await, 5001);
    // Group 3 holds 1000 records: more than one step's worth with the
    // records around it.
    assert_eq!(
        c.api()
            .delete_range("a")
            .key_prefix(tuple![3u64])
            .await
            .unwrap(),
        1000
    );
    assert_eq!(
        count(Included(tuple![3u64]), Included(tuple![3u64])).await,
        0
    );
    assert_eq!(count(Unbounded, Unbounded).await, 4001);
    // Their unique keys went with them; the others' stay.
    assert!(
        c.get_by("a", "email", &tuple!["u3"])
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        c.get_by("a", "email", &tuple!["u4"])
            .await
            .unwrap()
            .is_some()
    );
    // A group across groups 0 and 1, and the record (1) written first,
    // then nothing left to delete there.
    assert_eq!(
        c.delete_range("a", Included(tuple![0u64]), Excluded(tuple![2u64]))
            .await
            .unwrap(),
        2001
    );
    assert_eq!(
        c.delete_range("a", Included(tuple![0u64]), Excluded(tuple![2u64]))
            .await
            .unwrap(),
        0
    );
    assert_eq!(count(Unbounded, Unbounded).await, 2000);
}

/// The next whole frame from a node, prefix included; `None` once the
/// connection closes.
async fn next_frame(
    rd: &mut (impl tokio::io::AsyncRead + Unpin),
) -> Option<(Vec<u8>, zeta_proto::pb::frame::Body)> {
    use prost::Message;
    use tokio::io::AsyncReadExt;
    let mut prefix = zeta_proto::FramePrefix::default();
    let mut raw = Vec::new();
    let len = loop {
        raw.push(rd.read_u8().await.ok()?);
        if let Some(n) = prefix.push(*raw.last().unwrap()).unwrap() {
            break n as usize;
        }
    };
    let start = raw.len();
    raw.resize(start + len, 0);
    rd.read_exact(&mut raw[start..]).await.ok()?;
    let body = zeta_proto::pb::Frame::decode(&raw[start..]).unwrap().body;
    Some((raw, body.unwrap()))
}

/// A proxy in front of `node` that loses the first `n` answers that `lose`
/// picks: it closes the connection instead, once the node has done what it
/// was asked. Returns its address, and how many answers it has yet to lose.
async fn losing_answers(
    node: std::net::SocketAddr,
    n: u64,
    lose: fn(&zeta_proto::pb::response::Result) -> bool,
) -> (std::net::SocketAddr, Arc<AtomicU64>) {
    use tokio::io::AsyncWriteExt;
    use zeta_proto::pb::frame::Body;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let left = Arc::new(AtomicU64::new(n));
    let count = left.clone();
    tokio::spawn(async move {
        while let Ok((client, _)) = l.accept().await {
            let left = count.clone();
            tokio::spawn(async move {
                let server = tokio::net::TcpStream::connect(node).await.unwrap();
                let (mut from_client, mut to_client) = client.into_split();
                let (from_server, mut to_server) = server.into_split();
                let requests = tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
                });
                let mut from_server = tokio::io::BufReader::new(from_server);
                while let Some((raw, body)) = next_frame(&mut from_server).await {
                    let lost = matches!(&body, Body::Response(r)
                        if r.result.as_ref().is_some_and(lose));
                    let one_less = |n: u64| n.checked_sub(1);
                    let relaxed = Ordering::Relaxed;
                    if lost && left.try_update(relaxed, relaxed, one_less).is_ok()
                        || to_client.write_all(&raw).await.is_err()
                    {
                        break;
                    }
                }
                requests.abort();
            });
        }
    });
    (addr, left)
}

/// A batch whose answer is lost goes again, more than once if need be, and
/// each of its writes has run once: every one has the result, and leaves the
/// record, that a single run gives. A step of a range delete whose answer is
/// lost goes again too: nothing is missed, only the count is too low.
// spec: R-API-8, R-API-6, R-API-5
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_sent_again_applies_each_write_once() {
    use zeta_proto::pb::response::Result as R;
    let server = Server::start(single_node_config()).await.unwrap();
    let direct = Client::connect(server.addr).await.unwrap();
    direct.create_keyspace("k", &[]).await.unwrap();
    let put = |i: u64, cond| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![i],
        value: encode_number(7).to_vec(),
        keys: None,
        cond,
        ttl_ms: None,
    };
    let add = |i: u64| WriteOp::Add {
        keyspace: "k".into(),
        pk: tuple![i],
        delta: 1,
        min: None,
        max: None,
        cond: None,
        ttl_ms: None,
    };
    let delete = |i: u64| WriteOp::Delete {
        keyspace: "k".into(),
        pk: tuple![i],
        cond: None,
    };
    // A third each to insert, to count up and to delete, and one that must
    // fail its condition each time.
    load(&direct, (200..301).map(|i| put(i, None))).await;
    let ops: Vec<WriteOp> = (0..100)
        .map(|i| put(i, Some(Condition::NotExists)))
        .chain((100..200).map(add))
        .chain((200..300).map(delete))
        .chain([put(300, Some(Condition::NotExists))])
        .collect();
    let (addr, left) = losing_answers(server.addr, 3, |r| matches!(r, R::Batch(_))).await;
    let c = Client::connect(addr).await.unwrap();
    let results = c.batch(&ops).await;
    assert_eq!(left.load(Ordering::Relaxed), 0, "three answers were lost");
    for (i, r) in results.iter().enumerate() {
        let once = match i {
            0..100 => matches!(r, Ok(WriteOutcome::Written { .. })),
            100..200 => matches!(r, Ok(WriteOutcome::Added { value: 1, .. })),
            200..300 => matches!(r, Ok(WriteOutcome::Deleted { existed: true })),
            _ => matches!(r, Err(Error::ConditionFailed { .. })),
        };
        assert!(once, "write {i}: {r:?}");
    }
    for i in 0..301u64 {
        let got = direct.get("k", &tuple![i]).await.unwrap();
        let got = got.map(|r| decode_number(&r.value).unwrap());
        let want = [Some(7), Some(1), None, Some(7)][i as usize / 100];
        assert_eq!(got, want, "record {i}");
    }

    // Two steps' worth of records, and one past the end.
    load(&direct, (1_000..2_501).map(|i| put(i, None))).await;
    let (addr, left) = losing_answers(server.addr, 1, |r| matches!(r, R::DeleteRange(_))).await;
    let c = Client::connect(addr).await.unwrap();
    use std::ops::Bound::{Excluded, Included};
    let bounds = (Included(tuple![1_000u64]), Excluded(tuple![2_500u64]));
    let deleted = c.delete_range("k", bounds.0, bounds.1).await.unwrap();
    assert_eq!(left.load(Ordering::Relaxed), 0, "an answer was lost");
    assert_eq!(deleted, 500, "those of the lost answer are not counted");
    let rest = ScanRequest {
        start: Included(tuple![1_000u64]),
        ..ScanRequest::prefix("k", None, tuple![], 10)
    };
    let page = c
        .scan(&ScanRequest {
            end: std::ops::Bound::Unbounded,
            ..rest
        })
        .await
        .unwrap();
    let left: Vec<_> = page.items.into_iter().map(|i| i.record.pk).collect();
    assert_eq!(left, [tuple![2_500u64]]);
}

/// Batches in flight while the leader crashes: the client sends each again,
/// so that every write succeeds, and none runs twice. One that did would fail
/// its `NotExists` condition, or count twice. Range deletes go on too, and
/// miss nothing.
// spec: R-API-8, R-API-6, R-API-5, R-HA-3
#[tokio::test(flavor = "multi_thread")]
async fn batches_in_flight_survive_a_leader_crash_exactly_once() {
    let (peers, data) = three_peers();
    let starts = (1..=3).map(|id| (id, node_config(id, &peers, &data)));
    let mut nodes = start_nodes(starts.collect()).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    let c = c.with_timeout(Duration::from_secs(20));
    c.create_keyspace("k", &[]).await.unwrap();
    const WRITERS: u64 = 8;
    const BATCHES: u64 = 40;
    const EACH: u64 = 50;
    let quarter = Arc::new(tokio::sync::Barrier::new(WRITERS as usize + 1));
    let mut tasks = Vec::new();
    for t in 0..WRITERS {
        let (c, quarter) = (c.clone(), quarter.clone());
        tasks.push(tokio::spawn(async move {
            for b in 0..BATCHES {
                if b == BATCHES / 4 {
                    quarter.wait().await;
                }
                let put = |i| WriteOp::Put {
                    keyspace: "k".into(),
                    pk: tuple![t, b, i],
                    value: vec![1],
                    keys: None,
                    cond: Some(Condition::NotExists),
                    ttl_ms: None,
                };
                let count = WriteOp::Add {
                    keyspace: "k".into(),
                    pk: tuple!["count"],
                    delta: 1,
                    min: None,
                    max: None,
                    cond: None,
                    ttl_ms: None,
                };
                let ops: Vec<WriteOp> = (0..EACH).map(put).chain([count]).collect();
                for (i, r) in c.batch(&ops).await.into_iter().enumerate() {
                    r.unwrap_or_else(|e| panic!("writer {t}, batch {b}, write {i}: {e}"));
                }
            }
        }));
    }
    // Three steps each, one delete after another until the writers are done.
    let deleting = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let deleter = tokio::spawn({
        let (c, deleting) = (c.clone(), deleting.clone());
        async move {
            let mut round = 0u64;
            while deleting.load(Ordering::Relaxed) {
                let put = |i| WriteOp::Put {
                    keyspace: "k".into(),
                    pk: tuple!["old", round, i],
                    value: vec![1],
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                };
                load(&c, (0..2_500u64).map(put)).await;
                let all = std::ops::Bound::Included(tuple!["old", round]);
                c.delete_range("k", all.clone(), all).await.unwrap();
                let left = ScanRequest::prefix("k", None, tuple!["old", round], 10);
                let left = c.scan(&left).await.unwrap().items;
                assert!(left.is_empty(), "round {round}: {left:?}");
                round += 1;
            }
            round
        }
    });
    quarter.wait().await;
    let leader = wait_for_leader(&nodes).await;
    nodes.remove(&leader).unwrap().kill();
    for t in tasks {
        t.await.unwrap();
    }
    deleting.store(false, Ordering::Relaxed);
    assert!(deleter.await.unwrap() > 0);
    let count = c.get("k", &tuple!["count"]).await.unwrap().unwrap();
    assert_eq!(
        decode_number(&count.value),
        Some((WRITERS * BATCHES) as i64)
    );
    for t in 0..WRITERS {
        let mut all = ScanRequest::prefix("k", None, tuple![t], 1000);
        let mut n = 0;
        loop {
            let page = c.scan(&all).await.unwrap();
            n += page.items.len() as u64;
            all.cursor = page.cursor;
            if all.cursor.is_none() {
                break;
            }
        }
        assert_eq!(n, BATCHES * EACH, "writer {t}");
    }
}

/// A load balancer in front of `nodes`: each connection goes to the next
/// node in turn.
async fn balancer(nodes: Vec<std::net::SocketAddr>) -> std::net::SocketAddr {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        for node in nodes.into_iter().cycle() {
            let Ok((mut client, _)) = l.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut server = tokio::net::TcpStream::connect(node).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    addr
}

/// One page of three records of a scan of `k`, on a connection of its own,
/// with its timestamp and the numbers it found.
async fn scan_page(
    to: std::net::SocketAddr,
    mode: Option<zeta_proto::pb::read_mode::Mode>,
    cursor: bytes::Bytes,
) -> Result<(u64, Vec<u64>, bytes::Bytes), Error> {
    use pb::response::Result as R;
    use zeta_proto::{self as wire, pb};
    let mut s = tokio::net::TcpStream::connect(to).await.unwrap();
    let all = Some(wire::bound_to_pb(&std::ops::Bound::Unbounded));
    let req = pb::Request {
        timeout_ms: 5000,
        read: mode.map(|m| pb::ReadMode { mode: Some(m) }),
        op: Some(pb::request::Op::Scan(pb::ScanRequest {
            keyspace: "k".into(),
            start: all.clone(),
            end: all,
            limit: 3,
            cursor,
            ..Default::default()
        })),
        ..Default::default()
    };
    let r = raw_request(&mut s, &req, false).await;
    match r.result {
        Some(R::Scan(p)) => {
            let value = |i| wire::scan_item_from_pb(i).unwrap().record.value;
            let number = |v: Vec<u8>| u64::from_be_bytes(v.try_into().unwrap());
            let values = p.items.into_iter().map(|i| number(value(i)));
            Ok((r.ts, values.collect(), p.cursor))
        }
        Some(R::Error(e)) => Err(wire::error_from_pb(e)),
        r => panic!("{r:?}"),
    }
}

/// So loose that a follower always serves the read itself.
const ANY_AGE: zeta_proto::pb::read_mode::Mode = zeta_proto::pb::read_mode::Mode::BoundedMs(60_000);

/// Wait until a node has the state at `ts`, without a scan, which would
/// have it hold a snapshot.
async fn caught_up(node: std::net::SocketAddr, ts: u64) {
    use zeta_proto::{self as wire, pb};
    for _ in 0..500 {
        let get = pb::request::Op::Get(pb::GetRequest {
            keyspace: "k".into(),
            pk: Some(wire::tuple_to_pb(&tuple![0u64])),
        });
        if raw_read(node, ANY_AGE, get, true).await.ts >= ts {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the node never caught up");
}

/// Behind a load balancer a client cannot keep a scan's pages on one node
/// (E-0158). Its pages are still of one snapshot, whichever nodes serve them
/// and in whichever mode, and each node that serves one holds it.
// spec: R-CONS-2, R-CONS-3, R-WIRE-2
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_behind_a_load_balancer_reads_one_snapshot() {
    use zeta_proto::pb::read_mode::Mode;
    let (peers, data) = three_peers();
    let cfg = |id| Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, &peers, &data)
    };
    let nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let leader = wait_for_settled_leader(&nodes).await;
    let c = Client::connect(nodes[&leader].addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let lb = balancer(nodes.values().map(|n| n.addr).collect()).await;
    let delete = async |pk| {
        let op = WriteOp::Delete {
            keyspace: "k".into(),
            pk,
            cond: None,
        };
        c.write(&op).await.unwrap();
    };
    for mode in ["strong", "session", "bounded", "as of"] {
        // Until every node has it: a bounded read may be of a state before.
        write_range(&c, 0, 20).await;
        let written = c.session_ts();
        for n in nodes.values() {
            caught_up(n.addr, written).await;
        }
        let how = match mode {
            "strong" => None,
            "session" => Some(Mode::Session(written)),
            "bounded" => Some(ANY_AGE),
            _ => Some(Mode::AsOf(written)),
        };
        let (ts, mut seen, mut cursor) = scan_page(lb, how, Default::default()).await.unwrap();
        let mut pages = 1u64;
        while !cursor.is_empty() {
            // Between any two pages: other values, a deletion and an insert.
            for i in 0..20u64 {
                let v = (1_000 + pages).to_be_bytes();
                c.put("k", tuple![i], v).await.unwrap();
            }
            delete(tuple![19u64]).await;
            c.put("k", tuple![7u64, pages], [0; 8]).await.unwrap();
            let (at, found, next) = scan_page(lb, how, cursor).await.unwrap();
            assert_eq!(at, ts, "{mode}: page {pages}");
            seen.extend(found);
            cursor = next;
            pages += 1;
        }
        assert!(pages > 3, "every node was asked for a page");
        assert_eq!(seen, (0..20).collect::<Vec<u64>>(), "{mode}");
        for i in 1..pages {
            delete(tuple![7u64, i]).await;
        }
    }
    for (id, n) in &nodes {
        let (_, m) = admin_get(n.admin_addr.unwrap(), "/metrics").await;
        assert!(metric(&m, "zeta_storage_held_snapshots") > 0, "node {id}");
    }
}

/// Any node that holds a group serves strong scans of it, and none misses a
/// write that was answered before the scan began.
// spec: R-HA-7, R-CONS-1, R-CONS-2, R-WIRE-2
#[tokio::test(flavor = "multi_thread")]
async fn strong_scans_run_on_every_node() {
    let (peers, data) = three_peers();
    let cfg = |id| Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..node_config(id, &peers, &data)
    };
    let nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let leader = wait_for_settled_leader(&nodes).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 10).await;
    let served = async |id: u64| {
        let (_, m) = admin_get(nodes[&id].admin_addr.unwrap(), "/metrics").await;
        metric(&m, "zeta_follower_scans_total")
    };
    // Others write meanwhile, so that something is always open.
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let others: Vec<_> = (0..4u64)
        .map(|i| {
            let (c, done) = (c.clone(), done.clone());
            tokio::spawn(async move {
                while !done.load(Ordering::Relaxed) {
                    c.put("k", tuple![100 + i], [1; 8]).await.unwrap();
                }
            })
        })
        .collect();
    for i in 1..=60u64 {
        c.put("k", tuple![0u64], i.to_be_bytes()).await.unwrap();
        let written = c.session_ts();
        for n in nodes.values() {
            let (ts, found, _) = scan_page(n.addr, None, Default::default()).await.unwrap();
            assert!(ts >= written);
            assert_eq!(found, vec![i, 1, 2]);
        }
    }
    done.store(true, Ordering::Relaxed);
    for o in others {
        o.await.unwrap();
    }
    // A leader names no time for a keyspace that its group does not have, or not yet:
    // it could be from before writes in the group that had it (R-PART-8).
    let point = async |keyspace: &str| {
        use zeta_proto::pb::{ReadPointRequest, request::Op, response::Result};
        let ask = ReadPointRequest {
            group: 1,
            keyspace: keyspace.into(),
            ..Default::default()
        };
        let r = raw_call(nodes[&leader].addr, None, Op::ReadPoint(ask)).await;
        matches!(r.result, Some(Result::ReadPoint(_)))
    };
    assert!(point("k").await);
    assert!(!point("other").await);
    // One may have been behind for a moment, and passed a scan on.
    for id in nodes.keys() {
        let n = served(*id).await;
        assert!(
            if *id == leader { n == 0 } else { n > 30 },
            "node {id}: {n}"
        );
    }
    // The client goes to each in turn, once it knows them, and stays with one
    // for all pages.
    let all = ScanRequest::prefix("k", None, Tuple::default(), 2);
    let mut before = Vec::new();
    for _ in 0..500 {
        c.scan(&all).await.unwrap();
        before = vec![served(1).await, served(2).await, served(3).await];
        if before.iter().filter(|n| **n > 60).count() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for _ in 0..3 {
        let mut req = all.clone();
        loop {
            req.cursor = c.scan(&req).await.unwrap().cursor;
            if req.cursor.is_none() {
                break;
            }
        }
    }
    let pages = 14_u64.div_ceil(2);
    for (id, before) in (1..).zip(before) {
        let n = served(id).await - before;
        // An empty one may be the last.
        let one = id == leader && n == 0 || (pages..=pages + 1).contains(&n);
        assert!(one, "node {id}: {n} pages");
    }
}

/// Every node serves scans by an index as soon as creating it was answered.
// spec: R-HA-7, R-PART-6
#[tokio::test(flavor = "multi_thread")]
async fn a_new_index_serves_scans_on_every_node() {
    let (peers, data) = three_peers();
    let nodes = start_nodes(
        (1..=3)
            .map(|id| (id, node_config(id, &peers, &data)))
            .collect(),
    )
    .await;
    wait_for_settled_leader(&nodes).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    for i in 0..20 {
        let index = IndexDef {
            name: format!("i{i}"),
            unique: false,
        };
        c.create_index("k", &index).await.unwrap();
        let scan = ScanRequest::prefix("k", Some(&index.name), Tuple::default(), 10);
        for _ in 0..nodes.len() {
            c.scan(&scan).await.unwrap();
        }
    }
}

/// A node that cannot reach the leader, though it hears from it, sends a strong
/// scan there while the scan still has time.
// spec: R-HA-7, R-WIRE-2
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_passes_by_a_node_that_cannot_reach_the_leader() {
    use zeta_proto::pb;
    let (peers, data) = three_peers();
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let nodes = start_nodes(
        (1..=3)
            .map(|id| {
                let mut peers = peers.clone();
                if id == 1 {
                    // The leader will be node 2 (`wait_for_settled_leader`).
                    let to = peers[&2].clone();
                    peers.insert(2, swallower(to, cut.clone()));
                }
                (id, node_config(id, &peers, &data))
            })
            .collect(),
    )
    .await;
    let leader = wait_for_settled_leader(&nodes).await;
    assert_eq!(leader, 2);
    let c = Client::connect(nodes[&leader].addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 3).await;
    let one = nodes[&1].addr;
    caught_up(one, c.session_ts()).await;
    let (_, found, _) = scan_page(one, None, Default::default()).await.unwrap();
    assert_eq!(found, [0, 1, 2]);
    cut.store(true, Ordering::Relaxed);
    for _ in 0..3 {
        let mut s = tokio::net::TcpStream::connect(one).await.unwrap();
        let all = Some(zeta_proto::bound_to_pb(&std::ops::Bound::Unbounded));
        let req = pb::Request {
            timeout_ms: 5_000,
            op: Some(pb::request::Op::Scan(pb::ScanRequest {
                keyspace: "k".into(),
                start: all.clone(),
                end: all,
                limit: 3,
                ..Default::default()
            })),
            ..Default::default()
        };
        let start = std::time::Instant::now();
        let r = raw_request(&mut s, &req, true).await;
        let Some(pb::response::Result::Error(e)) = r.result else {
            panic!("{r:?}");
        };
        let e = zeta_proto::error_from_pb(e);
        assert!(matches!(e, Error::NotLeader { .. }), "{e}");
        assert!(start.elapsed() < Duration::from_millis(2_500));
    }
}

/// An address that passes connections on to `to`, and while `cut` takes what
/// comes and passes nothing on.
fn swallower(to: String, cut: Arc<std::sync::atomic::AtomicBool>) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.set_nonblocking(true).unwrap();
    let at = l.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let l = tokio::net::TcpListener::from_std(l).unwrap();
        while let Ok((near, _)) = l.accept().await {
            let Ok(far) = tokio::net::TcpStream::connect(&to).await else {
                continue;
            };
            let ((mut a, mut b), (mut c, mut d)) = (near.into_split(), far.into_split());
            let gone = cut.clone();
            tokio::spawn(async move {
                let mut buf = vec![0; 64 << 10];
                while let Ok(n @ 1..) = a.read(&mut buf).await {
                    if !gone.load(Ordering::Relaxed) && d.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
            tokio::spawn(async move { tokio::io::copy(&mut c, &mut b).await });
        }
    });
    at
}

/// What a scan loses behind a load balancer is the hold on its snapshot:
/// past the history window, a node that has not served it before refuses to
/// go on, rather than return another state. A strong scan that the leader
/// holds goes on through any node, which passes it on.
// spec: R-CONS-2, R-CONS-3, R-STOR-4, R-WIRE-2
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_that_changes_nodes_has_only_the_history_window() {
    let (peers, data) = three_peers();
    const HISTORY_MS: u64 = 10_000; // The least there is.
    let cfg = |id| {
        let mut cfg = node_config(id, &peers, &data);
        cfg.db.history_ms = HISTORY_MS;
        cfg
    };
    let nodes = start_nodes((1..=3).map(|id| (id, cfg(id))).collect()).await;
    let leader = wait_for_settled_leader(&nodes).await;
    let c = Client::connect(nodes[&leader].addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    write_range(&c, 0, 20).await;
    let led_by = leader;
    let leader = nodes[&leader].addr;
    let mut followers = nodes.values().map(|n| n.addr).filter(|a| *a != leader);
    let (one, other) = (followers.next().unwrap(), followers.next().unwrap());

    // Once it has the records: before, it might forward the scan, and the
    // leader would hold the snapshot instead.
    caught_up(one, c.session_ts()).await;
    let (ts, _, relaxed) = scan_page(one, Some(ANY_AGE), Default::default())
        .await
        .unwrap();
    // Another snapshot, so that the leader does not hold the first.
    write_range(&c, 0, 20).await;
    let (strong_ts, _, strong) = scan_page(leader, None, Default::default()).await.unwrap();
    assert!(strong_ts > ts);
    // A node's window ends at the last commit it applied, not at the clock:
    // write until a commit is past it, then wait until each node has that.
    while c.session_ts() <= ts + zeta_core::hlc::from_millis(HISTORY_MS) {
        for i in 0..20u64 {
            c.put("k", tuple![i], [9; 8]).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for node in [one, other, leader] {
        caught_up(node, c.session_ts()).await;
    }
    let (at, found, _) = scan_page(one, Some(ANY_AGE), relaxed.clone())
        .await
        .unwrap();
    assert_eq!((at, found), (ts, vec![3, 4, 5]), "the node that held it");
    for to in [other, leader] {
        let refused = scan_page(to, Some(ANY_AGE), relaxed.clone()).await;
        assert_eq!(refused.unwrap_err(), Error::SnapshotExpired);
    }
    let leads = wait_for_leader(&nodes).await;
    assert_eq!(leads, led_by, "this test needs the leader to stay");
    for to in [one, other, leader] {
        let (at, found, _) = scan_page(to, None, strong.clone()).await.unwrap();
        assert_eq!((at, found), (strong_ts, vec![3, 4, 5]), "a strong scan");
    }
}

/// A range delete whose step ends on a key that longer keys extend still
/// deletes those: the next step starts at the key, not after its prefix
/// (R-API-8, R-DATA-4).
// spec: R-API-8, R-DATA-6
#[tokio::test(flavor = "multi_thread")]
async fn a_range_delete_step_ending_on_a_prefix_misses_nothing() {
    let server = Server::start(single_node_config()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("v", &[]).await.unwrap();
    let put = |pk: Tuple| WriteOp::Put {
        keyspace: "v".into(),
        pk,
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    // 999 keys, then (1): the first step ends exactly there; then (1, j)
    // and (2) after it.
    let ops = (0..999u64)
        .map(|i| put(tuple![0u64, i]))
        .chain([put(tuple![1u64])])
        .chain((0..5u64).map(|j| put(tuple![1u64, j])))
        .chain([put(tuple![2u64])]);
    load(&c, ops).await;
    use std::ops::Bound::Unbounded;
    assert_eq!(
        c.delete_range("v", Unbounded, Unbounded).await.unwrap(),
        1006
    );
    let page = c
        .scan(&ScanRequest {
            keyspace: "v".into(),
            index: None,
            start: Unbounded,
            end: Unbounded,
            reverse: false,
            limit: 10,
            cursor: None,
            filters: vec![],
        })
        .await
        .unwrap();
    assert!(page.items.is_empty(), "{:?}", page.items);
}

/// With `--ack memory`, a graceful stop makes the log durable and says so
/// in a `CLEAN` file, which the next start removes before acknowledging
/// anything. A node that stops otherwise leaves none, and starts
/// forgetful: it recovers first, then serves again (E-0189).
// spec: R-STOR-3, R-HA-1
#[tokio::test(flavor = "multi_thread")]
async fn a_clean_stop_with_ack_memory_is_recorded_once() {
    let cfg = Config {
        ack: zeta_server::Ack::Memory { forgetful: false },
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    };
    let clean = cfg.data.join("CLEAN");
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    c.put("k", tuple![1u64], vec![1]).await.unwrap();
    server.stop().await;
    assert!(clean.exists(), "a graceful stop records itself");
    let server = Server::start(cfg.clone()).await.unwrap();
    assert!(!clean.exists(), "a start removes the record");
    let c = Client::connect(server.addr).await.unwrap();
    c.put("k", tuple![2u64], vec![2]).await.unwrap();
    server.kill();
    assert!(!clean.exists(), "a crash leaves no record");
    let server = Server::start(cfg).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match c.get("k", &tuple![1u64]).await {
            Ok(r) => {
                assert_eq!(r.map(|r| r.value), Some(vec![1]));
                break;
            }
            Err(e) if std::time::Instant::now() < deadline => {
                let _ = e;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("the forgetful node never served again: {e}"),
        }
    }
    // Recovery ends on a tick (10 ms here) once each group has a leader.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (_, m) = admin_get(server.admin_addr.unwrap(), "/metrics").await;
    assert!(
        m.lines().any(|l| l == "zeta_recovering_groups 0"),
        "the metric shows the recovery over:\n{m}"
    );
    server.stop().await;
    assert!(
        clean.exists(),
        "once recovered, a graceful stop records itself"
    );
}

/// Whether the server closes `s` within two seconds after `bytes` are
/// written to it, without answering.
async fn closes_after(s: &mut tokio::net::TcpStream, bytes: &[u8]) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // The server may close before reading all of it.
    let _ = s.write_all(bytes).await;
    let mut buf = [0u8; 64];
    matches!(
        tokio::time::timeout(Duration::from_secs(2), s.read(&mut buf)).await,
        Ok(Ok(0) | Err(_))
    )
}

fn node_frame(body: zeta_proto::ipb::node_frame::Body) -> bytes::BytesMut {
    let mut out = bytes::BytesMut::new();
    zeta_proto::encode_frame(&mut out, &zeta_proto::ipb::NodeFrame { body: Some(body) });
    out
}

/// Bulk writes too large for one request go in several, each write with
/// its own result; what cannot be split and is too large is refused, at
/// once and without harm to other requests.
// spec: R-API-8, R-DATA-8, R-WIRE-1
#[tokio::test(flavor = "multi_thread")]
async fn bulk_writes_of_any_total_size_go_through() {
    let (_server, c) = start().await;
    c.create_keyspace("k", &[]).await.unwrap();
    let put = |pk: u64, len: usize| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![pk],
        value: vec![7; len],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    // Twice the largest request, in small values and in large ones.
    load(&c, (0..1600).map(|i| put(i, 10 << 10))).await;
    let large: Vec<WriteOp> = (0..16).map(|i| put(i, 1 << 20)).collect();
    for r in c.batch(&large).await {
        r.unwrap();
    }
    let r = c.get("k", &tuple![15u64]).await.unwrap().unwrap();
    assert_eq!(r.value.len(), 1 << 20);
    // A transaction is one request, and so is one write.
    let too_large = Error::LimitExceeded("request size");
    let txn = Txn {
        conditions: vec![],
        ops: large,
    };
    let start = std::time::Instant::now();
    let other = c.clone();
    let reads = tokio::spawn(async move {
        for _ in 0..50 {
            other.get("k", &tuple![100u64]).await.unwrap().unwrap();
        }
    });
    assert_eq!(c.txn(&txn).await, Err(too_large.clone()));
    let r = c.batch(&[put(1, 1), put(2, 11 << 20), put(3, 1)]).await;
    assert!(r[0].is_ok() && r[2].is_ok(), "{r:?}");
    assert_eq!(r[1], Err(too_large));
    reads.await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(2), "without retries");
}

/// A filter leaves out what scanning its span would not return, and the metrics show
/// how many records a scan visited for those it returned.
// spec: R-API-12, R-OBS-1, R-WIRE-6
#[tokio::test(flavor = "multi_thread")]
async fn scans_filter_records() {
    use zeta_client::{Scan, index_prefix, key, key_range};
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let db = zeta_client::Client::connect([server.addr.to_string()])
        .await
        .unwrap();
    db.create_keyspace("k")
        .index("by")
        .index("tag")
        .await
        .unwrap();
    let ops = (0..3000i64).map(|i| {
        zeta_client::Op::put("k", key![i], "")
            .index_key("by", key![i % 2])
            .index_key("tag", key![i % 1000])
    });
    for r in db.batch().ops(ops).await {
        r.unwrap();
    }
    let all = async |mut scan: Scan| {
        let mut pks = Vec::new();
        while let Some(item) = scan.next().await.unwrap() {
            pks.push(item.record.pk);
        }
        pks
    };
    let is = |pks: &[i64]| pks.iter().map(|i| key![*i]).collect::<Vec<_>>();
    let even = || index_prefix("by", key![0]);
    let tag = |n: i64| index_prefix("tag", key![n]);
    let low = || key_range(..key![2000]);
    let scan = || db.scan("k");
    let of_even = || scan().index_prefix("by", key![0]);
    let found = all(of_even().filter_any([tag(7), tag(8)])).await;
    assert_eq!(found, is(&[8, 1008, 2008]));
    let found = all(of_even().filter(tag(8)).filter(low())).await;
    assert_eq!(found, is(&[8, 1008]));
    let admin = server.admin_addr.unwrap();
    let counts = async || {
        let (_, page) = admin_get(admin, "/metrics").await;
        ["visited", "returned"].map(|n| metric(&page, &format!("zeta_scan_records_{n}_total ")))
    };
    let before = counts().await;
    let found = all(scan().filter(tag(8)).reverse().limit(2)).await;
    assert_eq!(found, is(&[2008, 1008]));
    let after = counts().await;
    assert_eq!(after[1] - before[1], 2);
    assert_eq!(after[0] - before[0], 1992, "2999 to 1008");
    let found = all(scan().filter_any([tag(7), tag(8)]).filter_not(even())).await;
    assert_eq!(found, is(&[7, 1007, 2007]));
    let page = scan().filter(tag(8)).limit(3).page(None).await.unwrap();
    assert_eq!(page.items.len(), 3);
    for bad in [
        scan().filter_any([]),
        scan().filter(index_prefix("", key![1])),
    ] {
        let e = bad.page(None).await.unwrap_err();
        assert!(matches!(e, zeta_client::Error::InvalidArgument(_)), "{e}");
    }
    let e = scan()
        .filter(index_prefix("none", key![1]))
        .page(None)
        .await;
    assert!(
        matches!(e, Err(zeta_client::Error::IndexNotFound(_))),
        "{e:?}"
    );
}

/// Pages of large records, or of small ones with large keys, stay within a
/// response: scans, reads of many records and change feeds all get through
/// them.
// spec: R-DATA-6, R-API-8, R-CDC-1, R-WIRE-1
#[tokio::test(flavor = "multi_thread")]
async fn pages_of_large_records_fit_in_a_response() {
    use std::ops::Bound;
    use zeta_client::{Change, Event, SubscribeFrom};
    let (_server, c) = start().await;
    let by = |name: &str| IndexDef {
        name: name.into(),
        unique: false,
    };
    c.create_keyspace("k", &[by("tag")]).await.unwrap();
    // 25 MiB of values, then 18 MiB of keys.
    let put = |pk: u64, len: usize, keys: u64| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![pk],
        value: vec![7; len],
        keys: Some(
            (0..keys)
                .map(|n| IndexKey {
                    index: "tag".into(),
                    key: tuple![n, "t".repeat(900)],
                })
                .collect(),
        ),
        cond: None,
        ttl_ms: None,
    };
    let ops = (0..256)
        .map(|i| put(i, 100 << 10, 0))
        .chain((256..576).map(|i| put(i, 1, 64)));
    load(&c, ops).await;
    let timely = |f| tokio::time::timeout(Duration::from_secs(4), f);

    let pks: Vec<Tuple> = (0..576u64).map(|i| tuple![i]).collect();
    let many = timely(c.get_many("k", &pks)).await;
    let many = many.expect("get_many ends").unwrap();
    assert!(many.iter().all(|r| r.is_some()) && many.len() == 576);

    let mut scan = ScanRequest {
        keyspace: "k".into(),
        index: None,
        start: Bound::Unbounded,
        end: Bound::Unbounded,
        reverse: false,
        limit: 1000,
        cursor: None,
        filters: vec![],
    };
    let mut seen = 0;
    loop {
        let page = tokio::time::timeout(Duration::from_secs(4), c.scan(&scan)).await;
        let page = page.expect("a scan ends").unwrap();
        seen += page.items.len();
        scan.cursor = page.cursor;
        if scan.cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen, 576);

    let mut sub = c
        .api()
        .subscribe(["k"], SubscribeFrom::Beginning)
        .await
        .unwrap();
    let mut seen = 0;
    while let Event::Change(Change { record, .. }) =
        tokio::time::timeout(Duration::from_secs(4), sub.next())
            .await
            .expect("a feed goes on")
            .unwrap()
    {
        seen += u64::from(record.is_some());
    }
    assert_eq!(seen, 576);
}

/// The longest value is a setting: values up to it can be written and
/// compared, alone, in batches and in transactions, and longer ones are
/// refused. Lowering it leaves what was written readable.
// spec: R-DATA-8, R-API-1, R-K8S-4
#[tokio::test(flavor = "multi_thread")]
async fn the_maximum_value_size_is_a_setting() {
    use zeta_core::limits::{DEFAULT_MAX_VALUE_BYTES, MAX_VALUE_BYTES};
    let put = |ks: &str, pk: u64, len: usize, cond: Option<usize>| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![pk],
        value: vec![7; len],
        keys: None,
        cond: cond.map(|len| Condition::ValueIs(vec![7; len])),
        ttl_ms: None,
    };
    let txn = |ops| Txn {
        conditions: vec![],
        ops,
    };
    let refused = Error::LimitExceeded("value size");
    // Values up to `max` go through on every path; longer ones on none.
    let check = async |c: &Client, ks: &str, other: &str, max: usize| {
        c.write(&put(ks, 1, max, None)).await.unwrap();
        c.write(&put(ks, 1, max, Some(max))).await.unwrap();
        for r in c
            .batch(&[put(ks, 2, max, None), put(ks, 3, max, None)])
            .await
        {
            r.unwrap();
        }
        for r in [
            txn(vec![put(ks, 1, max, Some(max))]),
            // Across groups, where there are two.
            txn(vec![put(ks, 4, max, None), put(other, 4, max, None)]),
        ] {
            let r = c.txn(&r).await.unwrap();
            assert!(matches!(r, TxnOutcome::Committed(_)), "{r:?}");
        }
        let pks: Vec<Tuple> = (1..5u64).map(|i| tuple![i]).collect();
        let all = c.get_many(ks, &pks).await.unwrap();
        assert!(all.iter().flatten().all(|r| r.value.len() == max) && all.len() == 4);

        for op in [put(ks, 1, max + 1, None), put(ks, 1, 1, Some(max + 1))] {
            assert_eq!(c.write(&op).await, Err(refused.clone()));
            let r = c.batch(std::slice::from_ref(&op)).await;
            assert_eq!(r, [Err(refused.clone())]);
            let one = c.txn(&txn(vec![op.clone()])).await;
            assert_eq!(one, Err(refused.clone()));
            let two = c.txn(&txn(vec![put(other, 1, 1, None), op])).await;
            assert_eq!(two, Err(refused.clone()));
        }
        let r = c
            .txn(&Txn {
                conditions: vec![TxnCondition {
                    keyspace: ks.into(),
                    target: Target::Pk(tuple![1u64]),
                    cond: Condition::ValueIs(vec![7; max + 1]),
                }],
                ops: vec![],
            })
            .await;
        assert_eq!(r, Err(refused.clone()));
    };

    let (_server, c) = start().await;
    c.create_keyspace("k", &[]).await.unwrap();
    check(&c, "k", "k", DEFAULT_MAX_VALUE_BYTES).await;

    // Larger than any fixed frame or buffer, over two groups; then lower,
    // on the same data.
    const LARGE: usize = 16 << 20;
    let mut cfg = Config {
        groups: 2,
        max_value_bytes: LARGE,
        ..single_node_config()
    };
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("a", &[]).await.unwrap();
    c.create_keyspace("b", &[]).await.unwrap();
    check(&c, "a", "b", LARGE).await;
    server.stop().await;
    cfg.max_value_bytes = 1 << 10;
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let r = c.get("a", &tuple![1u64]).await.unwrap().unwrap();
    assert_eq!(r.value.len(), LARGE);
    check(&c, "a", "b", 1 << 10).await;
    server.stop().await;

    for bad in [0, MAX_VALUE_BYTES + 1] {
        cfg.max_value_bytes = bad;
        assert!(Server::start(cfg.clone()).await.is_err(), "{bad}");
    }
}

/// Keys as long as the setting says can be stored, primary and index, alone,
/// in batches and in transactions, and longer ones are refused. Lowering it
/// leaves records with longer keys readable, and they can be removed.
// spec: R-DATA-8, R-K8S-4
#[tokio::test(flavor = "multi_thread")]
async fn the_maximum_key_size_is_a_setting() {
    use zeta_core::limits::{DEFAULT_MAX_KEY_BYTES, MAX_KEY_BYTES};
    // A string takes two bytes besides its own, and one for each zero.
    let key = |len: usize| {
        let key = tuple![format!("\0{}", "k".repeat(len - 4))];
        assert_eq!(key.encode().len(), len);
        key
    };
    let put = |ks: &str, pk: Tuple, index: Option<Tuple>| WriteOp::Put {
        keyspace: ks.into(),
        pk,
        value: vec![],
        keys: index.map(|k| vec![IndexKey::new("i", k)]),
        cond: None,
        ttl_ms: None,
    };
    let add_keys = |ks: &str, k: Tuple| WriteOp::AddKeys {
        keyspace: ks.into(),
        pk: tuple![1u64],
        keys: vec![IndexKey::new("i", k)],
        cond: None,
    };
    let add = |ks: &str, pk: Tuple| WriteOp::Add {
        keyspace: ks.into(),
        pk,
        delta: 1,
        min: None,
        max: None,
        cond: None,
        ttl_ms: None,
    };
    let refused = Error::LimitExceeded("key size");
    let check = async |c: &Client, ks: &str, other: &str, max: usize| {
        let ops = |len: usize| {
            [
                put(ks, key(len), None),
                put(ks, tuple![1u64], Some(key(len))),
                add_keys(ks, key(len)),
                add(ks, tuple!["n", "k".repeat(len - 5)]),
            ]
        };
        let txn = |ops| Txn {
            conditions: vec![],
            ops,
        };
        for op in ops(max) {
            c.write(&op).await.unwrap();
            c.batch(std::slice::from_ref(&op)).await[0]
                .as_ref()
                .unwrap();
            for ops in [vec![op.clone()], vec![put(other, tuple![2u64], None), op]] {
                let r = c.txn(&txn(ops)).await.unwrap();
                assert!(matches!(r, TxnOutcome::Committed(_)), "{r:?}");
            }
        }
        for op in ops(max + 1) {
            assert_eq!(c.write(&op).await, Err(refused.clone()));
            let r = c.batch(std::slice::from_ref(&op)).await;
            assert_eq!(r, [Err(refused.clone())]);
            for ops in [vec![op.clone()], vec![put(other, tuple![2u64], None), op]] {
                assert_eq!(c.txn(&txn(ops)).await, Err(refused.clone()));
            }
        }
    };
    let index = [IndexDef {
        name: "i".into(),
        unique: false,
    }];

    let (_server, c) = start().await;
    c.create_keyspace("k", &index).await.unwrap();
    check(&c, "k", "k", DEFAULT_MAX_KEY_BYTES).await;

    // As long as the format holds, over two groups; then lower, on the
    // same data.
    let mut cfg = Config {
        groups: 2,
        max_key_bytes: MAX_KEY_BYTES,
        ..single_node_config()
    };
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("a", &index).await.unwrap();
    c.create_keyspace("b", &index).await.unwrap();
    check(&c, "a", "b", MAX_KEY_BYTES).await;
    server.stop().await;
    cfg.max_key_bytes = 100;
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let (long, one) = (key(MAX_KEY_BYTES), tuple![1u64]);
    assert!(c.get("a", &long).await.unwrap().is_some());
    c.write(&WriteOp::RemoveKeys {
        keyspace: "a".into(),
        pk: one.clone(),
        keys: vec![IndexKey::new("i", long.clone())],
        cond: None,
    })
    .await
    .unwrap();
    assert!(c.get("a", &one).await.unwrap().unwrap().keys.is_empty());
    // A new index entry would repeat the long primary key.
    let r = c
        .write(&WriteOp::AddKeys {
            keyspace: "a".into(),
            pk: long.clone(),
            keys: vec![IndexKey::new("i", tuple![1u64])],
            cond: None,
        })
        .await;
    assert_eq!(r, Err(refused.clone()));
    c.write(&WriteOp::SetTtl {
        keyspace: "a".into(),
        pk: long.clone(),
        ttl_ms: Some(3_600_000),
        cond: None,
    })
    .await
    .unwrap();
    let r = c.get("a", &long).await.unwrap().unwrap();
    assert!(r.expires_at_ms.is_some());
    c.write(&WriteOp::Delete {
        keyspace: "a".into(),
        pk: long.clone(),
        cond: None,
    })
    .await
    .unwrap();
    assert!(c.get("a", &long).await.unwrap().is_none());
    let long = tuple!["n", "k".repeat(MAX_KEY_BYTES - 5)];
    assert!(c.get("a", &long).await.unwrap().is_some());
    let all = std::ops::Bound::Unbounded;
    c.delete_range("a", all.clone(), all).await.unwrap();
    assert!(c.get("a", &long).await.unwrap().is_none());
    check(&c, "a", "b", 100).await;
    server.stop().await;

    for bad in [0, MAX_KEY_BYTES + 1] {
        cfg.max_key_bytes = bad;
        assert!(Server::start(cfg.clone()).await.is_err(), "{bad}");
    }
}

/// A node with a lower limit holds what the others accepted, whether it
/// comes as it is written or while catching up: only requests are checked.
// spec: R-DATA-8, R-CONS-3
#[tokio::test(flavor = "multi_thread")]
async fn nodes_that_differ_in_the_value_limit_agree_on_the_data() {
    const LARGE: usize = 16 << 20;
    use zeta_proto::{self as wire, pb};
    let (peers, data) = three_peers();
    let cfg = |id, max_value_bytes| Config {
        max_value_bytes,
        max_key_bytes: if max_value_bytes < LARGE {
            100
        } else {
            1 << 10
        },
        // Large entries hold up heartbeats.
        tick: Duration::from_millis(100),
        ..node_config(id, &peers, &data)
    };
    let starts = (1..=3).map(|id| (id, cfg(id, LARGE))).collect();
    let mut nodes = start_nodes(starts).await;
    let leader = wait_for_settled_leader(&nodes).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let put = |pk: u64, byte: u8, cond: Option<Condition>| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![pk],
        value: vec![byte; LARGE],
        keys: None,
        cond,
        ttl_ms: None,
    };
    let low = leader % 3 + 1;
    nodes.remove(&low).unwrap().stop().await;
    c.write(&put(1, 1, None)).await.unwrap();
    nodes.insert(low, start_again(|| cfg(low, 1 << 10)).await);
    c.write(&put(2, 1, None)).await.unwrap();
    // It must find that the condition holds, as the leader did.
    let is = Condition::ValueIs(vec![1; LARGE]);
    c.write(&put(1, 2, Some(is))).await.unwrap();
    let at = c.session_ts();
    for (pk, byte) in [(1u64, 2u8), (2, 1)] {
        let op = pb::request::Op::Get(pb::GetRequest {
            keyspace: "k".into(),
            pk: Some(wire::tuple_to_pb(&tuple![pk])),
        });
        let addr = peers[&low].parse().unwrap();
        let mode = pb::read_mode::Mode::Session(at);
        let r = read_retrying(addr, mode, op, true).await;
        let Some(pb::response::Result::Get(r)) = r.result else {
            panic!("{:?}", r.result);
        };
        let value = r.record.unwrap().value;
        assert!(value.len() == LARGE && value.iter().all(|b| *b == byte));
    }
    assert_eq!(nodes[&low].leader_of(FIRST), leader, "a follower answered");
    // Nor does it refuse what the leader may take: it names the leader.
    let to_leader = Error::NotLeader {
        leader: Some(peers[&leader].clone()),
    };
    let large = WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![3u64],
        value: vec![1; 2 << 10],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let single = wire::write_op_to_pb(&large);
    let request = pb::Request {
        op: Some(single.clone()),
        ..Default::default()
    };
    let batch = pb::request::Op::Batch(pb::BatchRequest {
        ops: vec![request.clone(), request],
    });
    let txn = pb::request::Op::Txn(wire::txn_to_pb(&Txn {
        conditions: vec![],
        ops: vec![large],
    }));
    let long_key = wire::write_op_to_pb(&WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple!["k".repeat(200)],
        value: vec![],
        keys: None,
        cond: None,
        ttl_ms: None,
    });
    for op in [single, batch, txn, long_key] {
        let mut s = tokio::net::TcpStream::connect(&peers[&low]).await.unwrap();
        let r = raw_call_flags(&mut s, None, op, true).await;
        let Some(pb::response::Result::Error(e)) = r.result else {
            panic!("{:?}", r.result);
        };
        assert_eq!(wire::error_from_pb(e), to_leader);
    }
    // Clients go by what each node says it leads.
    for id in [leader, low] {
        let op = pb::request::Op::Topology(pb::TopologyRequest::default());
        let r = raw_call(peers[&id].parse().unwrap(), None, op).await;
        let Some(pb::response::Result::Topology(t)) = r.result else {
            panic!("{:?}", r.result);
        };
        assert_eq!(t.leads.len(), t.groups as usize);
        assert_eq!(t.leads[FIRST as usize], id == leader);
    }
    for (_, n) in nodes {
        n.stop().await;
    }
}

/// A node passes a large request on to a leader with a lower limit, which
/// refuses it like any: their connection, which other requests share,
/// stays open.
// spec: R-DATA-8, R-WIRE-1, R-WIRE-2
#[tokio::test(flavor = "multi_thread")]
async fn a_forwarded_request_may_be_over_the_leaders_limit() {
    use zeta_proto::{self as wire, pb};
    let (peers, data) = three_peers();
    let starts = (1..=3)
        .map(|id| (id, node_config(id, &peers, &data)))
        .collect();
    let mut nodes = start_nodes(starts).await;
    let leader = wait_for_leader(&nodes).await;
    let c = Client::connect(peers[&leader].parse().unwrap())
        .await
        .unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    // Not node 2: once it is back, the group's leadership returns to it
    // (R-PART-3), and it would take the large value itself.
    let high = if leader == 3 { 1 } else { 3 };
    nodes.remove(&high).unwrap().stop().await;
    let cfg = || Config {
        max_value_bytes: 16 << 20,
        ..node_config(high, &peers, &data)
    };
    nodes.insert(high, start_again(cfg).await);
    let put = |len| {
        wire::write_op_to_pb(&WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![1u64],
            value: vec![1; len],
            keys: None,
            cond: None,
            ttl_ms: None,
        })
    };
    let addr = peers[&high].parse().unwrap();
    let small = raw_call_retrying(addr, None, put(1)).await;
    assert!(
        matches!(small.result, Some(pb::response::Result::Write(_))),
        "{:?}",
        small.result
    );
    let large = raw_call_retrying(addr, None, put(16 << 20)).await;
    let Some(pb::response::Result::Error(e)) = large.result else {
        panic!("{:?}", large.result);
    };
    assert_eq!(
        wire::error_from_pb(e),
        Error::LimitExceeded("value size"),
        "answered by the leader"
    );
    // A client that goes to the leader goes by the leader's limit, not by
    // what another node would take.
    let seeds: Vec<String> = [high, leader].iter().map(|id| peers[id].clone()).collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    let start = std::time::Instant::now();
    let op = WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![2u64],
        value: vec![1; 16 << 20],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    assert_eq!(
        c.write(&op).await,
        Err(Error::LimitExceeded("request size"))
    );
    assert!(start.elapsed() < Duration::from_secs(2), "without retries");
    for (_, n) in nodes {
        n.stop().await;
    }
}

/// A client learns the largest request a node takes, and learns it again
/// when it has changed: a larger one goes through once it may, and one
/// that no longer may fails at once instead of at its deadline, and alone.
// spec: R-DATA-8, R-WIRE-1, R-API-5
#[tokio::test(flavor = "multi_thread")]
async fn clients_follow_a_change_of_the_request_size() {
    const LARGE: usize = 16 << 20;
    let port = free_port();
    let data = temp_path();
    let cfg = |max_value_bytes| Config {
        listen: format!("127.0.0.1:{port}").parse().unwrap(),
        data: data.clone(),
        max_value_bytes,
        ..single_node_config()
    };
    let put = |len| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![1u64],
        value: vec![1; len],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let server = Server::start(cfg(1 << 20)).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let refused = Err(Error::LimitExceeded("request size"));
    assert_eq!(c.write(&put(LARGE)).await, refused);
    server.stop().await;
    let server = start_again(|| cfg(LARGE)).await;
    c.write(&put(LARGE)).await.unwrap();
    server.stop().await;
    let server = start_again(|| cfg(1 << 20)).await;
    let start = std::time::Instant::now();
    assert_eq!(c.write(&put(LARGE)).await, refused);
    let r = c.batch(&[put(1), put(LARGE), put(2), put(3)]).await;
    assert!(r[0].is_ok() && r[2].is_ok() && r[3].is_ok(), "{r:?}");
    assert_eq!(r[1], refused);
    assert!(start.elapsed() < Duration::from_secs(3));
    server.stop().await;
}

/// The longest value there can be goes in, is compared, and is there after
/// a restart. Needs about 15 GB of memory and 6 GB of disk, so it runs only
/// when asked for.
// spec: R-DATA-8, R-API-1
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs about 15 GB of memory"]
async fn the_longest_value_possible_can_be_used() {
    use zeta_core::limits::MAX_VALUE_BYTES;
    let cfg = Config {
        max_value_bytes: MAX_VALUE_BYTES,
        ..single_node_config()
    };
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let c = c.with_timeout(Duration::from_secs(120));
    c.create_keyspace("k", &[]).await.unwrap();
    let put = |byte: u8, cond| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![1u64],
        value: vec![byte; MAX_VALUE_BYTES],
        keys: None,
        cond,
        ttl_ms: None,
    };
    c.write(&put(1, None)).await.unwrap();
    let is = Condition::ValueIs(vec![1; MAX_VALUE_BYTES]);
    c.write(&put(2, Some(is))).await.unwrap();
    server.stop().await;
    let server = Server::start(cfg.clone()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let c = c.with_timeout(Duration::from_secs(120));
    let r = c.get("k", &tuple![1u64]).await.unwrap().unwrap();
    assert!(r.value.len() == MAX_VALUE_BYTES && r.value.iter().all(|b| *b == 2));
    server.stop().await;
    std::fs::remove_dir_all(&cfg.data).unwrap();
}

/// A connection that breaks the framing, or sends what its state does not
/// allow, is closed without an answer; the server goes on serving others.
// spec: R-WIRE-1
#[tokio::test(flavor = "multi_thread")]
async fn malformed_frames_close_the_connection() {
    use zeta_proto::ipb::{self, node_frame::Body};
    let (server, c) = start().await;
    let connect = || async { tokio::net::TcpStream::connect(server.addr).await.unwrap() };
    // A request longer than the limit, refused from its length.
    let mut too_long = vec![zeta_proto::FRAME_TAG];
    let mut n = (zeta_proto::DEFAULT_REQUEST_BYTES + 1) as u64;
    while n >= 0x80 {
        too_long.push((n as u8) | 0x80);
        n >>= 7;
    }
    too_long.extend([n as u8, 0x0A]);
    assert!(closes_after(&mut connect().await, &too_long).await);
    // A length longer than a u64 varint.
    let mut overlong = vec![zeta_proto::FRAME_TAG];
    overlong.extend([0x80; 10]);
    overlong.push(0);
    assert!(closes_after(&mut connect().await, &overlong).await);
    // Not a frame's tag.
    assert!(closes_after(&mut connect().await, &[0x0B, 1, 0]).await);
    // A frame that does not decode: a request field holding a bad varint.
    let garbage = [zeta_proto::FRAME_TAG, 4, 0x0A, 2, 0x08, 0xff];
    assert!(closes_after(&mut connect().await, &garbage).await);
    // A replica message before any hello.
    let replica = node_frame(Body::Replica(ipb::ReplicaMessage {
        group: 0,
        hlc: 1,
        kind: Some(ipb::replica_message::Kind::Raft(bytes::Bytes::new())),
    }));
    assert!(closes_after(&mut connect().await, &replica).await);
    // One for a group that no cluster has.
    let hello = node_frame(Body::Hello(ipb::PeerHello {}));
    let replica = node_frame(Body::Replica(ipb::ReplicaMessage {
        group: 1 << 16,
        hlc: 1,
        kind: Some(ipb::replica_message::Kind::Raft(bytes::Bytes::new())),
    }));
    let frames = [hello, replica].concat();
    assert!(closes_after(&mut connect().await, &frames).await);
    // The server still serves.
    c.create_keyspace("k", &[]).await.unwrap();
}

/// A node refuses client requests past its limit at once, whatever path
/// would serve them: here strong reads under a lease, which never reach
/// the replica thread's queue and once queued without bound as latency.
// spec: R-LAT-2
#[tokio::test(flavor = "multi_thread")]
async fn requests_past_the_node_limit_are_refused_at_once() {
    logged();
    let server = Server::start(Config {
        input_queue: 4,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    c.put("k", tuple![1u64], b"v".to_vec()).await.unwrap();
    let mut tasks = Vec::new();
    for _ in 0..2000 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            let t0 = std::time::Instant::now();
            (c.get("k", &tuple![1u64]).await, t0.elapsed())
        }));
    }
    let (mut served, mut refused) = (0, 0);
    for t in tasks {
        match t.await.unwrap() {
            (Ok(Some(r)), _) => {
                assert_eq!(r.value, b"v");
                served += 1;
            }
            (Err(Error::Overloaded { retry_after_ms }), took) => {
                // A full queue gives no hint.
                assert_eq!(retry_after_ms, None);
                assert!(took < Duration::from_secs(2), "refused after {took:?}");
                refused += 1;
            }
            (other, _) => panic!("unexpected {other:?}"),
        }
    }
    assert!(served > 0, "nothing served");
    assert!(refused > 0, "nothing refused past a limit of 4");
    // The metrics say how many, and why (R-OBS-1).
    let (_, page) = admin_get(server.admin_addr.unwrap(), "/metrics").await;
    let counted = metric(&page, "zeta_refused_total{reason=\"requests\"}");
    // So does the status page, and the log, but not once for each (R-OBS-2).
    let (_, status) = admin_get(server.admin_addr.unwrap(), "/status").await;
    assert!(
        status.contains(&format!("{counted} by requests")),
        "{status}"
    );
    let logs = String::from_utf8(logged().lock().unwrap().clone()).unwrap();
    let lines = logs.lines().filter(|l| l.contains("refusing requests"));
    let lines = lines
        .filter(|l| l.contains("\"reason\":\"requests\""))
        .count();
    assert!(
        (1..=5).contains(&lines),
        "{lines} lines for {counted} refusals"
    );
    assert!(counted >= refused, "{counted} of {refused}");
    assert_eq!(metric(&page, "zeta_max_requests"), 4);
    assert_eq!(metric(&page, "zeta_refused_total{reason=\"queue\"}"), 0);
    // Every refused and served request gave its place back: one at a
    // time, the node serves again.
    for _ in 0..20 {
        assert!(c.get("k", &tuple![1u64]).await.unwrap().is_some());
    }
}

/// Past its limit of client connections, a node answers a new one's first
/// request `Overloaded` and closes it; a connection that ends makes room.
// spec: R-LAT-2
#[tokio::test(flavor = "multi_thread")]
async fn connections_past_the_limit_are_refused() {
    use zeta_proto::pb;
    let server = Server::start(Config {
        max_client_conns: 2,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let ask = || pb::request::Op::Topology(pb::TopologyRequest::default());
    let connect = || tokio::net::TcpStream::connect(server.addr);
    let mut open = Vec::new();
    for _ in 0..2 {
        let mut s = connect().await.unwrap();
        let r = raw_call_on(&mut s, None, ask()).await;
        assert!(matches!(r.result, Some(pb::response::Result::Topology(_))));
        open.push(s);
    }
    let mut s = connect().await.unwrap();
    let r = raw_call_on(&mut s, None, ask()).await;
    let Some(pb::response::Result::Error(e)) = r.result else {
        panic!("served past the limit: {r:?}");
    };
    let e = zeta_proto::error_from_pb(e);
    assert!(matches!(e, Error::Overloaded { .. }), "{e:?}");
    let (_, page) = admin_get(server.admin_addr.unwrap(), "/metrics").await;
    for (series, n) in [
        ("zeta_refused_total{reason=\"connections\"}", 1),
        ("zeta_client_connections", 2),
        ("zeta_client_max_connections", 2),
    ] {
        assert_eq!(metric(&page, series), n, "{series}");
    }
    // Those within the limit are still served.
    raw_call_on(&mut open[0], None, ask()).await;
    drop(open.pop());
    for _ in 0..500 {
        let mut s = connect().await.unwrap();
        let r = raw_call_on(&mut s, None, ask()).await;
        if matches!(r.result, Some(pb::response::Result::Topology(_))) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("a closed connection gave no room");
}

/// The connection limit is for clients: a node whose clients have used it
/// up still takes what other nodes forward to it.
// spec: R-LAT-2, R-WIRE-2
#[tokio::test(flavor = "multi_thread")]
async fn peers_are_served_past_the_client_connection_limit() {
    use zeta_proto::pb;
    let (peers, data) = three_peers();
    let starts = (1..=3)
        .map(|id| {
            let cfg = Config {
                max_client_conns: 1,
                admin: Some("127.0.0.1:0".parse().unwrap()),
                ..node_config(id, &peers, &data)
            };
            (id, cfg)
        })
        .collect();
    let mut nodes = start_nodes(starts).await;
    // Schema changes go to the meta group.
    let leader = wait_for_leader_of(&nodes, zeta_core::layout::META_GROUP).await;
    let mut held = tokio::net::TcpStream::connect(nodes[&leader].addr)
        .await
        .unwrap();
    let ask = || pb::request::Op::Topology(pb::TopologyRequest::default());
    raw_call_on(&mut held, None, ask()).await;
    let follower = *nodes.keys().find(|id| **id != leader).unwrap();
    let mut s = tokio::net::TcpStream::connect(nodes[&follower].addr)
        .await
        .unwrap();
    let mut forwarded = false;
    for _ in 0..500 {
        let create = pb::request::Op::CreateKeyspace(pb::CreateKeyspaceRequest {
            name: "k".into(),
            ..Default::default()
        });
        let r = raw_call_on(&mut s, None, create).await;
        let Some(pb::response::Result::Error(e)) = r.result else {
            forwarded = true;
            break;
        };
        // Until this node hears from the leader, it has nowhere to forward
        // to.
        let e = zeta_proto::error_from_pb(e);
        assert!(matches!(e, Error::NotLeader { .. }), "{e:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(forwarded, "the request was never forwarded");

    // The metrics tell links to nodes from those to clients, and say which
    // node is out of reach (R-OBS-1).
    let admin = nodes[&follower].admin_addr.unwrap();
    let (_, page) = admin_get(admin, "/metrics").await;
    for series in [
        "zeta_forwarded_requests_total",
        "zeta_network_sent_bytes_total{link=\"nodes\"}",
        "zeta_network_received_bytes_total{link=\"nodes\"}",
        "zeta_network_sent_bytes_total{link=\"clients\"}",
        "zeta_network_received_bytes_total{link=\"clients\"}",
    ] {
        assert!(metric(&page, series) > 0, "{series}");
    }
    let to_leader = format!("zeta_peer_connected{{peer=\"{leader}\"}}");
    // Its own link to the leader may still wait to be dialed again: the nodes
    // did not all listen when it first was.
    let mut up = false;
    for _ in 0..500 {
        let (_, page) = admin_get(admin, "/metrics").await;
        up = metric(&page, &to_leader) == 1;
        if up {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(up, "never connected to the leader");
    nodes.remove(&leader).unwrap().kill();
    for _ in 0..500 {
        let (_, page) = admin_get(admin, "/metrics").await;
        let dropped = "zeta_peer_messages_dropped_total{reason=\"unreachable\"}";
        if metric(&page, &to_leader) == 0 && metric(&page, dropped) > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the lost node still counts as connected");
}

/// A batch sent to a node that cannot lead any of it is redirected as a
/// single write is, so that the client asks another node instead of the
/// same one until its deadline.
// spec: R-API-5, R-API-8
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_is_redirected_as_one_write_is() {
    use zeta_proto::pb;
    let (peers, data) = three_peers();
    let starts = (1..=3)
        .map(|id| (id, node_config(id, &peers, &data)))
        .collect();
    let mut nodes = start_nodes(starts).await;
    let leader = wait_for_leader(&nodes).await;
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    // Cut off, the leader steps down and knows no other.
    for id in 1..=3 {
        if id != leader {
            nodes.remove(&id).unwrap().kill();
        }
    }
    let mut s = tokio::net::TcpStream::connect(nodes[&leader].addr)
        .await
        .unwrap();
    let write = |i: u64| pb::Request {
        op: Some(zeta_proto::write_op_to_pb(&WriteOp::Delete {
            keyspace: "k".into(),
            pk: tuple![i],
            cond: None,
        })),
        ..Default::default()
    };
    for _ in 0..200 {
        let batch = pb::request::Op::Batch(pb::BatchRequest {
            ops: vec![write(1), write(2)],
        });
        let r = raw_call_flags(&mut s, None, batch, true).await;
        if let Some(pb::response::Result::Error(e)) = r.result
            && matches!(zeta_proto::error_from_pb(e), Error::NotLeader { .. })
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the batch was never redirected");
}

/// The log lines of every server this process runs, as `main` writes them.
fn logged() -> &'static std::sync::Mutex<Vec<u8>> {
    static LINES: std::sync::Mutex<Vec<u8>> = std::sync::Mutex::new(Vec::new());
    static SET: std::sync::Once = std::sync::Once::new();
    struct To;
    impl std::io::Write for To {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            LINES.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    SET.call_once(|| {
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(|| To)
            .init();
    });
    &LINES
}

/// A slow request can be explained from the logs alone: the node it was
/// sent to and the one that ran it each say where its time went, under the
/// trace id its client gave it. Here it waits for a majority. The
/// time a node spent is told to other nodes only.
// spec: R-OBS-5
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_request_is_explained_on_every_node_it_ran_on() {
    use zeta_proto::pb;
    logged();
    let (peers, data) = three_peers();
    // Every way from one node to another is a link of its own.
    let mut links = BTreeMap::<u64, Vec<_>>::new();
    let mut starts = Vec::new();
    for from in 1..=3 {
        let mut seen = peers.clone();
        for (_, addr) in seen.iter_mut().filter(|(to, _)| **to != from) {
            let (link, cut) = breakable_link(addr.clone()).await;
            *addr = link;
            links.entry(from).or_default().push(cut);
        }
        let cfg = Config {
            // No election while a request waits.
            tick: Duration::from_millis(100),
            ..node_config(from, &seen, &data)
        };
        starts.push((from, cfg));
    }
    let seen: BTreeMap<u64, _> = starts
        .iter()
        .map(|(id, c)| (*id, c.peers.clone()))
        .collect();
    let nodes = start_nodes(starts).await;
    let c = Client::connect(nodes[&1].addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let group = placed(nodes[&1].addr, "k").await;
    assert_eq!(group, FIRST);
    // One that moved would leave the request on a single node.
    let leader = wait_for_settled_leader(&nodes).await;
    let put = |value: Vec<u8>| WriteOp::Put {
        keyspace: "k".into(),
        pk: tuple![1u64],
        value,
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    // Its followers send to the leader, and hear nothing from it.
    let cut = |all: bool| {
        for link in &links[&leader] {
            link.send_replace(all);
        }
    };

    // Each node logs one slow request a second. Tries further apart than that
    // are logged by both, whatever each logged before; closer together, the
    // two could take turns for ever.
    let lines = |trace: &str| -> Vec<String> {
        let all = String::from_utf8(logged().lock().unwrap().clone()).unwrap();
        all.lines()
            .filter(|l| l.contains(trace))
            .map(String::from)
            .collect()
    };
    let follower = *nodes.keys().find(|id| **id != leader).unwrap();
    let mut s = tokio::net::TcpStream::connect(nodes[&follower].addr)
        .await
        .unwrap();
    let (mut n, mut found) = (0u8, Vec::<String>::new());
    // On a busy machine, the deadline may pass before the write is proposed.
    while found.len() < 2 || !found.iter().all(|l| l.contains("commit ")) {
        assert!(n < 10, "{found:?}");
        n += 1;
        let req = pb::Request {
            timeout_ms: 150,
            trace: [vec![n; 24], vec![0]].concat().into(),
            op: Some(zeta_proto::write_op_to_pb(&put(vec![2]))),
            ..Default::default()
        };
        cut(true);
        let r = raw_request(&mut s, &req, false).await;
        cut(false);
        assert!(r.timing.is_none(), "{r:?}");
        // A node logs a request after it has answered it.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        found = lines(&format!("\"trace\":\"{}\"", format!("{n:02x}").repeat(16)));
    }
    let (sent, ran): (Vec<_>, Vec<_>) = found.iter().partition(|l| l.contains("\"sent_to\""));
    let field = |l: &str, name: &str| -> String {
        let (_, after) = l.split_once(&format!("\"{name}\":\"")).expect(name);
        after.split('"').next().unwrap().to_string()
    };
    let (sent, ran) = (sent[0], ran[0]);
    for l in [sent, ran] {
        assert_eq!(
            (field(l, "op"), field(l, "keyspace")),
            ("put".into(), "k".into())
        );
        assert!(l.contains(&format!("\"group\":{group},")), "{l}");
        assert!(!field(l, "error").is_empty(), "{l}");
    }
    assert_eq!(field(sent, "sent_to"), seen[&follower][&leader]);
    assert!(field(ran, "stages").contains("commit "), "{ran}");
    assert!(field(sent, "there").contains("commit "), "{sent}");
    // What the other node spent is not this one's.
    assert!(!field(sent, "stages").contains("commit "), "{sent}");

    // The client library sends an id too. Its first write also opens a
    // session, which is not to take part of the time. Should that be slow, it
    // is the one logged in its second.
    let other = WriteOp::Delete {
        keyspace: "k".into(),
        pk: tuple![2u64],
        cond: None,
    };
    c.write(&other).await.unwrap();
    let c = c.with_timeout(Duration::from_millis(150));
    let (mut n, mut found) = (0u8, Vec::<String>::new());
    while !found.iter().any(|l| l.contains("commit ")) {
        assert!(n < 10, "{found:?}");
        n += 1;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let trace = zeta_client::TraceContext {
            trace_id: [0xa0 + n; 16],
            ..Default::default()
        };
        cut(true);
        let r = c.with_trace(trace).write(&put(vec![3])).await;
        cut(false);
        assert!(r.is_err(), "{r:?}");
        // The node may log it a little later.
        tokio::time::sleep(Duration::from_millis(200)).await;
        found = lines(&format!("{:02x}", 0xa0 + n).repeat(16));
    }
}

/// A collector for traces, at an address of its own: the spans it was sent.
/// It refuses them while `refuse` is set, and never answers while `hang` is.
struct Collector {
    addr: std::net::SocketAddr,
    spans: Arc<std::sync::Mutex<Vec<opentelemetry_proto::tonic::trace::v1::Span>>>,
    refuse: Arc<std::sync::atomic::AtomicBool>,
    hang: Arc<std::sync::atomic::AtomicBool>,
}

impl Collector {
    async fn start() -> Collector {
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use prost::Message;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let c = Collector {
            addr: listener.local_addr().unwrap(),
            spans: Arc::default(),
            refuse: Arc::default(),
            hang: Arc::default(),
        };
        let (spans, refuse, hang) = (c.spans.clone(), c.refuse.clone(), c.hang.clone());
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                let (spans, refuse, hang) = (spans.clone(), refuse.clone(), hang.clone());
                tokio::spawn(async move {
                    let mut s = BufReader::new(s);
                    loop {
                        let (mut first, mut length) = (String::new(), 0);
                        if s.read_line(&mut first).await.unwrap_or(0) == 0 {
                            return;
                        }
                        assert!(first.starts_with("POST /v1/traces "), "{first}");
                        loop {
                            let mut l = String::new();
                            s.read_line(&mut l).await.unwrap();
                            let l = l.trim().to_ascii_lowercase();
                            if l.is_empty() {
                                break;
                            }
                            if let Some(n) = l.strip_prefix("content-length:") {
                                length = n.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0; length];
                        s.read_exact(&mut body).await.unwrap();
                        if hang.load(Ordering::Relaxed) {
                            std::future::pending::<()>().await;
                        }
                        let status = if refuse.load(Ordering::Relaxed) {
                            "503 Service Unavailable"
                        } else {
                            let sent = ExportTraceServiceRequest::decode(&body[..]).unwrap();
                            let new = sent.resource_spans.into_iter().flat_map(|r| r.scope_spans);
                            spans.lock().unwrap().extend(new.flat_map(|s| s.spans));
                            "200 OK"
                        };
                        let answer = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
                        s.write_all(answer.as_bytes()).await.unwrap();
                    }
                });
            }
        });
        c
    }

    fn url(&self) -> Option<String> {
        Some(format!("http://{}", self.addr))
    }

    /// The spans of a trace.
    fn of(&self, trace: [u8; 16]) -> Vec<opentelemetry_proto::tonic::trace::v1::Span> {
        let all = self.spans.lock().unwrap();
        all.iter()
            .filter(|s| s.trace_id == trace)
            .cloned()
            .collect()
    }
}

/// A request shows up in the application's own trace, with where its time
/// went on every node it ran on, though only the node it was sent to exports
/// it. One the application does not record is not exported.
// spec: R-OBS-6
#[tokio::test(flavor = "multi_thread")]
async fn a_request_is_part_of_the_applications_trace() {
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    use zeta_proto::pb;
    let collector = Collector::start().await;
    let (peers, data) = three_peers();
    let config = |id| Config {
        trace_collector: collector.url(),
        ..node_config(id, &peers, &data)
    };
    let mut nodes = start_nodes((1..=3).map(|id| (id, config(id))).collect()).await;
    let c = Client::connect(nodes[&1].addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let group = placed(nodes[&1].addr, "k").await;
    let leader = wait_for_leader_of(&nodes, group).await;
    let follower = *nodes.keys().find(|id| **id != leader).unwrap();
    let put = |trace: u8, sampled: u8| pb::Request {
        timeout_ms: 5_000,
        trace: [vec![trace; 24], vec![sampled]].concat().into(),
        op: Some(zeta_proto::write_op_to_pb(&WriteOp::Put {
            keyspace: "k".into(),
            pk: tuple![1u64],
            value: vec![1],
            keys: None,
            cond: None,
            ttl_ms: None,
        })),
        ..Default::default()
    };
    let mut s = tokio::net::TcpStream::connect(nodes[&follower].addr)
        .await
        .unwrap();
    let wrote = |r: &pb::Response| matches!(r.result, Some(pb::response::Result::Write(_)));
    // Until this node hears from the leader, it has nowhere to forward to.
    for n in 0.. {
        let r = raw_request(&mut s, &put(2, 0), false).await;
        if wrote(&r) {
            break;
        }
        assert!(n < 500, "{r:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let r = raw_request(&mut s, &put(1, 1), false).await;
    assert!(wrote(&r), "{r:?}");
    // A node that stops sends what it has first.
    nodes.remove(&follower).unwrap().stop().await;
    let spans = collector.of([1; 16]);
    let find = |name: &str| {
        let mut found = spans.iter().filter(|s| s.name == name);
        let one = found.next().unwrap_or_else(|| panic!("no {name}"));
        assert!(found.next().is_none(), "{name} comes twice");
        one
    };
    let number = |s: &opentelemetry_proto::tonic::trace::v1::Span, key: &str| {
        let a = s.attributes.iter().find(|a| a.key == key);
        match a.and_then(|a| a.value.clone()).and_then(|v| v.value) {
            Some(Value::IntValue(n)) => n as u64,
            v => panic!("{key}: {v:?}"),
        }
    };
    let (root, forward, run) = (find("put k"), find("forward"), find("run"));
    assert_eq!(root.parent_span_id, [1; 8]);
    assert_eq!(number(root, "zeta.node"), follower);
    assert_eq!(number(root, "zeta.group"), u64::from(group));
    assert_eq!(number(run, "zeta.node"), leader);
    for (outer, inner) in [(root, forward), (forward, run), (run, find("commit"))] {
        assert_eq!(inner.parent_span_id, outer.span_id, "{spans:?}");
        assert!(outer.start_time_unix_nano <= inner.start_time_unix_nano);
        assert!(outer.end_time_unix_nano + 1_000_000 >= inner.end_time_unix_nano);
    }
    assert!(collector.of([2; 16]).is_empty(), "not recorded");
}

/// Of requests that are part of no trace a few are exported, however many
/// there are, and every slow one, up to a limit. Here a batch shows what each of
/// its writes did, and a keyspace's name is not taken for one if it is too long.
// spec: R-OBS-6
#[tokio::test(flavor = "multi_thread")]
async fn a_few_other_requests_are_exported() {
    let collector = Collector::start().await;
    let server = Server::start(Config {
        trace_collector: collector.url(),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let start = std::time::Instant::now();
    // Longer than the second whose share went to what came before.
    for n in 0..25 {
        write_range(&c, n * 20, n * 20 + 20).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let seconds = start.elapsed().as_secs() as usize + 2;
    let traced = c.with_trace(zeta_client::TraceContext {
        trace_id: [4; 16],
        span_id: [4; 8],
        sampled: true,
    });
    let ops: Vec<_> = (0..10)
        .map(|n| WriteOp::Delete {
            keyspace: "k".into(),
            pk: tuple![n as u64],
            cond: None,
        })
        .collect();
    assert!(traced.batch(&ops).await.iter().all(Result::is_ok));
    let long = "k".repeat(100_000);
    assert!(traced.get(&long, &tuple![1u64]).await.is_err());
    server.stop().await;

    let all = collector.spans.lock().unwrap().clone();
    let puts = all.iter().filter(|s| s.name == "put k").count();
    assert!((1..=5 * seconds).contains(&puts), "{puts} in {seconds} s");
    assert!(all.iter().all(|s| s.name.len() < 300));
    let batch = all.iter().find(|s| s.name.starts_with("batch"));
    let batch = batch.expect("the batch");
    let within = |parent: &[u8], name: &str| {
        let of_it = |s: &&opentelemetry_proto::tonic::trace::v1::Span| {
            s.parent_span_id == parent && s.name == name
        };
        all.iter().filter(of_it).cloned().collect::<Vec<_>>()
    };
    let writes = within(&batch.span_id, "delete");
    assert_eq!(writes.len(), 10);
    for w in &writes {
        assert_eq!(within(&w.span_id, "commit").len(), 1);
    }
}

/// A collector that takes requests and never answers costs traces, which
/// are counted, and no time: neither for requests nor to stop.
// spec: R-OBS-6
#[tokio::test(flavor = "multi_thread")]
async fn a_hanging_collector_holds_up_nothing() {
    let collector = Collector::start().await;
    collector.hang.store(true, Ordering::Relaxed);
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        trace_collector: collector.url(),
        ..single_node_config()
    })
    .await
    .unwrap();
    let admin = server.admin_addr.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let traced = c.with_trace(zeta_client::TraceContext {
        trace_id: [5; 16],
        span_id: [5; 8],
        sampled: true,
    });
    let ops: Vec<_> = (0..200)
        .map(|n| WriteOp::Delete {
            keyspace: "k".into(),
            pk: tuple![n as u64],
            cond: None,
        })
        .collect();
    let dropped = "zeta_trace_spans_dropped_total{reason=\"queue_full\"}";
    let mut n = 0;
    while metric(&admin_get(admin, "/metrics").await.1, dropped) == 0 {
        assert!(n < 1_000, "nothing was dropped");
        n += 1;
        assert!(traced.batch(&ops).await.iter().all(Result::is_ok));
    }
    let start = std::time::Instant::now();
    server.stop().await;
    assert!(
        start.elapsed() < Duration::from_secs(8),
        "{:?}",
        start.elapsed()
    );
}

/// Requests do not notice a collector that takes nothing. What it did not
/// take is counted, and it is sent new traces once it works again.
// spec: R-OBS-6
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_collector_holds_up_nothing() {
    logged();
    let collector = Collector::start().await;
    collector.refuse.store(true, Ordering::Relaxed);
    let server = Server::start(Config {
        admin: Some("127.0.0.1:0".parse().unwrap()),
        trace_collector: collector.url(),
        ..single_node_config()
    })
    .await
    .unwrap();
    let admin = server.admin_addr.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let traced = c.with_trace(zeta_client::TraceContext {
        trace_id: [3; 16],
        span_id: [3; 8],
        sampled: true,
    });
    let wait = async |series: &str| {
        for _ in 0..500 {
            write_range(&traced, 0, 10).await;
            if metric(&admin_get(admin, "/metrics").await.1, series) > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{series} stayed at 0");
    };
    wait("zeta_trace_spans_dropped_total{reason=\"collector\"}").await;
    assert!(collector.of([3; 16]).is_empty());
    collector.refuse.store(false, Ordering::Relaxed);
    wait("zeta_trace_spans_exported_total").await;
    assert!(!collector.of([3; 16]).is_empty());
    let url = format!("\"collector\":\"http://{}/v1/traces\"", collector.addr);
    let all = String::from_utf8(logged().lock().unwrap().clone()).unwrap();
    for line in ["cannot send traces", "sending traces again"] {
        let of_it = |l: &&str| l.contains(&url) && l.contains(line);
        assert_eq!(all.lines().filter(of_it).count(), 1, "{line}");
    }
    server.stop().await;
}

/// An operator learns from the logs of the others that a node went away and
/// came back: a line for each, however often it is dialed in between. It is
/// a warning only once it lasts, as a node that restarts goes away too.
// spec: R-OBS-2
#[tokio::test(flavor = "multi_thread")]
async fn an_outage_of_a_node_is_logged_once() {
    logged();
    let (peers, data) = three_peers();
    let starts = (1..=3)
        .map(|id| (id, node_config(id, &peers, &data)))
        .collect();
    let mut nodes = start_nodes(starts).await;
    wait_for_leader(&nodes).await;
    let addr = format!("\"addr\":\"{}\"", peers[&3]);
    let lines = |what: &str| {
        let all = String::from_utf8(logged().lock().unwrap().clone()).unwrap();
        let of_it = |l: &&str| l.contains(&addr) && l.contains(what);
        all.lines().filter(of_it).count()
    };
    // Said by both of the others.
    let wait_for = async |what: &str, n: usize| {
        for _ in 0..1000 {
            if lines(what) >= n {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(lines(what), n, "{what}");
    };
    wait_for("connected to a node", 2).await;
    nodes.remove(&3).unwrap().kill();
    wait_for("lost the connection", 2).await;
    // Dialed about ten times.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(lines("lost the connection"), 2);
    assert_eq!(lines("cannot connect"), 0);
    let mut again = start_nodes(vec![(3, node_config(3, &peers, &data))]).await;
    nodes.append(&mut again);
    wait_for("connected to a node", 4).await;
    assert_eq!(lines("\"level\":\"WARN\""), 0);
    nodes.remove(&3).unwrap().kill();
    wait_for("cannot connect to a node", 2).await;
    assert_eq!(lines("\"level\":\"WARN\""), 2);
}

/// Transactions across groups slow down with storage as other writes do:
/// with memtables that fill faster than they are flushed, some wait.
// spec: R-LAT-4, R-TXN-6
#[tokio::test(flavor = "multi_thread")]
async fn cross_group_transactions_are_paced() {
    let names = three_keyspaces_in_three_groups();
    let server = Server::start(Config {
        groups: 3,
        db: DbOptions {
            memtable_bytes: 16 << 10,
            max_frozen: 1,
            ..DbOptions::default()
        },
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let admin = server.admin_addr.unwrap();
    // No other write runs, so any that was paced is one of these.
    const PACED: &str = "zeta_request_stage_duration_seconds_count{stage=\"pacing\"} ";
    for round in 0..100u64 {
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..32u64 {
            let c = c.clone();
            let put = |ks: &String| WriteOp::Put {
                keyspace: ks.clone(),
                pk: tuple![round, i],
                value: vec![1; 8 << 10],
                keys: None,
                cond: None,
                ttl_ms: None,
            };
            let t = Txn {
                conditions: vec![],
                ops: vec![put(&names[0]), put(&names[1])],
            };
            tasks.spawn(async move { c.txn(&t).await });
        }
        while let Some(r) = tasks.join_next().await {
            let r = r.unwrap();
            assert!(matches!(r, Ok(TxnOutcome::Committed(_))), "{r:?}");
        }
        let (_, m) = admin_get(admin, "/metrics").await;
        if m.contains(PACED) {
            return;
        }
    }
    panic!("no transaction was ever paced");
}

// spec: R-TXN-8, R-PART-6
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_across_groups_says_all_that_failed() {
    use zeta_core::{Condition, Target, Txn, TxnCondition, TxnPart};
    let names = three_keyspaces_in_three_groups();
    let server = Server::start(Config {
        groups: 3,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let mut versions = Vec::new();
    for ks in &names[..2] {
        c.create_keyspace(ks, &[]).await.unwrap();
        versions.push(c.put(ks, tuple![1u64], vec![1]).await.unwrap());
    }
    let absent = |ks: &str| TxnCondition {
        keyspace: ks.into(),
        target: Target::Pk(tuple![1u64]),
        cond: Condition::NotExists,
    };
    let put = |ks: &str, keys| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![2u64],
        value: vec![2],
        keys,
        cond: None,
        ttl_ms: None,
    };
    let failed = |i: usize| {
        let e = Error::ConditionFailed {
            current_version: Some(versions[i]),
        };
        (TxnPart::Condition(i), e)
    };
    // Something names a keyspace that is nowhere, or an index that is not
    // there: the conditions that do not hold are told all the same.
    let index = Some(vec![IndexKey::new("nowhere", tuple![1u64])]);
    for last in [put("nowhere", None), put(&names[1], index)] {
        let t = Txn {
            conditions: names[..2].iter().map(|ks| absent(ks)).collect(),
            ops: vec![put(&names[0], None), last],
        };
        let o = c.txn(&t).await.unwrap();
        assert_eq!(o, TxnOutcome::Aborted(vec![failed(0), failed(1)]));
        let t = Txn {
            conditions: Vec::new(),
            ..t
        };
        let o = c.txn(&t).await.unwrap();
        let TxnOutcome::Aborted(f) = o else {
            panic!("{o:?}");
        };
        assert!(
            matches!(
                f[..],
                [(
                    TxnPart::Op(1),
                    Error::KeyspaceNotFound(_) | Error::IndexNotFound(_)
                )]
            ),
            "{f:?}"
        );
        assert_eq!(c.get(&names[0], &tuple![2u64]).await.unwrap(), None);
    }
}

/// A group that has no room for its part of a transaction says so or loses it,
/// and is sent it again: a burst on a node with a tiny queue commits every
/// transaction.
// spec: R-TXN-6, R-LAT-2
#[tokio::test(flavor = "multi_thread")]
async fn parts_of_transactions_that_find_a_full_queue_are_sent_again() {
    let names = three_keyspaces_in_three_groups();
    let server = Server::start(Config {
        groups: 3,
        input_queue: 4,
        admin: Some("127.0.0.1:0".parse().unwrap()),
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Arc::new(Client::connect(server.addr).await.unwrap());
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..64u64 {
        let (c, a, b) = (c.clone(), names[0].clone(), names[1].clone());
        tasks.spawn(async move {
            let put = |ks: String| WriteOp::Put {
                keyspace: ks,
                pk: tuple![i],
                value: vec![1],
                keys: None,
                cond: None,
                ttl_ms: None,
            };
            let t = zeta_core::Txn {
                conditions: vec![],
                ops: vec![put(a), put(b)],
            };
            // The node refuses requests past its tiny limit before they
            // run (R-LAT-2): those are safe to send again.
            loop {
                match c.txn(&t).await {
                    Err(zeta_core::Error::Overloaded { .. }) => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    r => return r,
                }
            }
        });
    }
    while let Some(r) = tasks.join_next().await {
        let r = r.unwrap();
        assert!(
            matches!(r, Ok(zeta_core::TxnOutcome::Committed(_))),
            "{r:?}"
        );
    }
    for i in 0..64u64 {
        for ks in &names[..2] {
            assert!(c.get(ks, &tuple![i]).await.unwrap().is_some(), "{ks} {i}");
        }
    }
}

/// `raw_read`, sent again while the node asked has no leader to name: a
/// leader change under load is a redirect to retry (R-WIRE-2).
async fn read_retrying(
    addr: std::net::SocketAddr,
    mode: zeta_proto::pb::read_mode::Mode,
    op: zeta_proto::pb::request::Op,
    no_forward: bool,
) -> zeta_proto::pb::Response {
    use zeta_proto::pb;
    for _ in 0..200 {
        let r = raw_read(addr, mode, op.clone(), no_forward).await;
        match &r.result {
            Some(pb::response::Result::Error(e)) if e.code == pb::ErrorCode::NotLeader as i32 => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            _ => return r,
        }
    }
    panic!("no leader for 4 s");
}

/// What each follower of `group` serves for a read in `mode` that it must
/// not forward: sent again until it answers rather than redirecting, which
/// it does once it has resolved enough (R-CONS-3, R-CONS-5).
async fn follower_reads(
    nodes: &BTreeMap<u64, Server>,
    peers: &BTreeMap<u64, String>,
    group: u32,
    mode: zeta_proto::pb::read_mode::Mode,
    op: zeta_proto::pb::request::Op,
) -> Vec<Option<Vec<u8>>> {
    use zeta_proto::pb;
    let leader = nodes[&1].leader_of(group);
    let mut out = Vec::new();
    for id in peers.keys().filter(|id| **id != leader) {
        let addr = peers[id].parse::<std::net::SocketAddr>().unwrap();
        let mut served = None;
        for _ in 0..500 {
            let r = raw_read(addr, mode, op.clone(), true).await;
            if matches!(r.result, Some(pb::response::Result::Get(_))) {
                served = Some(got_value(&r));
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        out.push(served.unwrap_or_else(|| panic!("follower {id} never served the read")));
    }
    assert_eq!(out.len(), 2);
    out
}

/// Three nodes with four groups, the three keyspaces `ks0..ks2` in three
/// of them, and a cluster client.
async fn read_cluster() -> (
    BTreeMap<u64, Server>,
    BTreeMap<u64, String>,
    Vec<String>,
    Client,
) {
    read_cluster_with(zeta_core::DbOptions::default()).await
}

/// The same, whose databases have these options.
async fn read_cluster_with(
    db: zeta_core::DbOptions,
) -> (
    BTreeMap<u64, Server>,
    BTreeMap<u64, String>,
    Vec<String>,
    Client,
) {
    let data = temp_path();
    let peers: BTreeMap<u64, String> = (1..=3)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();
    let nodes = start_nodes(
        (1..=3)
            .map(|id| {
                let cfg = Config {
                    groups: 3,
                    admin: Some("127.0.0.1:0".parse().unwrap()),
                    db: db.clone(),
                    ..node_config(id, &peers, &data)
                };
                (id, cfg)
            })
            .collect(),
    )
    .await;
    // Every node knows every group's leader, so a redirect names one.
    // The preferred leaders are settled by then (R-PART-5).
    let mut settled = false;
    for _ in 0..1500 {
        let leaders = group_leaders(&nodes, 4).await;
        if (0..4).all(|r| {
            nodes
                .values()
                .all(|s| s.leader_of(r) == leaders[r as usize])
        }) {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(settled, "the nodes never agreed on the groups' leaders");
    let names = three_keyspaces_in_three_groups();
    let seeds: Vec<String> = peers.values().cloned().collect();
    let c = Client::connect_cluster(&seeds).await.unwrap();
    for ks in &names {
        c.create_keyspace(ks, &[]).await.unwrap();
    }
    (nodes, peers, names, c)
}

/// The value of a `get` response, or the error it came as.
fn got_value(r: &zeta_proto::pb::Response) -> Option<Vec<u8>> {
    use zeta_proto::pb;
    match &r.result {
        Some(pb::response::Result::Get(g)) => g.record.as_ref().map(|r| r.value.to_vec()),
        other => panic!("not a read: {other:?}"),
    }
}

fn get_op(ks: &str, pk: u64) -> zeta_proto::pb::request::Op {
    use zeta_proto::{self as wire, pb};
    pb::request::Op::Get(pb::GetRequest {
        keyspace: ks.into(),
        pk: Some(wire::tuple_to_pb(&tuple![pk])),
    })
}

/// A `session` read, from any replica, sees every write the session made,
/// including a transaction across two groups: both of its writes, whichever
/// node serves each. (A node's timestamp is not checked: a leader serving
/// the read as strong reports its last commit's.)
// spec: R-CONS-4, R-CONS-6, R-TXN-6
#[tokio::test(flavor = "multi_thread")]
async fn session_reads_see_a_cross_group_transaction() {
    use zeta_client::raw::ReadMode;
    use zeta_proto::pb;
    let (nodes, peers, names, c) = read_cluster().await;
    let addr = |id: u64| peers[&id].parse::<std::net::SocketAddr>().unwrap();
    let session = c.with_read_mode(ReadMode::Session);
    let put = |ks: &str, i: u64| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![1u64],
        value: i.to_be_bytes().to_vec(),
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let (mut last, mut written) = (0, 0);
    for i in 1..=40u64 {
        let t = zeta_core::Txn {
            conditions: vec![],
            ops: vec![put(&names[0], i), put(&names[1], i)],
        };
        let zeta_core::TxnOutcome::Committed(did) = c.txn(&t).await.unwrap() else {
            panic!("write {i} has no condition");
        };
        // The client's timestamp may already be later than the write: that
        // of an idle group is behind the clock, which the answer to creating a
        // keyspace went by.
        let ts = c.session_ts();
        for o in did {
            let zeta_core::WriteOutcome::Written { version } = o else {
                panic!("write {i}: {o:?}");
            };
            assert!(version > last, "write {i} is not after the last");
            assert!(ts >= version, "write {i}'s timestamp is reported");
            written = version;
        }
        last = written;
        let want = Some(i.to_be_bytes().to_vec());
        for ks in &names[..2] {
            let r = session.get(ks, &tuple![1u64]).await.unwrap();
            assert_eq!(r.map(|r| r.value), want, "{ks}, client, write {i}");
        }
        for id in 1..=3 {
            for ks in &names[..2] {
                let r = read_retrying(
                    addr(id),
                    pb::read_mode::Mode::Session(ts),
                    get_op(ks, 1),
                    false,
                )
                .await;
                assert_eq!(got_value(&r), want, "{ks}, node {id}, write {i}");
            }
        }
    }
    // Each follower, which must serve it itself, has the last write too.
    let want = Some(40u64.to_be_bytes().to_vec());
    for ks in &names[..2] {
        let group = placed(addr(1), ks).await;
        let got = follower_reads(
            &nodes,
            &peers,
            group,
            pb::read_mode::Mode::Session(last),
            get_op(ks, 1),
        )
        .await;
        assert!(got.iter().all(|g| *g == want), "{ks}: {got:?}");
    }
    for (_, n) in nodes {
        n.kill();
    }
}

/// A `bounded` read never returns data older than its bound: a write
/// acknowledged longer ago than the bound is in what every replica serves.
/// (The timestamp reported is not checked: a leader serving the read as a
/// strong one reports its last commit's, however old, with current data.)
// spec: R-CONS-4, R-CONS-5
#[tokio::test(flavor = "multi_thread")]
async fn a_bounded_read_keeps_its_bound() {
    use zeta_proto::pb;
    const BOUND_MS: u32 = 300;
    // The clocks are one machine's; this allows for scheduling.
    const SLACK: Duration = Duration::from_millis(100);
    let (nodes, peers, names, c) = read_cluster().await;
    let addr = |id: u64| peers[&id].parse::<std::net::SocketAddr>().unwrap();
    c.put(&names[0], tuple![1u64], 0u64.to_be_bytes().to_vec())
        .await
        .unwrap();
    let first = std::time::Instant::now();
    // The first write is older than the bound by the time of the first read.
    tokio::time::sleep(Duration::from_millis(BOUND_MS as u64) + SLACK).await;
    let acked = Arc::new(std::sync::Mutex::new(vec![(0u64, first)]));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (c, acked, stop, ks) = (c.clone(), acked.clone(), stop.clone(), names[0].clone());
        tokio::spawn(async move {
            let mut i = 1u64;
            while !stop.load(Ordering::Relaxed) {
                c.put(&ks, tuple![1u64], i.to_be_bytes().to_vec())
                    .await
                    .unwrap();
                acked.lock().unwrap().push((i, std::time::Instant::now()));
                i += 1;
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            i
        })
    };
    let group = placed(addr(1), &names[0]).await;
    let (mut reads, mut follower_reads) = (0, 0);
    let t0 = std::time::Instant::now();
    while t0.elapsed() < Duration::from_secs(3) {
        for id in 1..=3 {
            let call = std::time::Instant::now();
            let r = read_retrying(
                addr(id),
                pb::read_mode::Mode::BoundedMs(BOUND_MS),
                get_op(&names[0], 1),
                false,
            )
            .await;
            let v = got_value(&r).expect("the key was written before the reads");
            let v = u64::from_be_bytes(v.try_into().unwrap());
            // Every write acknowledged before the call, more than the
            // bound before it, is visible.
            let due = acked
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, at)| {
                    call.duration_since(*at) > Duration::from_millis(BOUND_MS as u64) + SLACK
                })
                .map(|(i, _)| *i)
                .max();
            if let Some(due) = due {
                assert!(
                    v >= due,
                    "node {id} served write {v}, but {due} is older than the bound"
                );
            }
            reads += 1;
            // The same read, served by this node itself or not at all.
            let r = raw_read(
                addr(id),
                pb::read_mode::Mode::BoundedMs(BOUND_MS),
                get_op(&names[0], 1),
                true,
            )
            .await;
            if matches!(r.result, Some(pb::response::Result::Get(_))) {
                let v = u64::from_be_bytes(got_value(&r).unwrap().try_into().unwrap());
                if let Some(due) = due {
                    assert!(v >= due, "node {id} served {v}, but {due} is too old");
                }
                if nodes[&id].leader_of(group) != id {
                    follower_reads += 1;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.await.unwrap();
    assert!(
        reads > 30 && written > 30,
        "{reads} reads, {written} writes"
    );
    assert!(follower_reads > 0, "no read was served by a follower");
    for (_, n) in nodes {
        n.kill();
    }
}

/// A scan paged through different nodes in a `session` or `bounded` read
/// is one snapshot, whole: every page at the first page's timestamp, no
/// row from another write, and a session's scans never go back in time.
// spec: R-CONS-2, R-CONS-4, R-CONS-6
#[tokio::test(flavor = "multi_thread")]
async fn scan_pages_across_nodes_are_one_snapshot() {
    use zeta_proto::{self as wire, pb};
    const ROWS: u64 = 12;
    let (nodes, peers, names, c) = read_cluster().await;
    let addr = |id: u64| peers[&id].parse::<std::net::SocketAddr>().unwrap();
    let write_all = |g: u64| {
        let ops = (0..ROWS)
            .map(|pk| WriteOp::Put {
                keyspace: names[0].clone(),
                pk: tuple![pk],
                value: g.to_be_bytes().to_vec(),
                keys: None,
                cond: None,
                ttl_ms: None,
            })
            .collect();
        zeta_core::Txn {
            conditions: vec![],
            ops,
        }
    };
    c.txn(&write_all(0)).await.unwrap();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (c, stop, names) = (c.clone(), stop.clone(), names.clone());
        tokio::spawn(async move {
            let mut g = 1u64;
            while !stop.load(Ordering::Relaxed) {
                let ops = (0..ROWS)
                    .map(|pk| WriteOp::Put {
                        keyspace: names[0].clone(),
                        pk: tuple![pk],
                        value: g.to_be_bytes().to_vec(),
                        keys: None,
                        cond: None,
                        ttl_ms: None,
                    })
                    .collect();
                let t = zeta_core::Txn {
                    conditions: vec![],
                    ops,
                };
                assert!(matches!(
                    c.txn(&t).await.unwrap(),
                    zeta_core::TxnOutcome::Committed(_)
                ));
                g += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            g
        })
    };
    let scan_page = |id: u64, mode: pb::read_mode::Mode, cursor: Vec<u8>| {
        let ks = names[0].clone();
        async move {
            let op = pb::request::Op::Scan(pb::ScanRequest {
                keyspace: ks,
                index: String::new(),
                start: Some(wire::bound_to_pb(&std::ops::Bound::Unbounded)),
                end: Some(wire::bound_to_pb(&std::ops::Bound::Unbounded)),
                reverse: false,
                limit: 3,
                cursor: cursor.into(),
                filters: vec![],
            });
            let r = read_retrying(addr(id), mode, op, false).await;
            let Some(pb::response::Result::Scan(s)) = r.result else {
                panic!("{:?}", r.result)
            };
            (r.ts, s)
        }
    };
    for mode_name in ["session", "bounded"] {
        let (mut session_ts, mut last_gen) = (c.session_ts(), 0u64);
        for round in 0..40u64 {
            let first_mode = if mode_name == "session" {
                pb::read_mode::Mode::Session(session_ts)
            } else {
                pb::read_mode::Mode::BoundedMs(200)
            };
            let mut cursor = Vec::new();
            let (mut snapshot, mut generation, mut rows) = (None, None, 0u64);
            let mut done = false;
            for page in 0..ROWS / 3 + 2 {
                let id = 1 + (round + page) % 3;
                // The cursor names the snapshot, whatever the mode.
                let (ts, s) = scan_page(id, first_mode, cursor.clone()).await;
                match snapshot {
                    None => snapshot = Some(ts),
                    Some(t) => assert_eq!(ts, t, "{mode_name}: page {page} from another snapshot"),
                }
                for item in s.items {
                    let item = wire::scan_item_from_pb(item).unwrap();
                    let g = u64::from_be_bytes(item.record.value.clone().try_into().unwrap());
                    assert_eq!(
                        *generation.get_or_insert(g),
                        g,
                        "{mode_name}: a torn page set"
                    );
                    rows += 1;
                }
                if s.cursor.is_empty() {
                    done = true;
                    break;
                }
                cursor = s.cursor.to_vec();
            }
            assert!(done, "{mode_name}: the scan never ended");
            assert_eq!(rows, ROWS, "{mode_name}");
            let (ts, generation) = (snapshot.unwrap(), generation.unwrap());
            // Only a session promises monotonic reads (R-CONS-6). Its
            // data is checked, not the timestamp: a leader serving the
            // read as strong reports its last commit's.
            if mode_name == "session" {
                assert!(
                    generation >= last_gen,
                    "session: generation {generation} after {last_gen}"
                );
            }
            session_ts = session_ts.max(ts);
            last_gen = generation;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    stop.store(true, Ordering::Relaxed);
    assert!(writer.await.unwrap() > 20);
    for (_, n) in nodes {
        n.kill();
    }
}

/// Pass connections made to the address returned on to `to`, until the
/// flag returned is set: then it closes those it has and any new one, as if
/// the network between them were gone. Clearing the flag repairs it.
async fn breakable_link(to: String) -> (String, Arc<tokio::sync::watch::Sender<bool>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cut = Arc::new(tokio::sync::watch::Sender::new(false));
    let link = cut.clone();
    tokio::spawn(async move {
        while let Ok((mut from, _)) = listener.accept().await {
            let (to, mut cut) = (to.clone(), link.subscribe());
            tokio::spawn(async move {
                let pass = async {
                    if let Ok(mut s) = tokio::net::TcpStream::connect(to).await {
                        let _ = tokio::io::copy_bidirectional(&mut from, &mut s).await;
                    }
                };
                tokio::select! {
                    biased;
                    _ = cut.wait_for(|c| *c) => {}
                    _ = pass => {}
                }
            });
        }
    });
    (addr, cut)
}

/// A follower that the others can no longer reach, and so misses their
/// writes, serves what it still can: snapshots from before them. A read that
/// must see more it does not answer from its old state. Once it is reached
/// again it sends such a read to the leader, and in the end serves it itself.
// spec: R-CONS-3, R-CONS-4, R-CONS-5
#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_follower_never_serves_older_data_than_asked_for() {
    use zeta_proto::pb::{self, read_mode::Mode};
    // Node 2 is the leader once settled.
    const BEHIND: u64 = 3;
    let (mut peers, data) = three_peers();
    let listen = peers[&BEHIND].clone();
    let (link, cut) = breakable_link(listen.clone()).await;
    peers.insert(BEHIND, link);
    let cfg = |id| {
        let mut cfg = node_config(id, &peers, &data);
        if id == BEHIND {
            cfg.listen = listen.parse().unwrap();
        }
        (id, cfg)
    };
    let nodes = start_nodes((1..=3).map(cfg).collect()).await;
    assert_ne!(wait_for_settled_leader(&nodes).await, BEHIND);
    let c = Client::connect_cluster(&[peers[&1].clone(), peers[&2].clone()])
        .await
        .unwrap();
    c.create_keyspace("k", &[]).await.unwrap();
    let value = |i: u64| i.to_be_bytes().to_vec();
    c.put("k", tuple![1u64], value(1)).await.unwrap();
    let old = c.session_ts();
    let got = follower_reads(&nodes, &peers, FIRST, Mode::Session(old), get_op("k", 1)).await;
    assert!(got.iter().all(|v| *v == Some(value(1))), "{got:?}");

    cut.send_replace(true);
    // What was on its way has arrived or is lost.
    tokio::time::sleep(Duration::from_millis(100)).await;
    c.put("k", tuple![1u64], value(2)).await.unwrap();
    let new = c.session_ts();
    let addr = nodes[&BEHIND].addr;
    let itself = |mode| raw_read(addr, mode, get_op("k", 1), true);
    for mode in [
        Mode::AsOf(old),
        Mode::Session(old),
        Mode::BoundedMs(600_000),
    ] {
        let r = itself(mode).await;
        assert_eq!(got_value(&r), Some(value(1)), "{mode:?}");
        assert!(
            (old..new).contains(&r.ts),
            "{mode:?} served at {}, not in {old}..{new}",
            r.ts
        );
    }
    // The last it heard is older than this bound by then.
    tokio::time::sleep(Duration::from_millis(100)).await;
    for mode in [Mode::AsOf(new), Mode::Session(new), Mode::BoundedMs(50)] {
        let r = itself(mode).await;
        assert!(
            matches!(&r.result, Some(pb::response::Result::Error(e))
                if e.code == pb::ErrorCode::NotLeader as i32),
            "{mode:?}: {r:?}"
        );
    }

    cut.send_replace(false);
    for mode in [Mode::AsOf(new), Mode::Session(new), Mode::BoundedMs(50)] {
        let r = read_retrying(addr, mode, get_op("k", 1), false).await;
        assert_eq!(got_value(&r), Some(value(2)), "{mode:?}");
    }
    let got = read_retrying(addr, Mode::Session(new), get_op("k", 1), true).await;
    assert_eq!(got_value(&got), Some(value(2)), "it caught up");
    for (_, n) in nodes {
        n.kill();
    }
}

/// Records with a time to live, through the client: read back with their
/// expiry, gone after it with their index entries, their keys free again,
/// and reported as deleted by a change feed. The same for one written by a
/// transaction across groups.
// spec: R-API-9, R-CDC-2
#[tokio::test(flavor = "multi_thread")]
async fn records_expire() {
    use zeta_client::{Change, Event, SubscribeFrom};
    // Long enough for a slow machine to read the records back in.
    const TTL: Duration = Duration::from_millis(2_000);
    let server = Server::start(Config {
        groups: 3,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let names = three_keyspaces_in_three_groups();
    for name in &names {
        c.create_keyspace(name, &[IndexDef::new("token", true)])
            .await
            .unwrap();
    }
    let ks = names[0].as_str();
    c.put(ks, tuple!["kept"], b"x".as_slice()).await.unwrap();
    // The commit timestamp's clock and this one are the same machine's.
    let now_ms = || {
        let d = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        d.unwrap().as_millis() as u64
    };
    let sent = now_ms();
    c.put_with_ttl(ks, tuple!["session"], b"x".as_slice(), TTL)
        .await
        .unwrap();
    let keyed = |keyspace: &str, token: &str| WriteOp::Put {
        keyspace: keyspace.into(),
        pk: tuple![token],
        value: vec![],
        keys: Some(vec![IndexKey::new("token", tuple![token])]),
        cond: Some(Condition::NotExists),
        ttl_ms: Some(TTL.as_millis() as u64),
    };
    let across = Txn {
        conditions: vec![],
        ops: vec![keyed(ks, "t"), keyed(&names[1], "t")],
    };
    assert!(matches!(
        c.txn(&across).await.unwrap(),
        TxnOutcome::Committed(_)
    ));
    let acked = now_ms();
    let r = c.get(ks, &tuple!["session"]).await.unwrap().unwrap();
    let expiry = r.expires_at_ms.expect("it expires");
    let ttl = TTL.as_millis() as u64;
    assert!((sent + ttl..=acked + ttl).contains(&expiry));
    let kept = c.get(ks, &tuple!["kept"]).await.unwrap().unwrap();
    assert_eq!(kept.expires_at_ms, None);
    // A consumer that holds all four hears of each deletion.
    let mut sub = c
        .api()
        .subscribe([ks, names[1].as_str()], SubscribeFrom::Beginning)
        .await
        .unwrap();
    let mut live = std::collections::BTreeSet::new();
    let mut deleted = 0;
    while deleted < 3 {
        let e = tokio::time::timeout(Duration::from_secs(10), sub.next())
            .await
            .expect("the deletions arrive")
            .unwrap();
        if let Event::Change(Change {
            keyspace,
            pk,
            record,
            ..
        }) = e
        {
            match record {
                Some(_) => assert!(live.insert((keyspace, pk))),
                None => {
                    assert!(now_ms() >= sent + ttl, "{pk} was deleted early");
                    assert!(live.remove(&(keyspace, pk)), "deleted once");
                    deleted += 1;
                }
            }
        }
    }
    assert_eq!(
        live.into_iter().collect::<Vec<_>>(),
        [(ks.to_string(), tuple!["kept"])]
    );
    for k in [ks, &names[1]] {
        assert_eq!(c.get(k, &tuple!["t"]).await.unwrap(), None);
        let by = c.get_by(k, "token", &tuple!["t"]).await.unwrap();
        assert_eq!(by, None, "the unique key is free");
        c.write(&keyed(k, "t")).await.unwrap();
    }
    // A counter over a window: later adds do not extend it.
    let add = WriteOp::Add {
        keyspace: ks.into(),
        pk: tuple!["hits"],
        delta: 1,
        min: None,
        max: Some(100),
        cond: None,
        ttl_ms: Some(60_000),
    };
    c.write(&add).await.unwrap();
    let first = c.get(ks, &tuple!["hits"]).await.unwrap().unwrap();
    c.write(&add).await.unwrap();
    let second = c.get(ks, &tuple!["hits"]).await.unwrap().unwrap();
    assert_eq!(decode_number(&second.value), Some(2));
    assert_eq!(second.expires_at_ms, first.expires_at_ms);
    let refused = c
        .put_with_ttl(ks, tuple![0u64], b"x".as_slice(), Duration::ZERO)
        .await;
    assert!(matches!(refused, Err(Error::InvalidArgument(_))));
}

/// A read says on request which snapshot it read, whether it found a record
/// or not, and a read at that timestamp finds the same.
// spec: R-CONS-4, R-CONS-6
#[tokio::test(flavor = "multi_thread")]
async fn a_read_reports_its_timestamp() {
    use zeta_client::{ReadMode, index_key};
    let (_server, c) = start().await;
    let db = c.api();
    let index = IndexDef::new("email", true);
    c.create_keyspace("k", &[index]).await.unwrap();
    let email = || index_key("email", tuple!["a@x"]);
    let (none, before) = db.get("k", tuple![1u64]).with_ts().await.unwrap();
    assert_eq!(none, None);
    db.put("k", tuple![1u64], "old")
        .index_key("email", tuple!["a@x"])
        .await
        .unwrap();
    let written = db.session_ts();
    assert!(before < written);

    // Whether read by its key, by an index or among many. The last are more
    // than one request has.
    let pks = vec![tuple![1u64]; 2500];
    let (old, by_pk) = db.get("k", tuple![1u64]).with_ts().await.unwrap();
    assert_eq!(old.as_ref().unwrap().value, b"old");
    let (r, by_index) = db.get("k", email()).with_ts().await.unwrap();
    assert_eq!(r, old);
    let (many, of_many) = db.get_many("k", &pks).with_ts().await.unwrap();
    assert_eq!(many, vec![old.clone(); pks.len()]);
    assert!(by_pk >= written && by_index >= by_pk && of_many >= by_index);

    db.delete("k", tuple![1u64]).await.unwrap();
    let (r, deleted) = db.get("k", email()).with_ts().await.unwrap();
    assert_eq!(r, None);
    assert!(deleted > of_many);
    for (ts, want) in [
        (before, None),
        (by_pk, old.clone()),
        (by_index, old.clone()),
        (of_many, old),
        (deleted, None),
    ] {
        let then = db.with_read_mode(ReadMode::AsOf(ts));
        let one = then.get("k", tuple![1u64]).with_ts().await.unwrap();
        assert_eq!(one, (want.clone(), ts));
        let many = then.get_many("k", &pks[..2]).with_ts().await.unwrap();
        assert_eq!(many, (vec![want; 2], ts));
    }
    // Not the session's latest, but its own.
    assert!(db.session_ts() >= deleted);
    let nothing = db.get_many("k", &[]).with_ts().await.unwrap();
    assert_eq!(nothing, (vec![], db.session_ts()));
}

/// `put` replaces a record whole, `insert` only creates, and `update`
/// changes the value and keeps the index keys.
// spec: R-API-11
#[tokio::test(flavor = "multi_thread")]
async fn put_insert_and_update() {
    let (_server, c) = start().await;
    let db = c.api();
    let index = IndexDef::new("email", false);
    c.create_keyspace("k", &[index]).await.unwrap();
    let pk = || tuple![1u64];
    let keyed = WriteOp::Put {
        keyspace: "k".into(),
        pk: pk(),
        value: b"a".to_vec(),
        keys: Some(vec![IndexKey::new("email", tuple!["a@x"])]),
        cond: None,
        ttl_ms: Some(3_600_000),
    };
    // Its value, how many index keys it has, and whether it expires.
    let record = async || {
        let r = c.get("k", &pk()).await.unwrap().unwrap();
        let value = String::from_utf8(r.value).unwrap();
        (value, r.keys.len(), r.expires_at_ms.is_some())
    };
    assert_eq!(
        db.update("k", pk(), "x").await,
        Err(zeta_client::Error::NotFound)
    );
    db.insert("k", pk(), "i").await.unwrap();
    assert_eq!(record().await, ("i".into(), 0, false));
    c.write(&keyed).await.unwrap();
    let r = db.insert("k", pk(), "x").await;
    assert!(
        matches!(r, Err(zeta_client::Error::AlreadyExists(_))),
        "{r:?}"
    );
    assert_eq!(record().await, ("a".into(), 1, true));
    db.update("k", pk(), "u").await.unwrap();
    assert_eq!(record().await, ("u".into(), 1, false));
    let hour = Duration::from_secs(3600);
    c.put_with_ttl("k", pk(), "t", hour).await.unwrap();
    assert_eq!(record().await, ("t".into(), 0, true));
    c.write(&keyed).await.unwrap();
    c.put("k", pk(), "p").await.unwrap();
    assert_eq!(record().await, ("p".into(), 0, false));
}

/// Adding an index, then creating the keyspace with all of them, works on
/// a new database and an old one, however often, as the guides say.
// spec: R-API-4
#[tokio::test(flavor = "multi_thread")]
async fn an_index_can_be_added_at_every_start() {
    let (_server, c) = start().await;
    let user = IndexDef::new("by_user", false);
    let status = IndexDef::new("by_status", false);
    let all = [user.clone(), status.clone()];
    c.create_keyspace("old", &all[..1]).await.unwrap();
    for _ in 0..2 {
        for k in ["old", "new"] {
            let r = c.create_index(k, &status).await;
            assert!(matches!(r, Ok(()) | Err(Error::KeyspaceNotFound(_))));
            c.create_keyspace(k, &all).await.unwrap();
        }
    }
    let r = c.create_keyspace("old", &all[..1]).await;
    assert!(matches!(r, Err(Error::AlreadyExists(_))));
}

/// A write can depend on a record's exact value: alone, in a batch, and in
/// a transaction within a group or across two, by primary or unique key.
/// The expected value may be as long as a value can be.
// spec: R-API-1, R-API-8, R-TXN-1, R-TXN-8, R-DATA-8
#[tokio::test(flavor = "multi_thread")]
async fn a_write_can_depend_on_a_value() {
    let server = Server::start(Config {
        groups: 3,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let names = three_keyspaces_in_three_groups();
    for name in &names {
        c.create_keyspace(name, &[IndexDef::new("ref", true)])
            .await
            .unwrap();
    }
    let ks = names[0].as_str();
    let is = |v: &[u8]| Condition::ValueIs(v.to_vec());
    let put = |keyspace: &str, value: &[u8], cond| WriteOp::Put {
        keyspace: keyspace.into(),
        pk: tuple!["order"],
        value: value.to_vec(),
        keys: Some(vec![IndexKey::new("ref", tuple!["r1"])]),
        cond,
        ttl_ms: None,
    };
    let failed = |current_version| Error::ConditionFailed { current_version };
    // No record has no value, not even an empty one.
    let r = c.write(&put(ks, b"open", Some(is(b"")))).await;
    assert_eq!(r, Err(failed(None)));
    c.write(&put(ks, b"open", None)).await.unwrap();
    let r = c.write(&put(ks, b"paid", Some(is(b"open")))).await;
    let WriteOutcome::Written { version } = r.unwrap() else {
        panic!("a put writes");
    };
    // Exactly the value: not another, nor a part of it.
    for v in [&b"open"[..], b"pai", b"paid ", b""] {
        let r = c.write(&put(ks, b"sent", Some(is(v)))).await;
        assert_eq!(r, Err(failed(Some(version))), "{v:?}");
    }
    let del = |v: &[u8]| WriteOp::Delete {
        keyspace: ks.into(),
        pk: tuple!["order"],
        cond: Some(is(v)),
    };
    // In a batch, whose writes run in no particular order.
    let r = c.batch(&[del(b"open")]).await;
    assert_eq!(r, [Err(failed(Some(version)))]);
    let r = c.batch(&[del(b"paid")]).await;
    assert_eq!(r, [Ok(WriteOutcome::Deleted { existed: true })]);

    // The longest value there can be, and one byte more.
    let long = vec![7; zeta_core::limits::DEFAULT_MAX_VALUE_BYTES];
    c.write(&put(ks, &long, None)).await.unwrap();
    let r = c
        .write(&put(ks, b"open", Some(is(&[&long[..], b"7"].concat()))))
        .await;
    assert_eq!(r, Err(Error::LimitExceeded("value size")));
    c.write(&put(ks, b"open", Some(is(&long)))).await.unwrap();

    // In transactions, on a record they do not write.
    let txn = |target, v: &[u8], to: &str| Txn {
        conditions: vec![TxnCondition {
            keyspace: ks.into(),
            target,
            cond: is(v),
        }],
        ops: vec![WriteOp::Put {
            keyspace: to.into(),
            pk: tuple!["other"],
            value: vec![],
            keys: None,
            cond: None,
            ttl_ms: None,
        }],
    };
    let by_pk = || Target::Pk(tuple!["order"]);
    let by_ref = || Target::Unique {
        index: "ref".into(),
        key: tuple!["r1"],
    };
    let version = c.get(ks, &tuple!["order"]).await.unwrap().unwrap().version;
    for to in [ks, names[1].as_str()] {
        for target in [&by_pk as &dyn Fn() -> Target, &by_ref] {
            assert_eq!(
                c.txn(&txn(target(), b"paid", to)).await.unwrap(),
                TxnOutcome::Aborted(vec![(TxnPart::Condition(0), failed(Some(version)))])
            );
            let r = c.txn(&txn(target(), b"open", to)).await.unwrap();
            assert!(matches!(r, TxnOutcome::Committed(_)), "{r:?}");
        }
    }
}

/// A time to live changes on its own: by the client's call, in a batch, and
/// in a transaction within a group or across two. The change feed reports
/// each change, under the version the record had.
// spec: R-API-10, R-API-8, R-TXN-1, R-CDC-2
#[tokio::test(flavor = "multi_thread")]
async fn a_time_to_live_changes_on_its_own() {
    use zeta_client::{Change, Event, SubscribeFrom};
    const HOUR: Duration = Duration::from_secs(3600);
    let server = Server::start(Config {
        groups: 3,
        ..single_node_config()
    })
    .await
    .unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let names = three_keyspaces_in_three_groups();
    for name in &names {
        c.create_keyspace(name, &[]).await.unwrap();
    }
    let ks = names[0].as_str();
    let pk = || tuple!["s"];
    let version = c.put(ks, pk(), b"x".as_slice()).await.unwrap();
    let mut sub = c
        .api()
        .subscribe([ks], SubscribeFrom::Beginning)
        .await
        .unwrap();
    // The next state of the record that the feed reports.
    let mut reported = async || loop {
        let e = tokio::time::timeout(Duration::from_secs(10), sub.next())
            .await
            .expect("the change arrives")
            .unwrap();
        if let Event::Change(Change { record, .. }) = e {
            let r = record.expect("a put");
            assert_eq!((r.version, &r.value[..]), (version, &b"x"[..]));
            return r.expires_at;
        }
    };
    assert_eq!(reported().await, None);

    assert_eq!(c.set_ttl(ks, pk(), Some(HOUR)).await.unwrap(), version);
    let hour = reported().await.expect("it expires now");
    let set = |keyspace: &str, ttl_ms| WriteOp::SetTtl {
        keyspace: keyspace.into(),
        pk: pk(),
        ttl_ms,
        cond: Some(Condition::Exists),
    };
    let day = 24 * 3_600_000;
    let r = c
        .batch(&[set(ks, Some(day)), set(&names[1], Some(day))])
        .await;
    assert_eq!(r[0], Ok(WriteOutcome::Written { version }));
    assert!(matches!(r[1], Err(Error::ConditionFailed { .. })));
    assert!(reported().await.unwrap() > hour, "longer");
    let other = |keyspace: &str| WriteOp::Put {
        keyspace: keyspace.into(),
        pk: tuple!["other"],
        value: vec![],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let across = Txn {
        conditions: vec![],
        ops: vec![set(ks, Some(1_000_000)), other(&names[1])],
    };
    let TxnOutcome::Committed(o) = c.txn(&across).await.unwrap() else {
        panic!("aborted");
    };
    assert_eq!(o[0], WriteOutcome::Written { version });
    assert!(reported().await.unwrap() < hour, "shorter");
    let within = Txn {
        conditions: vec![],
        ops: vec![set(ks, None)],
    };
    assert!(matches!(
        c.txn(&within).await.unwrap(),
        TxnOutcome::Committed(_)
    ));
    assert_eq!(reported().await, None);
    let r = c.get(ks, &pk()).await.unwrap().unwrap();
    assert_eq!((r.version, r.expires_at_ms), (version, None));
    // Shortened, it goes when it says, and is not brought back.
    c.set_ttl(ks, pk(), Some(Duration::from_millis(50)))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(c.get(ks, &pk()).await.unwrap(), None);
    let late = c.set_ttl(ks, pk(), Some(HOUR)).await;
    assert_eq!(late, Err(Error::NotFound));
}

/// Once the server's clock has reached a record's expiry, no read finds it
/// and no condition or unique key stands in the way, though the group is
/// idle and nothing has deleted the record.
// spec: R-API-9, R-CONS-1
#[tokio::test(flavor = "multi_thread")]
async fn an_expired_record_is_gone_at_once() {
    const TTL: Duration = Duration::from_millis(60);
    let server = Server::start(single_node_config()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let ks = "locks";
    c.create_keyspace(ks, &[IndexDef::new("token", true)])
        .await
        .unwrap();
    let now_ms = || {
        let d = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        d.unwrap().as_millis() as u64
    };
    for round in 0..12u64 {
        let lock = |pk: u64| WriteOp::Put {
            keyspace: ks.into(),
            pk: tuple![pk],
            value: vec![],
            keys: Some(vec![IndexKey::new("token", tuple![round])]),
            cond: Some(Condition::NotExists),
            ttl_ms: Some(TTL.as_millis() as u64),
        };
        c.write(&lock(round)).await.unwrap();
        // Written by now, so it expires by then.
        let gone_at = now_ms() + TTL.as_millis() as u64;
        while now_ms() < gone_at {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let pk = tuple![round];
        match round % 6 {
            0 => assert_eq!(c.get(ks, &pk).await.unwrap(), None),
            1 => assert_eq!(c.get_by(ks, "token", &pk).await.unwrap(), None),
            2 => {
                let got = c.get_many(ks, std::slice::from_ref(&pk)).await.unwrap();
                assert_eq!(got, [None]);
            }
            3 => {
                let all = ScanRequest::prefix(ks, None, tuple![], 100);
                let page = c.scan(&all).await.unwrap();
                assert_eq!((page.items.len(), page.cursor), (0, None));
            }
            4 => drop(c.write(&lock(round)).await.unwrap()),
            _ => drop(c.write(&lock(1_000 + round)).await.unwrap()),
        }
    }
}

/// Scan the whole keyspace, `limit` records a page: how many each page
/// has.
async fn page_sizes(c: &Client, keyspace: &str, limit: u32) -> Vec<usize> {
    let mut req = ScanRequest::prefix(keyspace, None, tuple![], limit);
    let mut sizes = Vec::new();
    loop {
        let page = c.scan(&req).await.unwrap();
        sizes.push(page.items.len());
        match page.cursor {
            Some(next) => req.cursor = Some(next),
            None => return sizes,
        }
    }
}

/// Scans and range deletes go past more expired records than a page may
/// pass over.
// spec: R-API-9, R-API-8, R-CONS-3, R-TXN-10
#[tokio::test(flavor = "multi_thread")]
async fn scans_and_range_deletes_pass_over_expired_records() {
    use zeta_client::raw::ReadMode;
    use zeta_core::hlc;
    let server = Server::start(single_node_config()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let ks = "cache";
    c.create_keyspace(ks, &[]).await.unwrap();
    let put = |pk: u64, ttl_ms| WriteOp::Put {
        keyspace: ks.into(),
        pk: tuple![pk],
        value: vec![],
        keys: None,
        cond: None,
        ttl_ms,
    };
    let live = [5_000, 5_001];
    for pk in live {
        c.write(&put(pk, None)).await.unwrap();
    }

    // As of the moment they expire, a page's worth of expired records is
    // stored, however slow the machine. One transaction writes them all, so
    // they expire at once. The group is idle from then on, so its next
    // entry, the first that can delete any, comes a second later (R-TXN-10):
    // the time to live must be shorter.
    const SHORT: Duration = Duration::from_millis(500);
    let txn = Txn {
        conditions: vec![],
        ops: (0..1_000)
            .map(|pk| put(pk, Some(SHORT.as_millis() as u64)))
            .collect(),
    };
    let mut expiry = None;
    for _ in 0..10 {
        let outcome = c.txn(&txn).await.unwrap();
        assert!(matches!(outcome, TxnOutcome::Committed(_)), "{outcome:?}");
        // The timestamp reported may be later than the commit's, even past
        // that next entry if the answer took so long. Then write them again.
        let written = c.with_read_mode(ReadMode::AsOf(c.session_ts()));
        if let Some(r) = written.get(ks, &tuple![0u64]).await.unwrap() {
            expiry = r.expires_at_ms;
            break;
        }
    }
    let expiry = expiry.expect("the records were gone each time");
    tokio::time::sleep(SHORT).await;
    let then = c.with_read_mode(ReadMode::AsOf(hlc::from_millis(expiry)));
    let pages = page_sizes(&then, ks, 10).await;
    // They may be deleted already: as of the moment they expired, not of the
    // group's next entry.
    assert!(pages == [0, 2] || pages == [2], "{pages:?}");

    // A range delete, which reads the latest state, while the leader deletes
    // the expired records a thousand at a time. It most likely meets a page
    // of nothing else, but that is up to timing, so nothing here checks it.
    const TTL: Duration = Duration::from_millis(1_000);
    for start in (0..5_000u64).step_by(1_000) {
        let ops: Vec<_> = (start..start + 1_000)
            .map(|pk| put(pk, Some(TTL.as_millis() as u64)))
            .collect();
        let results = c.batch(&ops).await;
        assert!(results.iter().all(Result::is_ok));
    }
    tokio::time::sleep(TTL).await;
    for pk in live {
        c.write(&put(pk, None)).await.unwrap();
    }
    let everything = std::ops::Bound::Unbounded;
    let deleted = c.delete_range(ks, everything.clone(), everything).await;
    assert_eq!(deleted.unwrap(), 2);
    assert_eq!(page_sizes(&c, ks, 10).await.iter().sum::<usize>(), 0);
}

/// The later pages of a strong scan, and the rest of a `get_many` too large
/// for one response, read at the first one's timestamp. They find no
/// record that had expired by the server's clock when the call began
/// either.
// spec: R-API-9, R-CONS-1, R-CONS-2
#[tokio::test(flavor = "multi_thread")]
async fn later_pages_find_nothing_that_expired_before_the_first() {
    const TTL: Duration = Duration::from_millis(80);
    let server = Server::start(single_node_config()).await.unwrap();
    let c = Client::connect(server.addr).await.unwrap();
    let ks = "pages";
    c.create_keyspace(ks, &[]).await.unwrap();
    // Together more than a response holds.
    let large = vec![0u8; zeta_core::limits::DEFAULT_MAX_VALUE_BYTES];
    for pk in 0..6u64 {
        c.put(ks, tuple![pk], large.as_slice()).await.unwrap();
    }
    let pks: Vec<_> = (0..7u64).map(|pk| tuple![pk]).collect();
    for round in 0..6 {
        c.put_with_ttl(ks, pks[6].clone(), b"x".as_slice(), TTL)
            .await
            .unwrap();
        tokio::time::sleep(TTL + Duration::from_millis(1)).await;
        if round % 2 == 0 {
            assert_eq!(page_sizes(&c, ks, 2).await.iter().sum::<usize>(), 6);
        } else {
            let got = c.get_many(ks, &pks).await.unwrap();
            assert_eq!(got.iter().flatten().count(), 6);
            assert_eq!(got[6], None);
        }
    }
}

/// The public Rust API: each write and its options, transactions with their
/// failures, bulk calls, and scans by record and by page.
// spec: R-API-1, R-API-2, R-API-7, R-API-8, R-API-11, R-TXN-1, R-DATA-4
#[tokio::test(flavor = "multi_thread")]
async fn the_public_api() {
    use zeta_client::{
        BatchOutcome, Client, Error, Op, ScanCursor, TxnFailure, TxnPart, WriteOutcome, index_key,
        key,
    };
    let server = Server::start(single_node_config()).await.unwrap();
    let db = Client::connect([server.addr]).await.unwrap();
    for _ in 0..2 {
        let users = db.create_keyspace("users").unique_index("email");
        users.index("status").change_feed(true).await.unwrap();
    }
    db.create_keyspace("stock").await.unwrap();
    db.create_index("stock", "sku").unique().await.unwrap();

    // Writes.
    let ada = || index_key("email", key!["ada@x"]);
    let v = db
        .insert("users", key![1], "Ada")
        .index_key("email", key!["ada@x"])
        .index_key("status", key!["open", 1])
        .await
        .unwrap();
    let r = db.get("users", ada()).await.unwrap().unwrap();
    assert_eq!((r.pk, r.version, r.index_keys.len()), (key![1], v, 2));
    assert_eq!(r.expires_at, None);
    let again = db.insert("users", key![1], "x").await;
    assert!(matches!(again, Err(Error::AlreadyExists(_))), "{again:?}");
    assert_eq!(db.update("users", key![9], "x").await, Err(Error::NotFound));
    let stale = db.update("users", key![1], "x").if_version(v + 1).await;
    let failed = Error::ConditionFailed {
        current_version: Some(v),
    };
    assert_eq!(stale, Err(failed));
    let v2 = db.update("users", key![1], "Ada L").if_value("Ada").await;
    assert!(v2.unwrap() > v);
    db.remove_index_keys("users", key![1])
        .index_key("status", key!["open", 1])
        .await
        .unwrap();
    db.add_index_keys("users", key![1])
        .index_key("status", key!["done", 1])
        .await
        .unwrap();
    let hour = Duration::from_secs(3600);
    db.set_ttl("users", key![1], hour).await.unwrap();
    let r = db.get("users", ada()).await.unwrap().unwrap();
    assert!(r.expires_at.unwrap() > std::time::SystemTime::now());
    db.set_ttl("users", key![1], None).await.unwrap();
    let r = db.get("users", key![1]).await.unwrap().unwrap();
    assert_eq!((r.expires_at, r.index_keys.len()), (None, 2));
    let none = db.put("users", key![2], "x").ttl(Duration::ZERO).await;
    assert!(matches!(none, Err(Error::InvalidArgument(_))), "{none:?}");
    db.put("users", key![2], "x").ttl(Duration::MAX).await.ok();
    let patient = db.with_timeout(Duration::MAX);
    assert!(!patient.delete("users", key![3]).await.unwrap());

    // Numbers.
    assert_eq!(db.increment("stock", key!["w"], 5).await, Ok(5));
    let less = db.increment("stock", key!["w"], -6).min(0).await;
    assert_eq!(less, Err(Error::OutOfRange { value: 5 }));
    let more = db.increment("stock", key!["w"], 6).max(10).await;
    assert_eq!(more, Err(Error::OutOfRange { value: 5 }));
    let new = db.increment("stock", key!["n"], 1).if_exists().await;
    assert!(matches!(new, Err(Error::ConditionFailed { .. })), "{new:?}");

    // Transactions.
    let done = db
        .txn()
        .require("users", ada(), Condition::Exists)
        .op(Op::increment("stock", key!["w"], -2).min(0))
        .op(Op::delete("stock", key!["none"]))
        .await
        .unwrap();
    assert!(matches!(
        done[0],
        WriteOutcome::Incremented { value: 3, .. }
    ));
    assert_eq!(done[1], WriteOutcome::Deleted { existed: false });
    let refused = db
        .txn()
        .op(Op::delete("stock", key!["w"]))
        .op(Op::insert("users", key![1], "x"))
        .await;
    let Err(Error::Aborted(failed)) = refused else {
        panic!("{refused:?}")
    };
    assert_eq!(failed[0].part, TxnPart::Op(1));
    assert!(matches!(failed[0].error, Error::AlreadyExists(_)));
    let refused = db
        .txn()
        .require("users", key![7], Condition::Exists)
        .op(Op::update("users", key![8], "x"))
        .await;
    let missing = TxnFailure {
        part: TxnPart::Requirement(0),
        error: Error::ConditionFailed {
            current_version: None,
        },
    };
    assert_eq!(refused, Err(Error::Aborted(vec![missing])));

    // In bulk.
    db.create_keyspace("n").index("mod").await.unwrap();
    let ops = (0..2500).map(|i| Op::insert("n", key![i % 5, i], "").index_key("mod", key![i % 2]));
    let inserted = db.batch().ops(ops).await;
    assert!(inserted.len() == 2500 && inserted.iter().all(Result::is_ok));
    let ops = (2500..5000).map(|i| match i {
        3700 => Op::from(Op::insert("n", key![0, 0], "")),
        i => Op::put("n", key![7, i], "").into(),
    });
    for (i, r) in (2500..).zip(db.batch().ops(ops).await) {
        let refused = matches!(r, Err(Error::AlreadyExists(_)));
        assert!(
            refused == (i == 3700) && refused == r.is_err(),
            "{i}: {r:?}"
        );
    }
    let many = db
        .batch()
        .op(Op::update("n", key![99], ""))
        .op(Op::delete("n", key![0, 0]))
        .op(Op::get("n", key![1, 1]))
        .op(Op::get("n", key![99]))
        .await;
    assert_eq!(many[0], Err(Error::NotFound));
    let deleted = WriteOutcome::Deleted { existed: true };
    assert_eq!(many[1], Ok(BatchOutcome::Write(deleted)));
    let one = db.get("n", key![1, 1]).await.unwrap();
    assert!(one.is_some());
    assert_eq!(many[2], Ok(BatchOutcome::Read(one)));
    assert_eq!(many[3], Ok(BatchOutcome::Read(None)));
    let delete = || db.delete_range("n");
    assert_eq!(delete().key_prefix(key![7]).await, Ok(2499));
    for unnamed in [delete(), delete().key_prefix(key![])] {
        let e = unnamed.await.unwrap_err();
        assert!(matches!(e.error, Error::InvalidArgument(_)));
    }
    assert_eq!(delete().key_range(..key![1]).await, Ok(499));
    db.create_keyspace("list").await.unwrap();
    let list = |n| db.batch().ops((0..n).map(|i| Op::put("list", key![i], "")));
    let written = list(2500).await;
    assert!(written.len() == 2500 && written.iter().all(Result::is_ok));
    assert_eq!(db.delete_range("list").key_range(..).await, Ok(2500));

    // Scans.
    let mut found = Vec::new();
    let mut scan = db.scan("n").key_range(key![1]..=key![2]).reverse();
    while let Some(item) = scan.next().await.unwrap() {
        found.push(item.key);
    }
    assert_eq!(found.len(), 1000);
    assert_eq!(found[0], key![2, 2497]);
    assert_eq!(scan.next().await, Ok(None), "it stays done");
    let mut odd = db.scan("n").index_prefix("mod", key![1]).limit(300);
    let mut n = 0;
    while let Some(item) = odd.next().await.unwrap() {
        assert_eq!(item.key, key![1]);
        n += 1;
    }
    assert_eq!(n, 300);
    // Pages, their cursor stored in between.
    let pages = db.scan("n").key_prefix(key![3]).limit(200);
    let (mut sizes, mut cursor) = (Vec::new(), None);
    loop {
        let page = pages.page(cursor).await.unwrap();
        sizes.push(page.items.len());
        let Some(c) = page.cursor else { break };
        cursor = Some(ScanCursor::from(c.as_bytes().to_vec()));
    }
    assert_eq!(sizes, [200, 200, 100]);
    let first = db.scan("n").page(None).await.unwrap();
    assert_eq!(first.items.len(), 100);
    let then = db.with_read_mode(zeta_client::ReadMode::AsOf(first.ts));
    assert!(then.get("n", key![1, 1]).await.unwrap().is_some());
    for bad in [db.scan("n").limit(0), db.scan("n").index_prefix("", key![])] {
        let e = bad.page(None).await;
        assert!(matches!(e, Err(Error::InvalidArgument(_))), "{e:?}");
    }
}
