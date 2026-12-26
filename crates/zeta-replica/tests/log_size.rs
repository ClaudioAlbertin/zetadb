//! The size of the log that a node's ranges share (R-STOR-5): one limit for
//! the node, however many ranges it holds and whatever keeps them from
//! letting go of their entries, and no snapshot for a follower that lacks
//! only a quiet range's few.

use std::collections::BTreeMap;
use std::sync::Arc;

use zeta_core::catalog::KeyspaceDef;
use zeta_core::rng::SimRng;
use zeta_core::vfs::{SimVfs, Vfs};
use zeta_core::*;
use zeta_proto::ipb::peer_message::Kind;
use zeta_replica::log::InlineWriter;
use zeta_replica::membership::Members;
use zeta_replica::store::Store;
use zeta_replica::*;

const RANGES: u32 = 8;
const KS: &str = "k";
const SEGMENT: u64 = 4 << 10;
/// The log's limit, in segments.
const LIMIT: u64 = 16;

fn open(id: u64, vfs: &SimVfs) -> Store {
    let cfg = ReplicaConfig {
        id,
        members: Members::default(), // Each range's own.
        db: DbOptions {
            memtable_bytes: 16 << 10,
            max_frozen: 2,
            size_ratio: 3,
            cache_bytes: 64 << 10,
            ..DbOptions::default()
        },
        tuning: Tuning {
            checkpoint_bytes: 8 << 10,
            max_log_bytes: LIMIT * SEGMENT,
            segment_bytes: SEGMENT,
            max_msg_bytes: 8 << 10,
            snapshot_chunk_bytes: 1 << 10,
            ..Tuning::default()
        },
        seed: 7,
        record_applied: false,
        hlc: Arc::new(zeta_core::hlc::Hlc::logical()),
        ack: Ack::Disk,
    };
    let ranges: Vec<_> = (0..RANGES)
        .map(|r| (r, Members::voters(vec![1, 2, 3])))
        .collect();
    let disk: Arc<dyn Vfs> = Arc::new(vfs.clone());
    let writer = Arc::new(InlineWriter::default());
    Store::open(&cfg, &ranges, disk.clone(), disk, writer).unwrap()
}

struct Cluster {
    nodes: BTreeMap<u64, (SimVfs, Store)>,
    /// A node that nothing reaches or leaves.
    down: Option<u64>,
    /// Chunks of snapshots get lost: every fetch asks again and again.
    lose_chunks: bool,
    /// The most log segments any node held after a step.
    most: u64,
}

impl Cluster {
    fn new() -> Cluster {
        let nodes = (1..=3).map(|n| {
            let vfs = SimVfs::new();
            let store = open(n, &vfs);
            (n, (vfs, store))
        });
        let mut c = Cluster {
            nodes: nodes.collect(),
            down: None,
            lose_chunks: false,
            most: 0,
        };
        for r in 0..RANGES {
            let l = c.leader(r);
            let sys = zeta_core::layout::system_ks(r);
            c.at(l, r).propose_install(&CatalogInstall {
                after: 0,
                version: 1,
                defs: vec![KeyspaceDef::new(sys + 1, KS, &[], true)],
            });
        }
        c.run(5);
        c
    }

    fn at(&mut self, n: u64, range: u32) -> store::Guard<'_> {
        let store = &mut self.nodes.get_mut(&n).unwrap().1;
        store.replica_mut(range).unwrap()
    }

    fn segments(&self, n: u64) -> u64 {
        let files = self.nodes[&n].0.list().unwrap();
        files.iter().filter(|f| f.starts_with("raft-")).count() as u64
    }

    /// One tick on every node, and every message it leads to.
    fn step(&mut self) {
        for (_, s) in self.nodes.values_mut() {
            for (_, mut x) in s.replicas_mut() {
                x.tick();
            }
        }
        loop {
            let (mut raft, mut peer) = (vec![], vec![]);
            for (n, (_, s)) in &mut self.nodes {
                for (r, mut x) in s.replicas_mut() {
                    x.handle_ready().unwrap();
                    let out = x.take_output();
                    raft.extend(out.messages.into_iter().map(|m| (*n, r, m)));
                    peer.extend(out.peer_messages.into_iter().map(|m| (*n, r, m)));
                }
                s.maintain().unwrap();
                while s.background_work().unwrap() {}
            }
            for n in 1..=3 {
                self.most = self.most.max(self.segments(n));
            }
            if raft.is_empty() && peer.is_empty() {
                return;
            }
            let down = self.down;
            let cut = |from: u64, to: u64| down == Some(from) || down == Some(to);
            for (from, r, m) in raft {
                if !cut(from, m.to) {
                    self.at(m.to, r).step(m);
                }
            }
            for (from, r, m) in peer {
                let lost = self.lose_chunks && matches!(m.kind, Some(Kind::Chunk(_)));
                if !cut(from, m.to) && !lost {
                    self.at(m.to, r).step_peer(m);
                }
            }
        }
    }

    fn run(&mut self, ticks: usize) {
        for _ in 0..ticks {
            self.step();
        }
    }

    /// The node leading the range, once one that is up does.
    fn leader(&mut self, range: u32) -> u64 {
        for _ in 0..500 {
            for n in 1..=3 {
                if self.down != Some(n) && self.at(n, range).has_lease() {
                    return n;
                }
            }
            self.step();
        }
        panic!("no leader of range {range}");
    }

    /// Write record `pk` of the range, without waiting for it.
    fn send(&mut self, range: u32, pk: u64, v: u8) {
        let l = self.leader(range);
        self.at(l, range).propose(Proposal::Write(vec![(
            1,
            Prepared::new(
                BatchOp::Write(WriteOp::Put {
                    keyspace: KS.into(),
                    pk: tuple![pk],
                    value: vec![v; 200],
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                }),
                None,
            ),
        )]));
    }

    fn read(&mut self, n: u64, range: u32, pk: u64) -> Option<u8> {
        let r = self.at(n, range).db().get(KS, &tuple![pk]).unwrap();
        r.map(|r| r.value[0])
    }

    /// `writes` to each of `ranges`, one to each at a time.
    fn load(&mut self, ranges: std::ops::Range<u32>, writes: u64) {
        for i in 0..writes {
            for r in ranges.clone() {
                self.send(r, i % 20, i as u8);
            }
            self.step();
        }
    }
}

/// What the log may hold past its limit: the segment being written, and what
/// was written since the last checkpoint.
const SLACK: u64 = 4;

/// Every range is busy and keeps its log for the same node, which is down.
// spec: R-STOR-5, R-LAT-3
#[test]
fn busy_ranges_share_one_limit() {
    let mut c = Cluster::new();
    c.down = Some(3);
    c.load(0..RANGES, 600);
    eprintln!("busy: at most {} segments", c.most);
    assert!(c.most <= LIMIT + SLACK, "{} segments", c.most);
    c.down = None;
    c.run(100);
    for r in 0..RANGES {
        assert_eq!(c.read(3, r, 19), Some(599u64 as u8), "range {r}");
    }
}

/// Every range keeps its log for a snapshot that never arrives.
// spec: R-STOR-5, R-LAT-3
#[test]
fn snapshots_on_their_way_share_one_limit() {
    let mut c = Cluster::new();
    c.down = Some(3);
    c.load(0..RANGES, 600);
    c.down = None;
    c.lose_chunks = true;
    c.run(20);
    c.most = 0;
    c.load(0..RANGES, 500);
    eprintln!("fetching: at most {} segments", c.most);
    assert!(c.most <= 2 * LIMIT + SLACK, "{} segments", c.most);
    c.lose_chunks = false;
    c.run(300);
    for r in 0..RANGES {
        assert_eq!(c.read(3, r, 19), Some(499u64 as u8), "range {r}");
    }
}

/// One range is busy; the others wrote little while a node was down. It gets
/// that from their logs when it comes back, and only the busy range's data
/// as a snapshot, though the log they share began long after their writes.
// spec: R-STOR-5
#[test]
fn a_quiet_range_sends_no_snapshot() {
    let mut c = Cluster::new();
    c.run(20);
    c.down = Some(3);
    c.load(1..RANGES, 1);
    c.load(0..1, 3000);
    eprintln!("quiet: at most {} segments", c.most);
    assert!(c.most <= LIMIT + SLACK, "{} segments", c.most);
    let before: Vec<u64> = (0..RANGES)
        .map(|r| c.at(3, r).snapshots_installed())
        .collect();
    // What the quiet ranges kept survives a crash of the others.
    let mut rng = SimRng::new(7);
    for n in 1..=2 {
        let (vfs, store) = c.nodes.remove(&n).unwrap();
        drop(store);
        let vfs = vfs.crash(&mut rng);
        let store = open(n, &vfs);
        c.nodes.insert(n, (vfs, store));
    }
    c.down = None;
    c.run(200);
    for r in 0..RANGES {
        let installed = c.at(3, r).snapshots_installed() - before[r as usize];
        eprintln!("range {r}: {installed} snapshots");
        assert_eq!(installed > 0, r == 0, "range {r}: {installed} snapshots");
        let (pk, v) = if r == 0 { (19, 2999u64 as u8) } else { (0, 0) };
        assert_eq!(c.read(3, r, pk), Some(v), "range {r}");
    }
}
