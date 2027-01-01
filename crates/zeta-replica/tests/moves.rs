//! Groups that leave a node and come back (R-REPL-4, E-0251): deleting a
//! replica, crashes halfway, and taking up another one of the same group.

use std::collections::BTreeMap;
use std::sync::Arc;

use zeta_core::catalog::KeyspaceDef;
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;
use zeta_core::*;
use zeta_replica::log::InlineWriter;
use zeta_replica::membership::{Members, SLOT_BITS};
use zeta_replica::raft::prelude::{Message, MessageType};
use zeta_replica::store::Store;
use zeta_replica::*;

const GROUP: u32 = 1;
const KS: &str = "k";

fn config(id: u64) -> ReplicaConfig {
    ReplicaConfig {
        id,
        members: Members::default(), // Each group's own.
        db: DbOptions {
            memtable_bytes: 4 << 10,
            max_frozen: 2,
            size_ratio: 3,
            cache_bytes: 64 << 10,
            ..DbOptions::default()
        },
        tuning: Tuning {
            checkpoint_bytes: 1 << 10,
            max_log_bytes: 3 << 10,
            segment_bytes: 1 << 10,
            max_msg_bytes: 2 << 10,
            // Deleting a replica takes many ticks.
            wipe_keys: 16,
            snapshot_chunk_bytes: 1 << 10,
            ..Tuning::default()
        },
        seed: 7,
        record_applied: false,
        hlc: Arc::new(zeta_core::hlc::Hlc::logical()),
        ack: Ack::Disk,
    }
}

fn open(id: u64, vfs: &SimVfs) -> Store {
    let members = if id < 1 << SLOT_BITS {
        Members::voters(vec![1, 2, 3])
    } else {
        Members::default()
    };
    Store::open(
        &config(id),
        &[(0, members.clone()), (GROUP, members)],
        Arc::new(vfs.clone()),
        Arc::new(vfs.clone()),
        Arc::new(InlineWriter::default()),
    )
    .unwrap()
}

struct Cluster {
    nodes: BTreeMap<u64, (SimVfs, Store)>,
    rng: SimRng,
    /// Crash this node while it installs a snapshot, after so many I/O
    /// operations.
    crash_installing: Option<(u64, u64)>,
    /// The last chunk of a snapshot has arrived somewhere.
    fetched: bool,
    /// Whether that install went through before the crash.
    installed: bool,
    /// Changes or drops (`false`) a Raft message on its way.
    network: Box<dyn Fn(&mut Message) -> bool>,
    /// A node that is so many ticks away from the others.
    far: Option<(u64, u64)>,
    /// How many ticks the link to it needs for each chunk of a snapshot. What is sent
    /// later waits.
    slow: u64,
    busy_until: u64,
    /// How many chunks were sent.
    chunks: usize,
    /// What is on its way to it or from it, by when it arrives.
    on_way: BTreeMap<(u64, u64), (u32, Mail)>,
    mails: u64,
    ticks: u64,
}

enum Mail {
    Raft(Message),
    Peer(zeta_proto::ipb::PeerMessage),
}

impl Mail {
    fn ends(&self) -> [u64; 2] {
        let (from, to) = match self {
            Mail::Raft(m) => (m.from, m.to),
            Mail::Peer(m) => (m.from, m.to),
        };
        [from, to].map(membership::slot_of)
    }
}

impl Cluster {
    fn new() -> Cluster {
        Cluster::with_spare(3)
    }

    /// `n` nodes, of which the first three founded the group, and the rest
    /// hold no replica of it.
    fn with_spare(n: u64) -> Cluster {
        let nodes = (1..=n).map(|n| {
            let vfs = SimVfs::new();
            let store = open(if n <= 3 { n } else { 0 }, &vfs);
            (n, (vfs, store))
        });
        let mut c = Cluster {
            nodes: nodes.collect(),
            rng: SimRng::new(7),
            crash_installing: None,
            fetched: false,
            installed: false,
            network: Box::new(|_| true),
            far: None,
            slow: 0,
            busy_until: 0,
            chunks: 0,
            on_way: BTreeMap::new(),
            mails: 0,
            ticks: 0,
        };
        let l = c.leader();
        let id = zeta_core::layout::FIRST_SHARD;
        c.at(l).propose_install(&CatalogInstall {
            after: 0,
            version: 1,
            defs: vec![KeyspaceDef::new(id, GROUP, KS, &[], true)],
        });
        c.run(5);
        c
    }

    fn at(&mut self, n: u64) -> store::Guard<'_> {
        let store = &mut self.nodes.get_mut(&n).unwrap().1;
        store.replica_mut(GROUP).unwrap()
    }

    /// One tick on every node, and every message it leads to.
    fn step(&mut self) {
        self.ticks += 1;
        for (_, s) in self.nodes.values_mut() {
            for (_, mut x) in s.replicas_mut() {
                x.tick();
            }
        }
        while let Some(e) = self.on_way.first_entry()
            && e.key().0 <= self.ticks
        {
            let (r, m) = e.remove();
            self.deliver(r, m);
        }
        loop {
            let (mut raft, mut peer) = (vec![], vec![]);
            for (n, (vfs, s)) in &mut self.nodes {
                if let Some((node, ops)) = self.crash_installing
                    && node == *n
                    && self.fetched
                {
                    self.crash_installing = None;
                    let id = s.replica(GROUP).unwrap().id();
                    vfs.arm_failure_all(ops);
                    // Whether it fails or not, nothing it sends leaves.
                    self.installed = s.replica(GROUP).unwrap().handle_ready().is_ok();
                    *vfs = vfs.crash(&mut self.rng);
                    *s = open(id, vfs);
                }
                for (r, mut x) in s.replicas_mut() {
                    x.handle_ready().unwrap();
                    let out = x.take_output();
                    raft.extend(out.messages.into_iter().map(|m| (r, m)));
                    peer.extend(out.peer_messages.into_iter().map(|m| (r, m)));
                }
                s.maintain().unwrap();
                while s.background_work().unwrap() {}
            }
            if raft.is_empty() && peer.is_empty() {
                return;
            }
            for (r, mut m) in raft {
                if r == GROUP && !(self.network)(&mut m) {
                    continue;
                }
                self.mail(r, Mail::Raft(m));
            }
            for (r, m) in peer {
                use zeta_proto::ipb::peer_message::Kind;
                self.fetched |= matches!(&m.kind, Some(Kind::Chunk(c)) if c.done);
                self.mail(r, Mail::Peer(m));
            }
        }
    }

    fn mail(&mut self, r: u32, m: Mail) {
        use zeta_proto::ipb::peer_message::Kind::Chunk;
        let chunk = matches!(&m, Mail::Peer(m) if matches!(m.kind, Some(Chunk(_))));
        self.chunks += usize::from(chunk);
        let Some((far, ticks)) = self.far.filter(|(n, _)| m.ends().contains(n)) else {
            return self.deliver(r, m);
        };
        let mut sent = self.ticks;
        if m.ends()[1] == far {
            sent = sent.max(self.busy_until) + if chunk { self.slow } else { 0 };
            self.busy_until = sent;
        }
        self.mails += 1;
        self.on_way.insert((sent + ticks, self.mails), (r, m));
    }

    fn deliver(&mut self, r: u32, m: Mail) {
        let Some((_, s)) = self.nodes.get_mut(&m.ends()[1]) else {
            return;
        };
        let mut x = s.replica_mut(r).unwrap();
        match m {
            Mail::Raft(m) => x.step(m),
            Mail::Peer(m) => x.step_peer(m),
        }
    }

    fn run(&mut self, ticks: usize) {
        for _ in 0..ticks {
            self.step();
        }
    }

    /// The node leading the group, once one does.
    fn leader(&mut self) -> u64 {
        for _ in 0..200 {
            let ids: Vec<u64> = self.nodes.keys().copied().collect();
            for n in ids {
                if self.at(n).has_lease() {
                    return n;
                }
            }
            self.step();
        }
        panic!("no leader");
    }

    fn put(&mut self, pk: u64, v: u8) {
        let l = self.leader();
        self.at(l).propose(Proposal::Write(vec![(
            1,
            Prepared::new(
                BatchOp::Write(WriteOp::Put {
                    keyspace: KS.into(),
                    pk: tuple![pk],
                    value: vec![v; 100],
                    keys: None,
                    cond: None,
                    ttl_ms: None,
                }),
                None,
            ),
        )]));
        // A leader far away waits for the others.
        let away = self.far.filter(|(n, _)| *n == l);
        self.run(2 + away.map_or(0, |(_, ticks)| 2 * ticks as usize));
        assert_eq!(self.read(l, pk), Some(v), "record {pk}");
    }

    fn read(&mut self, n: u64, pk: u64) -> Option<u8> {
        let r = self.at(n).db().get(KS, &tuple![pk]).unwrap();
        r.map(|r| r.value[0])
    }

    /// Propose a change to the group's members until its leader has
    /// applied it.
    fn change(&mut self, c: MemberChange) {
        for _ in 0..200 {
            let l = self.leader();
            let (voters, learners) = self.at(l).conf();
            let done = match c {
                MemberChange::AddLearner(id) => learners.contains(&id),
                MemberChange::Promote(id) => voters.contains(&id),
                MemberChange::Exchange(id, old) => voters.contains(&id) && learners.contains(&old),
                MemberChange::Swap(id, old) => voters.contains(&id) && !voters.contains(&old),
                MemberChange::Remove(id) => !voters.contains(&id) && !learners.contains(&id),
                MemberChange::Record => unreachable!("changes no member"),
            };
            if done {
                return;
            }
            if c == MemberChange::Remove(self.at(l).id()) {
                let to = self.at(l).transfer_target(<[u64]>::to_vec).unwrap();
                self.at(l).transfer_leader(to);
            }
            self.at(l).propose_conf_change(c, 0);
            self.run(3);
        }
        panic!("{c:?} never took effect");
    }

    /// Power loss on node `n`, and its restart with the arguments it had.
    fn crash(&mut self, n: u64) {
        let (vfs, store) = self.nodes.remove(&n).unwrap();
        drop(store);
        let vfs = vfs.crash(&mut self.rng);
        let store = open(n, &vfs);
        self.nodes.insert(n, (vfs, store));
    }
}

/// A node far away gets a replica of a group that is being written to, and then leads
/// it. The group writes more, in the time that its state takes with one round trip for each
/// chunk, than the leader keeps of the log: with one chunk under way at a time, the copy
/// would always come too late.
// spec: R-REPL-3, R-LAT-3
#[test]
fn a_node_far_away_takes_over_a_group_that_is_written_to() {
    let mut c = Cluster::with_spare(4);
    for pk in 0..600 {
        c.put(pk, 1);
    }
    // 200 ms each way.
    c.far = Some((4, 2));
    let new = 4 | 9 << SLOT_BITS;
    assert!(c.at(4).assign(new).unwrap());
    let l = c.leader();
    c.at(l)
        .propose_conf_change(MemberChange::AddLearner(new), 0);
    let start = c.ticks;
    let caught_up = |c: &mut Cluster| {
        let (l, x) = (c.leader(), c.at(4));
        let has = x.applied();
        drop(x);
        has > 0 && has + 30 > c.at(l).applied()
    };
    let mut pk = 0;
    while !caught_up(&mut c) {
        c.put(pk % 600, 2);
        pk += 1;
        assert!(c.ticks < start + 400, "it never catches up");
    }
    c.change(MemberChange::Promote(new));
    let l = c.leader();
    for _ in 0..50 {
        if c.at(4).has_lease() {
            break;
        }
        if c.at(l).has_lease() {
            c.at(l).transfer_leader(new);
        }
        c.run(10);
    }
    assert!(c.at(4).has_lease(), "it does not lead");
    c.put(1, 3);
    for pk in 2..600 {
        assert!(c.read(4, pk).is_some());
    }
}

/// Behind a slow link, a copy takes as long as the link needs for it. Hardly a chunk is
/// sent twice, and few are ahead of the heartbeats, so that the node knows its leader
/// all the while.
// spec: R-REPL-3, R-LAT-3
#[test]
fn a_slow_link_is_not_flooded_with_a_copy() {
    // Two and a half times as long as before a chunk is asked for again.
    for slow in [1, 2, 12] {
        let mut c = Cluster::with_spare(4);
        for pk in 0..400 {
            c.put(pk, 1);
        }
        (c.far, c.slow) = (Some((4, 1)), slow);
        let new = 4 | 9 << SLOT_BITS;
        assert!(c.at(4).assign(new).unwrap());
        let l = c.leader();
        c.at(l)
            .propose_conf_change(MemberChange::AddLearner(new), 0);
        let (start, mut longest) = (c.ticks, 0);
        while c.at(4).applied() == 0 {
            c.step();
            longest = longest.max(c.busy_until.saturating_sub(c.ticks));
            assert!(c.ticks < start + 4_000, "it never catches up");
        }
        let (took, sent) = (c.ticks - start, c.chunks as u64);
        // At least one waits, however slow the link is.
        assert!(longest <= 4 + 3 * slow, "{longest} ticks behind chunks");
        // 400 records of over 100 bytes, in chunks of 1 KiB.
        assert!((40..70).contains(&sent), "{sent} chunks");
        assert!(took <= 2 * sent * slow + 40, "{took} ticks for {sent}");
    }
}

/// A learner is to change places with a voter, and is lost before the group's leader
/// notices, as another voter is. The leader keeps the voter, or the group would be left
/// without a majority until one of the two is back.
// spec: R-REPL-4, R-PART-9
#[test]
fn no_vote_goes_to_a_learner_that_was_just_lost() {
    let mut c = Cluster::with_spare(4);
    let new = 4 | 9 << membership::SLOT_BITS;
    assert!(c.at(4).assign(new).unwrap());
    c.change(MemberChange::AddLearner(new));
    c.put(1, 1);
    c.run(10);
    let l = c.leader();
    let others: Vec<u64> = (1..=3).filter(|n| *n != l).collect();
    let (lost, healthy) = (others[0], others[1]);
    let swap = MemberChange::Exchange(new, healthy);
    c.network = Box::new(move |m| ![m.from, m.to].iter().any(|n| *n == lost || *n == new));
    for _ in 0..100 {
        assert!(!c.at(l).propose_conf_change(swap, 0));
        c.run(1);
    }
    c.put(2, 2);
    // With both back, they change places.
    c.network = Box::new(|_| true);
    c.change(swap);
    c.put(3, 3);
}

/// A node is lost, and before its group's leader notices, the group is to do
/// without another one. The leader keeps that, or the group would be left with
/// two voters, one of them gone, and never commit again (#169).
// spec: R-REPL-4, R-HA-1
#[test]
fn no_healthy_voter_goes_just_after_another_was_lost() {
    let mut c = Cluster::new();
    c.put(1, 1);
    let l = c.leader();
    let others: Vec<u64> = (1..=3).filter(|n| *n != l).collect();
    let (lost, healthy) = (others[0], others[1]);
    c.nodes.remove(&lost);
    assert!(c.at(l).matched(lost).is_some(), "the leader knows already");
    for _ in 0..50 {
        c.at(l)
            .propose_conf_change(MemberChange::Remove(healthy), 0);
        c.run(1);
    }
    assert_eq!(c.at(l).conf().0, [1, 2, 3]);
    c.put(1, 2);
    // The one that is gone can go.
    c.change(MemberChange::Remove(lost));
    c.put(1, 3);
}

/// A group leaves node 3, which deletes its replica, and comes back as
/// another. Whenever the node crashes meanwhile, the deleted replica takes
/// no part again, nothing stays of its state, and the new one holds every
/// record, those that never changed included.
// spec: R-REPL-4, R-STOR-3, R-PART-5
#[test]
fn a_group_leaves_a_node_and_comes_back() {
    let new = 3 | 9 << SLOT_BITS;
    let mut longest = 0;
    for crash_after in 0..16 {
        let mut c = Cluster::new();
        for pk in 0..40 {
            c.put(pk, 1);
        }
        c.change(MemberChange::Remove(3));
        assert_eq!(c.at(3).id(), 3);
        c.at(3).retire().unwrap();
        let mut ticks = 0;
        while !c.at(3).wiped() || ticks <= crash_after {
            if ticks == crash_after {
                c.crash(3);
            }
            let x = c.at(3);
            assert!(!x.active() && x.id() == 0 && x.last_id() == 3);
            assert_eq!(x.voters(), Vec::<u64>::new());
            assert_answers_nothing(x.db());
            longest = longest.max(if x.wiped() { 0 } else { ticks });
            drop(x);
            c.step();
            ticks += 1;
            assert!(ticks < 200, "crash after {crash_after}");
        }
        assert_eq!(c.at(3).db().resolved_ts().unwrap(), 0);
        assert!(c.at(3).db().catalog().by_name.is_empty());
        // The group goes on without it.
        c.put(0, 2);
        assert_eq!(c.at(3).db().applied_index(), 0);

        // Not as a replica that voted before, nor as one older than that.
        for old in [1, 3] {
            assert!(!c.at(3).assign(old).unwrap());
        }
        assert!(c.at(3).assign(new).unwrap());
        assert!(!c.at(3).assign(new + (1 << SLOT_BITS)).unwrap(), "one held");
        if crash_after % 2 == 0 {
            c.crash(3);
        }
        assert_eq!(c.at(3).id(), new);
        assert!(c.at(3).active());
        // Nor before its snapshot is in.
        assert_answers_nothing(c.at(3).db());
        c.change(MemberChange::AddLearner(new));
        c.run(20);
        c.change(MemberChange::Promote(new));
        c.run(20);
        for pk in 0..40 {
            assert_eq!(c.read(3, pk), Some(1 + u8::from(pk == 0)), "record {pk}");
        }
        // What the state says of itself is new too: a restart relies on it.
        let from = c.at(3).db().last_snapshot().unwrap().unwrap();
        assert!(from.0 > 0, "installed from a snapshot at {from:?}");
        // Compactions merge it with what was deleted.
        for i in 0..60 {
            c.put(100 + i % 7, 1);
        }
        assert_eq!(c.at(3).db().last_snapshot().unwrap(), Some(from));
        // It counts for a majority.
        let l = c.leader();
        let gone = if l == 1 { 2 } else { 1 };
        c.nodes.remove(&gone);
        c.put(1, 3);
        c.crash(3);
        c.run(20);
        assert_eq!(c.read(3, 1), Some(3));
        assert_eq!(c.at(3).id(), new);
    }
    assert!(longest > 8, "crashed only outside the deletion: {longest}");
}

/// No read finds anything out from what is left of a deleted replica, not
/// even that a record or keyspace is missing.
fn assert_answers_nothing(db: &Db) {
    let not_leader = |e: Error| matches!(e, Error::NotLeader { .. });
    let unresolved = |e: Error| matches!(e, Error::NotResolved { resolved: 0 });
    assert!(not_leader(db.get(KS, &tuple![1u64]).unwrap_err()));
    assert!(not_leader(
        db.get_many_ts(KS, &[tuple![1u64]], 100).unwrap_err()
    ));
    let scan = ScanRequest {
        keyspace: KS.into(),
        index: None,
        start: std::ops::Bound::Unbounded,
        end: std::ops::Bound::Unbounded,
        reverse: false,
        limit: 10,
        cursor: None,
        filters: vec![],
    };
    assert!(not_leader(db.scan(&scan).unwrap_err()));
    assert_eq!(db.resolved_ts().unwrap(), 0);
    for ts in [0, 1, u64::MAX] {
        assert!(unresolved(db.at(ts).map(|_| ()).unwrap_err()));
    }
    let feed = ChangesRequest {
        keyspace: KS.into(),
        start: std::ops::Bound::Unbounded,
        end: std::ops::Bound::Unbounded,
        from: ChangesFrom::Now,
        limit: 10,
        upto: None,
    };
    assert!(unresolved(db.changes(&feed).unwrap_err()));
}

/// Storage that fails, at any point of deleting a replica and taking up
/// another, leaves the node with one or the other, never with a replica
/// that forgot what it did.
// spec: R-REPL-4c, R-STOR-3
#[test]
fn a_failed_write_never_brings_a_deleted_replica_back() {
    let new = 3 | 9 << SLOT_BITS;
    let (mut undone, mut unassigned) = (0, 0);
    for ops in 0..24 {
        let mut c = Cluster::new();
        for pk in 0..40 {
            c.put(pk, 1);
        }
        c.change(MemberChange::Remove(3));
        let hard = |c: &mut Cluster| {
            let x = c.at(3);
            (x.term(), x.last_index())
        };
        let before = hard(&mut c);

        c.nodes[&3].0.arm_failure_all(ops);
        let done = c.at(3).retire().is_ok();
        c.crash(3);
        if c.at(3).active() {
            assert!(!done, "deleted, and back after {ops} operations");
            assert_eq!(hard(&mut c), before);
            undone += 1;
            c.at(3).retire().unwrap();
        }

        // A failure somewhere in deleting its records.
        c.nodes[&3].0.arm_failure_all(ops);
        let s = &mut c.nodes.get_mut(&3).unwrap().1;
        for _ in 0..40 {
            let mut x = s.replica_mut(GROUP).unwrap();
            x.tick();
            let failed = x.handle_ready().is_err();
            drop(x);
            if failed || s.maintain().is_err() || s.background_work().is_err() {
                break;
            }
        }
        c.crash(3);
        assert_eq!(c.at(3).id(), 0);
        assert_eq!(c.at(3).last_id(), 3);
        assert_answers_nothing(c.at(3).db());
        c.run(60);
        assert!(c.at(3).wiped(), "after {ops} operations");

        c.nodes[&3].0.arm_failure_all(ops);
        let done = c.at(3).assign(new).is_ok();
        c.crash(3);
        if !c.at(3).active() {
            assert!(!done, "taken up, and gone after {ops} operations");
            unassigned += 1;
            assert!(c.at(3).assign(new).unwrap());
        }
        assert_eq!(c.at(3).id(), new);
        c.change(MemberChange::AddLearner(new));
        c.run(20);
        for pk in 0..40 {
            assert_eq!(c.read(3, pk), Some(1), "record {pk}");
        }
    }
    assert!(undone > 0 && unassigned > 0, "{undone} {unassigned}");
}

/// Whoever waits on a replica that is deleted hears so: a write may have
/// been committed, a read was not served.
// spec: R-REPL-4c, R-API-5
#[test]
fn deleting_a_replica_answers_what_waits_on_it() {
    let mut c = Cluster::new();
    let l = c.leader();
    let mut x = c.at(l);
    x.propose(Proposal::Write(vec![(
        7,
        Prepared::new(
            BatchOp::Write(WriteOp::Delete {
                keyspace: KS.into(),
                pk: tuple![1u64],
                cond: None,
            }),
            None,
        ),
    )]));
    x.retire().unwrap();
    let out = x.take_output();
    let reply = out.replies.iter().find(|r| r.0 == 7).expect("answered");
    assert!(matches!(reply.2, Err(Error::Unavailable(_))), "{reply:?}");
    assert!(!x.is_leader() && !x.has_lease());
    let gate = x.read_gate();
    assert!(gate.open(0).is_none());
}

/// What still arrives for a deleted replica reaches neither the empty
/// place it left nor its successor.
// spec: R-REPL-4
#[test]
fn messages_to_a_deleted_replica_are_dropped() {
    let mut c = Cluster::new();
    c.change(MemberChange::Remove(3));
    c.at(3).retire().unwrap();
    let vote = |to: u64| {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgRequestVote);
        (m.from, m.to, m.term, m.index, m.log_term) = (2, to, 1_000, 1_000, 1_000);
        m
    };
    c.run(30);
    c.at(3).step(vote(3));
    assert_eq!(c.at(3).term(), 0, "no replica");
    assert!(c.at(3).assign(3 | 1 << SLOT_BITS).unwrap());
    c.at(3).step(vote(3));
    assert_eq!(c.at(3).term(), 0, "its successor");
}

/// A node that crashes anywhere in installing a snapshot still learns the
/// group's members from it: else the replica, made a voter later, would take
/// itself for the only one, and lead alone. Or, if the change that added it
/// comes after the snapshot, stop at every start.
// spec: R-REPL-4, R-HA-1, R-VER-6
#[test]
fn a_crash_while_installing_a_snapshot_keeps_the_members() {
    let new = 3 | 9 << SLOT_BITS;
    for write_after in [true, false] {
        let (mut early, mut installed) = (0, 0);
        for ops in 0..24 {
            let mut c = Cluster::new();
            for pk in 0..20 {
                c.put(pk, 1);
            }
            c.change(MemberChange::Remove(3));
            c.at(3).retire().unwrap();
            c.run(60);
            c.change(MemberChange::AddLearner(new));
            if write_after {
                // So that the snapshot is of a later index.
                c.put(0, 2);
            }
            assert!(c.at(3).assign(new).unwrap());
            c.fetched = false;
            c.crash_installing = Some((3, ops));
            for _ in 0..100 {
                if c.crash_installing.is_none() {
                    break;
                }
                c.step();
            }
            assert_eq!(c.crash_installing, None, "no snapshot came");
            let x = c.at(3);
            early += u32::from(!x.voters().is_empty() && x.db().applied_index() == 0);
            drop(x);
            installed += u32::from(c.installed);
            c.run(20);
            c.change(MemberChange::Promote(new));
            c.run(20);
            c.crash(3);
            c.run(20);
            assert_eq!(c.at(3).conf().0, vec![1, 2, new], "after {ops} operations");
            assert_eq!(c.read(3, 0), Some(1 + u8::from(write_after)));
        }
        assert!(early > 0, "never crashed with the members and no state");
        assert!(installed > 0, "never got to the end of the install");
    }
}

/// A replica that crashed with a snapshot's members and without its state
/// may next get a snapshot from a leader that has not applied the last of
/// those changes. It must then apply that change when it comes, not take it
/// for one its older members hold.
// spec: R-REPL-4, R-HA-1, R-VER-6
#[test]
fn members_known_early_do_not_hide_a_later_change() {
    let new = 4 | 9 << SLOT_BITS;
    let ghost = 5 | 1 << SLOT_BITS;
    let mut ran = 0;
    for ops in 0..24 {
        let mut c = Cluster::with_spare(4);
        c.change(MemberChange::AddLearner(new));
        c.run(5);
        // The leader commits and applies a change; the other two voters hold
        // it, but do not hear that it is committed.
        let l = c.leader();
        let before = c.at(l).last_index();
        c.network = Box::new(move |m| {
            if membership::slot_of(m.from) == l && membership::slot_of(m.to) != 4 {
                m.commit = m.commit.min(before);
            }
            true
        });
        c.at(l)
            .propose_conf_change(MemberChange::AddLearner(ghost), 0);
        c.step();
        assert!(c.at(l).conf().1.contains(&ghost));
        let others: Vec<u64> = (1..=3).filter(|n| *n != l).collect();
        for &n in &others {
            assert!(!c.at(n).conf().1.contains(&ghost));
            assert!(c.at(n).last_index() > before);
        }
        // The new replica crashes with that leader's members only.
        c.fetched = false;
        c.crash_installing = Some((4, ops));
        assert!(c.at(4).assign(new).unwrap());
        for _ in 0..100 {
            if c.crash_installing.is_none() {
                break;
            }
            c.step();
        }
        assert_eq!(c.crash_installing, None, "no snapshot came");
        let x = c.at(4);
        let early = x.conf().1.contains(&ghost) && x.db().applied_index() == 0;
        drop(x);
        if !early {
            continue;
        }
        ran += 1;
        // The next leader cannot commit yet, so its snapshot is older.
        c.nodes.remove(&l);
        c.network = Box::new(|m| {
            m.get_msg_type() != MessageType::MsgAppendResponse || membership::slot_of(m.from) == 4
        });
        for _ in 0..200 {
            if c.at(4).db().applied_index() > 0 {
                break;
            }
            c.step();
        }
        assert!(c.at(4).db().applied_index() > 0, "no second snapshot");
        assert!(!c.at(4).conf().1.contains(&ghost), "it was not older");
        c.network = Box::new(|_| true);
        c.run(30);
        let b = c.leader();
        let conf = c.at(b).conf();
        assert!(conf.1.contains(&ghost));
        assert_eq!(c.at(4).conf(), conf, "after {ops} operations");
        c.crash(4);
        assert_eq!(c.at(4).conf(), conf);
    }
    assert!(ran > 0, "never crashed with the members and no state");
}

/// A group that comes back to a node starts from a snapshot no older than
/// what the node had: the deletions left from then would hide records of an
/// older one, and entries that depend on those records would do something
/// else than on the other nodes.
// spec: R-REPL-4c, R-STOR-3, R-VER-6
#[test]
fn a_group_comes_back_no_older_than_it_left() {
    let (spare, new) = (4 | 9 << SLOT_BITS, 3 | 9 << SLOT_BITS);
    let mut c = Cluster::with_spare(4);
    c.put(1, 1);
    // The leader makes a snapshot, and keeps it a while for whoever asks.
    assert!(c.at(4).assign(spare).unwrap());
    c.change(MemberChange::AddLearner(spare));
    c.run(5);
    let l = c.leader();
    let pinned = c.at(l).db().pinned_snapshot().unwrap();
    // Record 2, only if record 1 is there; then delete record 1.
    let put = WriteOp::Put {
        keyspace: KS.into(),
        pk: tuple![2u64],
        value: vec![1],
        keys: None,
        cond: None,
        ttl_ms: None,
    };
    let txn = Txn {
        conditions: vec![TxnCondition {
            keyspace: KS.into(),
            target: Target::Pk(tuple![1u64]),
            cond: Condition::Exists,
        }],
        ops: vec![put],
    };
    let delete = WriteOp::Delete {
        keyspace: KS.into(),
        pk: tuple![1u64],
        cond: None,
    };
    for op in [BatchOp::Txn(txn), BatchOp::Write(delete)] {
        c.at(l)
            .propose(Proposal::Write(vec![(1, Prepared::new(op, None))]));
        c.run(3);
    }
    assert_eq!((c.read(3, 1), c.read(3, 2)), (None, Some(1)));
    let left_at = c.at(3).db().applied_index();
    c.change(MemberChange::Remove(3));
    c.at(3).retire().unwrap();
    while !c.at(3).wiped() {
        c.step();
    }
    assert!(c.at(3).db().wiped_at().unwrap() >= left_at);
    assert_eq!(c.at(l).db().pinned_snapshot(), Some(pinned), "still kept");
    assert!(c.at(3).assign(new).unwrap());
    // It remembers after a restart too.
    c.crash(3);
    c.change(MemberChange::AddLearner(new));
    c.run(20);
    assert_eq!((c.read(3, 1), c.read(3, 2)), (None, Some(1)));
    let (from, _) = c.at(3).db().last_snapshot().unwrap().unwrap();
    assert!(from >= left_at, "from {from}, was at {left_at}");
    assert_eq!(c.at(3).db().wiped_at().unwrap(), 0);
}

/// The version of the placement that the members follow is durable, travels
/// in snapshots, and keeps a leader with an older table from changing them.
// spec: R-PART-7, R-REPL-4
#[test]
fn members_follow_no_older_placement() {
    let spare = 4 | 9 << SLOT_BITS;
    let mut c = Cluster::with_spare(4);
    let l = c.leader();
    let members = c.at(l).conf();
    assert!(!c.at(l).propose_conf_change(MemberChange::Record, 0));
    assert!(c.at(l).propose_conf_change(MemberChange::Record, 9));
    c.run(3);
    let follows = |c: &mut Cluster, n: u64| {
        let x = c.at(n);
        (x.conf_placed(), x.conf())
    };
    for n in 1..=3 {
        assert_eq!(follows(&mut c, n), (9, members.clone()));
        c.crash(n);
        assert_eq!(follows(&mut c, n), (9, members.clone()));
    }
    let l = c.leader();
    for (change, placed) in [
        (MemberChange::Record, 9),
        (MemberChange::AddLearner(spare), 8),
        (MemberChange::Remove(if l == 1 { 2 } else { 1 }), 8),
    ] {
        assert!(!c.at(l).propose_conf_change(change, placed), "{change:?}");
    }
    assert!(c.at(4).assign(spare).unwrap());
    assert!(
        c.at(l)
            .propose_conf_change(MemberChange::AddLearner(spare), 9)
    );
    c.run(20);
    assert_eq!(follows(&mut c, 4), (9, (members.0, vec![spare])));
}

/// A follower gets both halves of a swap in one append, and a power loss keeps
/// them but not the commit index that came along, which is written after them.
/// Cut off with the voter that is out, it does not become a second leader by the
/// members from before: a change that another one follows is committed.
// spec: R-REPL-3, R-REPL-4, R-STOR-3
#[test]
fn halves_of_a_swap_without_their_commit_index_elect_no_second_leader() {
    let new = 4 | 9 << SLOT_BITS;
    let mut c = Cluster::with_spare(4);
    c.put(1, 1);
    if c.leader() != 1 {
        let l = c.leader();
        c.at(l).transfer_leader(1);
        c.run(3);
    }
    assert!(c.at(4).assign(new).unwrap());
    c.change(MemberChange::AddLearner(new));
    c.run(10);
    assert!(c.at(1).is_leader());
    // Node 2 is behind while the others carry the swap out.
    let known = c.at(2).committed();
    c.network = Box::new(|m| m.to != 2);
    assert!(c.at(1).propose_conf_change(MemberChange::Swap(new, 3), 0));
    c.run(6);
    assert_eq!(c.at(1).conf(), (vec![1, 2, new], vec![]));
    let end = c.at(1).last_index();
    c.network = Box::new(move |m| {
        if m.to == 2 {
            m.commit = m.commit.min(known);
        }
        true
    });
    c.run(6);
    assert_eq!(c.at(2).last_index(), end);
    assert_eq!(c.at(2).committed(), known);
    c.crash(2);
    c.network = Box::new(|m| {
        (membership::slot_of(m.to) % 3 == 1) == (membership::slot_of(m.from) % 3 == 1)
    });
    for v in 2..5 {
        c.put(1, v);
    }
    for _ in 0..200 {
        c.run(1);
        assert!(!c.at(2).is_leader() && !c.at(3).is_leader());
    }
    c.network = Box::new(|_| true);
    c.run(100);
    c.put(1, 5);
    c.run(5);
    let l = c.leader();
    assert_eq!(c.read(l, 1), Some(5));
    assert_eq!(c.at(2).conf(), (vec![1, 2, new], vec![]));
}

/// A new voter takes the place of another in one step. Whichever moment that
/// has reached, the group goes on without the nodes of both, which one zone
/// may hold; and if instead the leader is lost, or restarts, the next one
/// finishes it.
// spec: R-REPL-4, R-PART-7, R-HA-1
#[test]
fn a_swap_of_two_voters_survives_any_failure_its_group_does() {
    let new = 4 | 9 << SLOT_BITS;
    let (mut halfway, mut outgoing) = (0, 0);
    for after in 0..5 {
        for lost in ["both", "leader", "none", "handed over"] {
            let mut c = Cluster::with_spare(4);
            c.put(1, 1);
            if c.leader() == 3 {
                c.at(3).transfer_leader(1);
                c.run(3);
            }
            assert!(c.at(4).assign(new).unwrap());
            c.change(MemberChange::AddLearner(new));
            c.run(10);
            let l = c.leader();
            assert_ne!(l, 3);
            assert!(!c.at(l).propose_conf_change(MemberChange::Swap(new, l), 0));
            assert!(c.at(l).propose_conf_change(MemberChange::Swap(new, 3), 0));
            c.run(after);
            let joint = c.at(l).conf().0.len() == 4;
            halfway += u32::from(joint);
            if joint {
                assert!(!c.at(l).propose_conf_change(MemberChange::Remove(3), 0));
                assert!(!c.at(l).conf_settled());
            }
            match lost {
                "both" => {
                    c.nodes.remove(&3);
                    c.nodes.remove(&4);
                }
                "leader" => {
                    c.nodes.remove(&l);
                }
                // The one going may lead halfway, and finishes it.
                "handed over" => {
                    c.at(l).transfer_leader(3);
                    for _ in 0..40 {
                        c.run(1);
                        let x = c.at(3);
                        outgoing += u32::from(x.is_leader() && x.conf().0.len() == 4);
                    }
                    // Too late, and it has no lease for the rest of its term.
                    if c.at(l).is_leader() {
                        c.crash(l);
                    }
                }
                _ => {
                    c.crash(l);
                    assert_eq!(c.at(l).conf().0.len() == 4, joint, "recorded");
                }
            }
            for v in 2..5 {
                c.put(1, v);
            }
            c.run(20);
            let now = c.leader();
            // A change that no majority had when the leader was lost may be
            // gone.
            if after > 0 {
                assert_eq!(c.at(now).conf(), (vec![1, 2, new], vec![]));
            }
            c.put(2, 7);
            assert_eq!(c.read(now, 1), Some(4));
        }
    }
    assert!(halfway > 0, "never seen between the two");
    assert!(outgoing > 0, "the one going never led");
}
