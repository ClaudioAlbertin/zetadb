//! How a node finds its place when it starts: it founds the cluster,
//! joins it, or takes up the data it has (E-0114).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use zeta_core::Error;
use zeta_proto::ipb::node_frame::Body;
use zeta_proto::ipb::peer_probe_reply::State;
use zeta_proto::{self as wire, ipb};
use zeta_replica::membership::{SLOT_BITS, slot_of};

use crate::config::Config;
use crate::ctx::Ctx;
use crate::datadir::{has_data, write_file};
use crate::net::{decode_node_frame, dial_peer, node_frame, read_frame};
use crate::unavailable;

/// How long an announcement counts: a joining node repeats it every
/// second until it is settled.
pub(crate) const ANNOUNCE_TTL: Duration = Duration::from_secs(5);

/// What a cluster is founded with: from it follows who votes in each group
/// (`founding_members`), so all founders must found it with the same.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Founding {
    pub(crate) slots: BTreeSet<u64>,
    pub(crate) factor: usize,
    /// Every group, the meta group included.
    pub(crate) groups: u32,
}

impl Founding {
    fn of(cfg: &Config) -> Founding {
        Founding {
            slots: cfg.slots().into_iter().collect(),
            factor: cfg.replication_factor,
            groups: cfg.founding_groups(),
        }
    }

    /// What the node that answered so founds the cluster with, or would.
    fn of_reply(r: &ipb::PeerProbeReply) -> Founding {
        Founding {
            slots: r.founders.iter().copied().collect(),
            factor: r.replication_factor as usize,
            groups: r.groups,
        }
    }

    /// The answer to a probe of a node that founds the cluster like this,
    /// or would.
    pub(crate) fn reply(&self, state: State, id: u64, removed: bool) -> ipb::PeerProbeReply {
        ipb::PeerProbeReply {
            state: state as i32,
            id,
            founders: self.slots.iter().copied().collect(),
            removed,
            replication_factor: self.factor as u32,
            groups: self.groups,
        }
    }

    fn is_that_of(&self, r: &ipb::PeerProbeReply) -> bool {
        self.slots.iter().eq(&r.founders)
            && self.factor as u32 == r.replication_factor
            && self.groups == r.groups
    }
}

/// Which replica a node is, and if it founded the cluster, with what.
pub(crate) struct Identity {
    pub(crate) id: u64,
    pub(crate) founding: Founding,
}

/// What a node with empty data does after asking its peers (E-0114).
#[derive(Debug, PartialEq, Eq)]
enum Start {
    /// Found the cluster with these: no peer belongs to a formed one, and
    /// every peer answered, so every founder sees the same.
    Found(Founding),
    /// Join the formed cluster some peer belongs to, as a new replica.
    Join,
    /// Ask again: some peer did not answer, or was started with other
    /// settings, which are still being changed; or this node is to join the
    /// cluster that others found.
    Wait,
}

/// What each peer answered, by its slot.
type Replies = BTreeMap<u64, Option<ipb::PeerProbeReply>>;

/// From the peers' answers, what node `slot` does, which would found the
/// cluster with `mine`; `any_groups` if its settings name no number of groups.
fn decide_start(slot: u64, answers: &Replies, mine: &Founding, any_groups: bool) -> Start {
    let replies: Vec<_> = answers.values().flatten().collect();
    let in_state = |s: State| replies.iter().filter(move |r| r.state() == s);
    if in_state(State::Formed).next().is_some() {
        return Start::Join;
    }
    // What another node recorded holds, even if the peers in the settings
    // changed since: that node will go by nothing else.
    let (of, state) = match in_state(State::Founding).next() {
        Some(r) => (Founding::of_reply(r), State::Founding),
        None => (mine.clone(), State::Empty),
    };
    let agree = of.factor == mine.factor
        && (any_groups || of.groups == mine.groups)
        && in_state(state).all(|r| of.is_that_of(r));
    // Every founder: one that does not answer may know of a vote this node
    // gave and forgot.
    let answered = |s: &u64| *s == slot || matches!(answers.get(s), Some(Some(_)));
    // One the founders do not count on joins them once the cluster formed.
    if agree && of.slots.contains(&slot) && of.slots.iter().all(answered) {
        Start::Found(of)
    } else {
        Start::Wait
    }
}

/// The file that says which replica this node is, on its first line, and
/// then what the cluster was founded with, if it did: the replication factor,
/// `replicas`, the number of `groups`, the meta group included, and the slots
/// of all `founders`.
pub(crate) const NODE_FILE: &str = "NODE";

/// Read [`NODE_FILE`]'s text; `None` if it is not one.
fn parse_node_file(text: &str, cfg: &Config) -> Option<Identity> {
    let mut lines = text.lines();
    let id = lines.next()?.trim().parse().ok()?;
    let mut founding = Founding::of(cfg);
    for line in lines {
        match line.split_once(' ')? {
            ("replicas", n) => founding.factor = n.parse().ok()?,
            ("groups", n) => founding.groups = n.parse().ok().filter(|n| *n > 1)?,
            ("founders", slots) => {
                let slots = slots.split(' ').map(|s| s.parse().ok());
                founding.slots = slots.collect::<Option<_>>()?;
            }
            _ => return None,
        }
    }
    Some(Identity { id, founding })
}

/// Which replica this node is: read from its data, or for empty data decided
/// with its peers and recorded (E-0114). While deciding, the node answers
/// its peers' probes from `listener`.
///
/// A founder goes on only once every founder has recorded that it is one,
/// with the same settings (E-0259). Until then none of them votes, so the
/// cluster has not formed, and one that starts late founds it too. Were it to
/// join instead, a group placed on it and another late node would lack a
/// majority for good.
pub(crate) async fn identity(cfg: &Config, listener: &TcpListener) -> Result<Identity, Error> {
    let path = cfg.data.join(NODE_FILE);
    let recorded = match std::fs::read_to_string(&path) {
        Ok(s) => Some(parse_node_file(&s, cfg).ok_or_else(|| {
            Error::Corruption(format!("{} does not say which replica", path.display()))
        })?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(unavailable(e)),
    };
    let me = match recorded {
        Some(me) if slot_of(me.id) != cfg.id => {
            return Err(Error::InvalidArgument(format!(
                "the data in {} is node {}'s, not node {}'s",
                cfg.data.display(),
                slot_of(me.id),
                cfg.id
            )));
        }
        Some(me) => me,
        // Data from before replica ids keeps id = slot, and is not marked: if
        // only its log directory survived, the store refuses it, and the
        // node must not be recorded under an id.
        None if has_data(cfg) => {
            return Ok(Identity {
                id: cfg.id,
                founding: Founding::of(cfg),
            });
        }
        None => {
            let me = decide(cfg, listener).await?;
            let mut text = format!("{}\n", me.id);
            if me.id == cfg.id {
                let Founding {
                    slots,
                    factor,
                    groups,
                } = &me.founding;
                let slots: Vec<String> = slots.iter().map(u64::to_string).collect();
                let slots = slots.join(" ");
                text += &format!("replicas {factor}\ngroups {groups}\nfounders {slots}\n");
            }
            write_file(&cfg.data, NODE_FILE, &text)?;
            me
        }
    };
    // With data, it waited for them before. One alone has none to wait for,
    // and whoever connects is a client, for the server to answer.
    let alone = me.founding.slots.iter().all(|s| *s == cfg.id);
    if me.id == cfg.id && !alone && !has_data(cfg) {
        let reply = me.founding.reply(State::Founding, me.id, false);
        while_answering(listener, reply, every_founder(cfg, &me.founding)).await?;
    }
    Ok(me)
}

/// Whether a node with empty data founds the cluster or joins it, and as
/// which replica.
async fn decide(cfg: &Config, listener: &TcpListener) -> Result<Identity, Error> {
    let mine = Founding::of(cfg);
    // A node alone, or a cluster decided with the peers.
    if cfg.peers.len() <= 1 {
        return Ok(Identity {
            id: cfg.id,
            founding: mine,
        });
    }
    let reply = mine.reply(State::Empty, 0, false);
    match while_answering(listener, reply, probe_until_decided(cfg, &mine)).await {
        Start::Found(founding) => {
            tracing::info!(node = cfg.id, "founding the cluster");
            let room = (founding.groups as usize - 1) * founding.factor;
            if founding.slots.len() > room {
                tracing::warn!(
                    nodes = founding.slots.len(),
                    holding_data = room,
                    "more nodes than replicas: some hold no data until there are more groups"
                );
            }
            Ok(Identity {
                id: cfg.id,
                founding,
            })
        }
        // Invariant: it does not return before there is something to do.
        Start::Wait => unreachable!("still waiting for the peers"),
        Start::Join => {
            use std::hash::BuildHasher;
            let r = std::collections::hash_map::RandomState::new().hash_one(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos()),
            );
            // A 32-bit incarnation, never 0: ids stay readable, and a
            // slot's replicas collide with odds of one in two billion.
            let id = cfg.id | (u64::from(r as u32) | 1) << SLOT_BITS;
            tracing::info!(
                node = cfg.id,
                replica = id,
                "data is empty and the cluster exists: joining as a new replica"
            );
            Ok(Identity { id, founding: mine })
        }
    }
}

/// What an empty or founding node asks its peers.
fn question(cfg: &Config) -> ipb::PeerProbe {
    ipb::PeerProbe {
        slot: cfg.id,
        id: 0,
        joining: false,
        addr: String::new(),
    }
}

/// How often a node waiting for its peers asks them again. Short at first:
/// nodes starting together decide within moments of each other.
struct Pause(Duration);

impl Pause {
    fn new() -> Pause {
        Pause(Duration::from_millis(20))
    }

    async fn wait(&mut self) {
        tokio::time::sleep(self.0).await;
        self.0 = (self.0 * 2).min(Duration::from_secs(1));
    }
}

/// Ask every peer until they agree this node, empty and undecided, should
/// found the cluster or join it.
async fn probe_until_decided(cfg: &Config, mine: &Founding) -> Start {
    let ask = question(cfg);
    let others = cfg.peers.iter().filter(|(slot, _)| **slot != cfg.id);
    let (slots, addrs): (Vec<u64>, Vec<String>) = others.map(|(s, a)| (*s, a.clone())).unzip();
    let began = Instant::now();
    // How many had answered when it last said so.
    let mut said = None;
    let mut pause = Pause::new();
    loop {
        let replies = probe_all(&addrs, &ask).await;
        let replies: Replies = slots.iter().copied().zip(replies).collect();
        match decide_start(cfg.id, &replies, mine, cfg.groups == 0) {
            Start::Wait => {
                let n = replies.values().flatten().count();
                let differ = replies.values().flatten().filter(|r| !mine.is_that_of(r));
                if began.elapsed() >= Duration::from_secs(10) && said != Some(n) {
                    tracing::warn!(
                        node = cfg.id,
                        answered = n,
                        peers = replies.len(),
                        other_settings = differ.count(),
                        "waiting for every peer, started with the same peers, \
                         --groups and --replication-factor, before founding the cluster"
                    );
                    said = Some(n);
                }
                pause.wait().await;
            }
            d => return d,
        }
    }
}

/// Whether every founder but this node, which founds the cluster with `mine`,
/// is known to have recorded the same: each says so, or one of them that the
/// cluster has formed, as it waited for them too. Else, those that did not.
/// An error if one belongs to a cluster founded otherwise: two groups of
/// founders must not both go on.
fn founders_ready(answers: &Replies, mine: &Founding) -> Result<BTreeSet<u64>, Error> {
    let mut late = BTreeSet::new();
    let mut formed = false;
    for (slot, r) in answers {
        // A founder, not one that joined since: that knows only its settings.
        let founder = r.as_ref().filter(|r| r.id == *slot);
        match founder.map(|r| (r.state(), mine.is_that_of(r))) {
            Some((State::Founding, true)) => {}
            Some((State::Formed, true)) => formed = true,
            Some((State::Formed, false)) => {
                return Err(Error::InvalidArgument(format!(
                    "node {slot} founded a cluster with other nodes or settings than \
                     this one was to; start this one with an empty data directory to \
                     join it"
                )));
            }
            _ => {
                late.insert(*slot);
            }
        }
    }
    Ok(if formed { BTreeSet::new() } else { late })
}

/// Wait until [`founders_ready`].
async fn every_founder(cfg: &Config, mine: &Founding) -> Result<(), Error> {
    let ask = question(cfg);
    // One without an address does not answer.
    let others: Vec<u64> = mine
        .slots
        .iter()
        .copied()
        .filter(|s| *s != cfg.id)
        .collect();
    let addr = |s: &u64| cfg.peers.get(s).cloned().unwrap_or_default();
    let addrs: Vec<String> = others.iter().map(addr).collect();
    let began = Instant::now();
    let mut said = BTreeSet::new();
    let mut pause = Pause::new();
    loop {
        let replies = probe_all(&addrs, &ask).await;
        let late = founders_ready(&others.iter().copied().zip(replies).collect(), mine)?;
        if late.is_empty() {
            return Ok(());
        }
        if began.elapsed() >= Duration::from_secs(10) && said != late {
            tracing::warn!(
                node = cfg.id,
                waiting_for = ?late,
                "waiting for the other nodes that found the cluster, started with the \
                 same --groups and --replication-factor"
            );
            said = late;
        }
        pause.wait().await;
    }
}

/// Wait for `until`, answering peers' probes with `reply` meanwhile.
async fn while_answering<T>(
    listener: &TcpListener,
    reply: ipb::PeerProbeReply,
    until: impl Future<Output = T>,
) -> T {
    tokio::pin!(until);
    // Each answer is a task of its own, at most 64 at once.
    let answering = Arc::new(tokio::sync::Semaphore::new(64));
    loop {
        tokio::select! {
            d = &mut until => return d,
            a = listener.accept() => {
                if let (Ok((stream, _)), Ok(permit)) = (a, answering.clone().try_acquire_owned()) {
                    let reply = reply.clone();
                    tokio::spawn(async move {
                        answer_probe(stream, |_| reply).await;
                        drop(permit);
                    });
                }
            }
        }
    }
}

/// Ask every address at once; the replies in the addresses' order.
pub(crate) async fn probe_all(
    addrs: &[String],
    ask: &ipb::PeerProbe,
) -> Vec<Option<ipb::PeerProbeReply>> {
    let mut set = tokio::task::JoinSet::new();
    for (i, a) in addrs.iter().enumerate() {
        let (a, ask) = (a.clone(), ask.clone());
        set.spawn(async move { (i, probe_peer(&a, &ask).await) });
    }
    let mut out = vec![None; addrs.len()];
    while let Some(r) = set.join_next().await {
        if let Ok((i, reply)) = r {
            out[i] = reply;
        }
    }
    out
}

/// Ask one peer; `None` if it does not answer within two seconds.
async fn probe_peer(addr: &str, ask: &ipb::PeerProbe) -> Option<ipb::PeerProbeReply> {
    let exchange = async {
        let mut s = dial_peer(addr).await.ok()?;
        let mut buf = BytesMut::new();
        wire::encode_frame(&mut buf, &node_frame(Body::Probe(ask.clone())));
        s.write_all(&buf).await.ok()?;
        let body = read_frame(&mut s, |_| MAX_PROBE_FRAME).await?;
        match decode_node_frame(body)? {
            Body::ProbeReply(r) => Some(r),
            _ => None,
        }
    };
    tokio::time::timeout(Duration::from_secs(2), exchange)
        .await
        .ok()
        .flatten()
}

/// Answer one probe on `stream` with `reply`, then close. Anything else
/// on the connection closes it.
async fn answer_probe(
    mut stream: TcpStream,
    reply: impl FnOnce(&ipb::PeerProbe) -> ipb::PeerProbeReply,
) {
    let read = read_frame(&mut stream, |_| MAX_PROBE_FRAME);
    let Ok(Some(body)) = tokio::time::timeout(Duration::from_secs(2), read).await else {
        return;
    };
    if let Some(Body::Probe(ask)) = decode_node_frame(body) {
        let _ = send_probe_reply(&mut stream, reply(&ask)).await;
    }
}

pub(crate) async fn send_probe_reply(
    stream: &mut TcpStream,
    reply: ipb::PeerProbeReply,
) -> Option<()> {
    let mut buf = BytesMut::new();
    wire::encode_frame(&mut buf, &node_frame(Body::ProbeReply(reply)));
    stream.write_all(&buf).await.ok()
}

/// The largest hello, probe or probe reply accepted.
pub(crate) const MAX_PROBE_FRAME: usize = 1024;

/// A node that joined tells its peers it is there, and where: once a second
/// until it is settled in every group it is to hold ([`Ctx::unsettled`]),
/// then every ten seconds (E-0114).
pub(crate) async fn announce(ctx: Arc<Ctx>) {
    let ask = ipb::PeerProbe {
        slot: ctx.cfg.id,
        id: ctx.id,
        joining: true,
        addr: ctx.cfg.peers.get(&ctx.cfg.id).cloned().unwrap_or_default(),
    };
    let addrs: Vec<String> = ctx
        .cfg
        .peers
        .iter()
        .filter(|(slot, _)| **slot != ctx.cfg.id)
        .map(|(_, a)| a.clone())
        .collect();
    while !ctx.removed.load(Ordering::Acquire) {
        probe_all(&addrs, &ask).await;
        // This node's own leaders learn of it too.
        ctx.probe_reply(&ask, false);
        // Once settled, still now and then: a peer that restarts with the
        // arguments it had before the cluster grew learns the address again.
        let pause = if ctx.unsettled().is_none() { 10 } else { 1 };
        tokio::time::sleep(Duration::from_secs(pause)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn founding(slots: &[u64]) -> Founding {
        Founding {
            slots: slots.iter().copied().collect(),
            factor: 3,
            groups: 13,
        }
    }

    /// A node with empty data founds the cluster only when every peer
    /// answered and none belongs to a formed cluster; it joins as soon as
    /// any peer does.
    // spec: R-REPL-4a, R-K8S-6
    #[test]
    fn empty_data_founds_only_with_every_peer() {
        let mine = [1, 2, 3];
        let r = |s: State, slots: &[u64]| Some(founding(slots).reply(s, 0, false));
        let d = |replies: &[Option<ipb::PeerProbeReply>]| {
            // Nodes 1 and 2.
            let replies = (1..).zip(replies.iter().cloned()).collect();
            decide_start(3, &replies, &founding(&mine), false)
        };
        assert_eq!(
            d(&[r(State::Empty, &mine), r(State::Founding, &mine)]),
            Start::Found(founding(&mine))
        );
        assert_eq!(d(&[r(State::Empty, &mine), None]), Start::Wait);
        assert_eq!(d(&[r(State::Founding, &mine), None]), Start::Wait);
        assert_eq!(d(&[None, r(State::Formed, &[])]), Start::Join);
        assert_eq!(
            d(&[r(State::Founding, &mine), r(State::Formed, &[])]),
            Start::Join
        );
        assert_eq!(
            d(&[r(State::Empty, &[1, 2, 3, 4]), r(State::Empty, &mine)]),
            Start::Wait
        );
        // The same for the replication factor and the number of groups.
        for other in [
            Founding {
                factor: 2,
                ..founding(&mine)
            },
            Founding {
                groups: 7,
                ..founding(&mine)
            },
        ] {
            let r = |s| Some(other.reply(s, 0, false));
            let same = Some(founding(&mine).reply(State::Empty, 0, false));
            assert_eq!(d(&[r(State::Empty), same.clone()]), Start::Wait);
            assert_eq!(d(&[r(State::Founding), same]), Start::Wait);
        }
        // Once the cluster formed, its own factor counts, not the settings.
        let two = Founding {
            factor: 2,
            ..founding(&mine)
        };
        let formed = Some(two.reply(State::Formed, 1, false));
        assert_eq!(d(&[formed, None]), Start::Join);
    }

    /// The peers changed before the cluster formed: what a founder recorded
    /// counts, for the nodes it names and for those it does not.
    // spec: R-REPL-4a
    #[test]
    fn a_recorded_founding_holds() {
        let was = founding(&[1, 2, 3]);
        let now = founding(&[1, 2, 3, 4]);
        let one = Some(was.reply(State::Founding, 1, false));
        let empty = Some(now.reply(State::Empty, 0, false));
        let d = |slot, replies: &[(u64, Option<ipb::PeerProbeReply>)]| {
            decide_start(slot, &replies.iter().cloned().collect(), &now, false)
        };
        let known = [(1, one.clone()), (2, empty.clone())];
        // With no number of groups in its settings, it takes the recorded one.
        let five = Founding {
            groups: 5,
            ..now.clone()
        };
        let any = |any| decide_start(3, &known.iter().cloned().collect(), &five, any);
        assert_eq!(any(true), Start::Found(was.clone()));
        assert_eq!(any(false), Start::Wait);
        // Node 4, which is not a founder, need not be up.
        assert_eq!(d(3, &known), Start::Found(was));
        assert_eq!(
            d(4, &[known.as_slice(), &[(3, empty)]].concat()),
            Start::Wait
        );
        assert_eq!(d(3, &[(1, one.clone()), (2, None)]), Start::Wait);
        // Nor does it do without a founder missing from its settings.
        assert_eq!(d(3, &[(1, one.clone())]), Start::Wait);
        // Two that recorded different ones cannot both be right.
        let two = Some(now.reply(State::Founding, 2, false));
        assert_eq!(d(3, &[(1, one), (2, two)]), Start::Wait);
    }

    /// A founder goes on once all of them recorded the same, and never beside
    /// a cluster that was founded otherwise.
    // spec: R-REPL-4a
    #[test]
    fn a_founder_waits_for_the_others() {
        let mine = founding(&[1, 2, 3]);
        let r = |f: &Founding, s, id| Some(f.reply(s, id, false));
        let ready = |one, two| founders_ready(&[(1, one), (2, two)].into(), &mine);
        let one = || r(&mine, State::Founding, 1);
        let two = |s| r(&mine, s, 2);
        let none = BTreeSet::new();
        assert_eq!(ready(one(), two(State::Founding)).unwrap(), none);
        assert_eq!(ready(one(), None).unwrap(), [2].into());
        let empty = r(&mine, State::Empty, 0);
        assert_eq!(ready(one(), empty.clone()).unwrap(), [2].into());
        // Formed, so node 1 was ready too, whatever it says now.
        assert_eq!(ready(empty, two(State::Formed)).unwrap(), none);
        let other = founding(&[1, 2]);
        assert_eq!(
            ready(one(), r(&other, State::Founding, 2)).unwrap(),
            [2].into()
        );
        assert!(ready(one(), r(&other, State::Formed, 2)).is_err());
        // One that lost its data joined, and knows only its settings.
        let joined = 2 | 1 << SLOT_BITS;
        assert_eq!(
            ready(one(), r(&other, State::Formed, joined)).unwrap(),
            [2].into()
        );
    }

    /// What a founder recorded is read back, whatever its settings say.
    // spec: R-REPL-4a
    #[test]
    fn the_node_file_keeps_what_the_cluster_was_founded_with() {
        let cfg = Config {
            groups: 3,
            ..Config::default()
        };
        let read = |text: &str| parse_node_file(text, &cfg);
        let me = read("4\nreplicas 2\ngroups 6\nfounders 1 4 9\n").unwrap();
        assert_eq!((me.id, me.founding.factor, me.founding.groups), (4, 2, 6));
        assert_eq!(me.founding.slots, [1, 4, 9].into());
        assert_eq!(read("65537\n").unwrap().id, 65537);
        for bad in [
            "",
            "x\n",
            "4\nreplicas x\n",
            "4\ngroups 1\n",
            "4\nfounders 1,2\n",
            "4\nmore 1\n",
        ] {
            assert!(read(bad).is_none(), "{bad:?}");
        }
    }

    /// A client that connects to a node alone, while that starts, is served
    /// once it has: nothing closes its connection as a peer's.
    // spec: R-REPL-4a
    #[tokio::test]
    async fn a_node_alone_keeps_the_connections_that_wait() {
        let data = std::env::temp_dir().join(format!("zeta-join-{}", std::process::id()));
        for i in 0..20 {
            let cfg = Config {
                id: 1,
                data: data.join(i.to_string()),
                ..Config::default()
            };
            std::fs::create_dir_all(&cfg.data).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let _client = TcpStream::connect(addr).await.unwrap();
            // The listener learns that it has a connection.
            tokio::time::sleep(Duration::from_millis(5)).await;
            identity(&cfg, &listener).await.unwrap();
            let kept = tokio::time::timeout(Duration::from_secs(5), listener.accept()).await;
            assert!(kept.is_ok(), "start {i} took the client's connection");
        }
        std::fs::remove_dir_all(&data).unwrap();
    }
}
