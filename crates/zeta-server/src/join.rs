//! How a node finds its place when it starts: it founds the cluster,
//! joins it, or takes up the data it has (E-0114).

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use zeta_core::Error;
use zeta_proto::ipb::node_frame::Body;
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

/// What a node with empty data does after asking its peers (E-0114).
#[derive(Debug, PartialEq, Eq)]
enum Start {
    /// Found the cluster: no peer belongs to a formed one, and every peer
    /// answered, so every founder sees the same.
    Found,
    /// Join the formed cluster some peer belongs to, as a new replica.
    Join,
    /// Ask again: some peer did not answer.
    Wait,
}

/// From the peers' `replies`, and the slots this node would found the
/// cluster with.
fn decide_start(replies: &[Option<ipb::PeerProbeReply>], founders: &[u64]) -> Start {
    use ipb::peer_probe_reply::State;
    let answered = replies.iter().flatten();
    if answered.clone().any(|r| {
        // A cluster founded with other slots (its size changed before it
        // formed) is joined too: this node would not be one of its voters.
        r.state() == State::Formed || (r.state() == State::Founding && r.voters != founders)
    }) {
        Start::Join
    } else if replies.iter().all(Option::is_some) && answered.clone().all(|r| r.voters == founders)
    {
        Start::Found
    } else {
        // Some peer is not answering, or would found with other slots: its
        // arguments are still being changed.
        Start::Wait
    }
}

/// This node's replica id: read from its data, or for empty data decided
/// with its peers and recorded (E-0114). While deciding, the node answers
/// its peers' probes from `listener`.
pub(crate) async fn identity(cfg: &Config, listener: &TcpListener) -> Result<u64, Error> {
    let path = cfg.data.join("NODE");
    match std::fs::read_to_string(&path) {
        Ok(s) => {
            let id: u64 = s.trim().parse().map_err(|_| {
                Error::Corruption(format!("{} does not hold a replica id", path.display()))
            })?;
            if slot_of(id) != cfg.id {
                return Err(Error::InvalidArgument(format!(
                    "the data in {} is node {}'s, not node {}'s",
                    cfg.data.display(),
                    slot_of(id),
                    cfg.id
                )));
            }
            return Ok(id);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(unavailable(e)),
    }
    // Data from before replica ids keeps id = slot, and is not marked: if
    // only its log directory survived, the store refuses it, and the
    // node must not be recorded under an id.
    if has_data(cfg) {
        return Ok(cfg.id);
    }
    // A node alone, or a cluster decided with the peers.
    let id = if cfg.peers.len() <= 1 {
        cfg.id
    } else {
        match probe_until_decided(cfg, listener).await {
            Start::Found => {
                tracing::info!(node = cfg.id, "founding the cluster");
                cfg.id
            }
            _ => {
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
                id
            }
        }
    };
    write_file(&cfg.data, "NODE", &format!("{id}\n"))?;
    Ok(id)
}

/// Ask every peer until they agree this node should found the cluster or
/// join it, answering their own probes meanwhile: this node is empty and
/// undecided.
async fn probe_until_decided(cfg: &Config, listener: &TcpListener) -> Start {
    let ask = ipb::PeerProbe {
        slot: cfg.id,
        id: 0,
        joining: false,
        ranges: cfg.all_ranges(),
        addr: String::new(),
    };
    let addrs: Vec<String> = cfg
        .peers
        .iter()
        .filter(|(slot, _)| **slot != cfg.id)
        .map(|(_, a)| a.clone())
        .collect();
    let founders: Vec<u64> = cfg.peers.keys().copied().collect();
    let decided = async {
        let began = Instant::now();
        // How many had answered when it last said so.
        let mut said = None;
        // Short at first: nodes starting together decide within moments
        // of each other, before any of them can hold an election.
        let mut pause = Duration::from_millis(20);
        loop {
            let replies = probe_all(&addrs, &ask).await;
            match decide_start(&replies, &founders) {
                Start::Wait => {
                    let n = replies.iter().flatten().count();
                    if began.elapsed() >= Duration::from_secs(10) && said != Some(n) {
                        tracing::warn!(
                            node = cfg.id,
                            answered = n,
                            peers = replies.len(),
                            "waiting for every peer before founding the cluster"
                        );
                        said = Some(n);
                    }
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_secs(1));
                }
                d => return d,
            }
        }
    };
    tokio::pin!(decided);
    // Each answer is a task of its own, at most 64 at once.
    let answering = Arc::new(tokio::sync::Semaphore::new(64));
    loop {
        tokio::select! {
            d = &mut decided => return d,
            a = listener.accept() => {
                if let (Ok((stream, _)), Ok(permit)) = (a, answering.clone().try_acquire_owned()) {
                    let voters = founders.clone();
                    tokio::spawn(async move {
                        answer_probe(stream, |_| ipb::PeerProbeReply {
                            state: ipb::peer_probe_reply::State::Empty as i32,
                            id: 0,
                            voters,
                            removed: false,
                        })
                        .await;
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
/// until it is a voter in every range and the only member of its slot,
/// then every ten seconds (E-0114).
pub(crate) async fn announce(ctx: Arc<Ctx>) {
    let ask = ipb::PeerProbe {
        slot: ctx.cfg.id,
        id: ctx.id,
        joining: true,
        ranges: ctx.cfg.all_ranges(),
        addr: ctx.cfg.peers.get(&ctx.cfg.id).cloned().unwrap_or_default(),
    };
    let addrs: Vec<String> = ctx
        .cfg
        .peers
        .iter()
        .filter(|(slot, _)| **slot != ctx.cfg.id)
        .map(|(_, a)| a.clone())
        .collect();
    loop {
        probe_all(&addrs, &ask).await;
        // This node's own leaders learn of it too.
        ctx.probe_reply(&ask);
        // Once settled, still now and then: a peer that restarts with the
        // arguments it had before the cluster grew learns the address again.
        let pause = if ctx.settled() { 10 } else { 1 };
        tokio::time::sleep(Duration::from_secs(pause)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A node with empty data founds the cluster only when every peer
    /// answered and none belongs to a formed cluster; it joins as soon as
    /// any peer does.
    // spec: R-REPL-4a, R-K8S-6
    #[test]
    fn empty_data_founds_only_with_every_peer() {
        use ipb::peer_probe_reply::State;
        let mine = [1, 2, 3];
        let r = |s: State, voters: &[u64]| {
            Some(ipb::PeerProbeReply {
                state: s as i32,
                id: 0,
                voters: voters.to_vec(),
                removed: false,
            })
        };
        let d = |replies: &[Option<ipb::PeerProbeReply>]| decide_start(replies, &mine);
        assert_eq!(
            d(&[r(State::Empty, &mine), r(State::Founding, &mine)]),
            Start::Found
        );
        assert_eq!(d(&[r(State::Empty, &mine), None]), Start::Wait);
        assert_eq!(d(&[None, r(State::Formed, &[])]), Start::Join);
        assert_eq!(
            d(&[r(State::Founding, &mine), r(State::Formed, &[])]),
            Start::Join
        );
        // The size changed before the cluster formed: a founder with other
        // slots is joined; a peer still empty with other slots is awaited.
        assert_eq!(
            d(&[r(State::Founding, &[1, 2]), r(State::Empty, &mine)]),
            Start::Join
        );
        assert_eq!(
            d(&[r(State::Empty, &[1, 2, 3, 4]), r(State::Empty, &mine)]),
            Start::Wait
        );
    }
}
