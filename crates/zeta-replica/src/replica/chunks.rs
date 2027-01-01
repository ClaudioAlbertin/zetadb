//! A replica's state on its way to another one, in chunks (E-0077).
//!
//! The one that fetches says with each request up to where it has the state, and how
//! many chunks may be on their way to it. The other sends them one after
//! another without being asked for each, so that the distance costs a round trip once
//! and not for every chunk.
//!
//! How many that are follows from how long they take ([`Pace`]): more until they
//! begin to queue on the way, so that a slow link is full but not flooded. Heartbeats
//! take the same way.

use super::*;
use crate::membership::slot_of;
use std::sync::Mutex;

/// The most chunks on their way to one replica: what one is sent in two ticks
/// ([`CHUNKS_PER_TICK`]), so that a round trip of up to that slows it down by nothing.
const WINDOW: usize = 2 * CHUNKS_PER_TICK as usize;

/// The most chunks on their way from this node to another one. The groups that send
/// share them, but each of those may have one.
const LINK_WINDOW: usize = 2 * WINDOW;

/// How often to ask again for a chunk that does not come before giving up. The
/// wait doubles each time.
pub(super) const MAX_RETRIES: u32 = 3;

/// Where a chunk begins: after this key and timestamp, or at the start.
pub(super) type After = Option<(Vec<u8>, u64)>;

/// As the state is sent: by key, and of a key's versions the newest first.
pub(super) fn order(after: &After) -> Option<(&[u8], u64)> {
    after.as_ref().map(|(k, ts)| (&k[..], !ts))
}

/// The longest that the one that fetches waits before it asks again: well before the
/// sender forgets the state.
const LONGEST_WAIT: u64 = PIN_IDLE_TICKS / 2;

/// The groups of this node that send their state to each other node.
///
/// They begin one after another: the next once each of the others may have more than
/// one chunk on its way. On a slow link that takes long, and if all began at once,
/// their first chunks alone would take longer than anybody waits for one, and be sent
/// again and again.
#[derive(Default)]
pub(crate) struct Links(Mutex<BTreeMap<u64, Link>>);

#[derive(Default)]
struct Link {
    sending: usize,
    /// Those of them that may have only one chunk on its way.
    slow: usize,
}

/// The part of one of them.
struct Share {
    links: Arc<Links>,
    node: u64,
    slow: bool,
}

impl Share {
    /// None if it is not its turn yet.
    fn new(links: &Arc<Links>, node: u64) -> Option<Share> {
        // Invariant: no code panics while holding this lock.
        let mut all = links.0.lock().expect("links lock poisoned");
        let link = all.entry(node).or_default();
        if link.slow > 0 {
            return None;
        }
        (link.sending, link.slow) = (link.sending + 1, 1);
        Some(Share {
            links: links.clone(),
            node,
            slow: true,
        })
    }

    /// The other node lets this many chunks be on their way.
    fn lets(&mut self, window: usize) {
        let slow = window < 2;
        if slow != self.slow {
            self.slow = slow;
            // Invariant: as above.
            let mut all = self.links.0.lock().expect("links lock poisoned");
            if let Some(link) = all.get_mut(&self.node) {
                link.slow = if slow { link.slow + 1 } else { link.slow - 1 };
            }
        }
    }

    /// The most chunks that it may have on their way.
    fn most(&self) -> usize {
        // Invariant: as above.
        let all = self.links.0.lock().expect("links lock poisoned");
        let sending = all.get(&self.node).map_or(1, |l| l.sending);
        (LINK_WINDOW / sending.max(1)).max(1)
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        if let Ok(mut all) = self.links.0.lock()
            && let Some(link) = all.get_mut(&self.node)
        {
            link.sending -= 1;
            link.slow -= usize::from(self.slow);
            if link.sending == 0 {
                all.remove(&self.node);
            }
        }
    }
}

/// How many chunks the one that fetches lets be on their way.
pub(super) struct Pace {
    window: usize,
    /// How long the last chunk took since what was last heard when it was sent, and the
    /// least that any took, in ticks.
    took: u64,
    least: u64,
    /// When there were last too many. What was sent before says nothing new.
    slowed: u64,
}

impl Pace {
    pub fn new() -> Pace {
        Pace {
            window: 1,
            took: 0,
            least: u64::MAX,
            slowed: 0,
        }
    }

    /// The next chunk came, which was sent when this replica was last heard at `asked`.
    /// One more may be on its way, or if they queue for more than two ticks, half as many.
    pub fn came(&mut self, now: u64, asked: u64) {
        self.took = now.saturating_sub(asked);
        self.least = self.least.min(self.took);
        let queued = self.took - self.least;
        if queued <= 1 {
            self.window = (self.window + 1).min(WINDOW);
        } else if queued > 2 && asked >= self.slowed {
            self.window = (self.window / 2).max(1);
            self.slowed = now;
        }
    }

    /// One was lost, or takes far longer than those before.
    pub fn lost(&mut self) {
        self.window = 1;
    }

    /// How long to wait for the next one, once it was asked for `retries` times again.
    pub fn patience(&self, retries: u32) -> u64 {
        let wait = (FETCH_RETRY_TICKS + 2 * self.took) << retries.min(MAX_RETRIES);
        wait.min(LONGEST_WAIT)
    }
}

/// A replica that fetches this one's state.
pub(super) struct Serving {
    /// The log index of the state.
    index: u64,
    /// Up to where it has it.
    has: After,
    /// The chunks on their way to it, by where each ends.
    sent: VecDeque<After>,
    /// The last of all was sent.
    done: bool,
    /// How many it lets be on their way.
    window: usize,
    /// When it last asked, by this replica's ticks and by its own.
    heard: u64,
    asked_at: u64,
    /// Nothing is sent before it has one.
    share: Option<Share>,
}

impl Serving {
    fn new(index: u64, has: After, share: Option<Share>) -> Serving {
        Serving {
            index,
            has,
            sent: VecDeque::new(),
            done: false,
            window: 1,
            heard: 0,
            asked_at: 0,
            share,
        }
    }

    /// Where the next chunk begins.
    fn next(&self) -> &After {
        self.sent.back().unwrap_or(&self.has)
    }
}

impl Replica {
    /// Count the chunks that this replica sends with those of the node's other
    /// groups.
    pub(crate) fn share_links(&mut self, links: Arc<Links>) {
        self.links = links;
    }

    /// Another replica asks for this one's state.
    pub(super) fn serve(&mut self, from: u64, index: u64, f: ipb::SnapshotFetch) {
        self.pin_used = self.ticks;
        let has: After = f.after.map(|k| (k.to_vec(), f.after_ts));
        let known = self.serving.remove(&from).filter(|s| s.index == index);
        let mut s = match known {
            Some(mut s) if !f.again && s.sent.contains(&has) => {
                while s.sent.pop_front().is_some_and(|end| end != has) {}
                s.has = has;
                s
            }
            Some(s) if !f.again && s.has == has => s,
            // It came late: a newer one was here.
            Some(s) if !f.again && order(&has) < order(&s.has) => {
                self.serving.insert(from, s);
                return;
            }
            // It has all. Behind the last key sent, it deleted some that it had.
            Some(s) if !f.again && s.done && order(&has) > order(s.next()) => return,
            // What was on its way is lost, or this replica does not know of it.
            known => Serving::new(index, has, known.and_then(|s| s.share)),
        };
        if s.done && s.sent.is_empty() {
            return; // It has all.
        }
        s.window = (f.window as usize).clamp(1, WINDOW);
        (s.heard, s.asked_at) = (self.ticks, f.at);
        if let Some(share) = &mut s.share {
            share.lets(s.window);
        }
        self.serving.insert(from, s);
        self.send_chunks(from);
    }

    /// As many of the chunks that `to` waits for as may be on their way now. The
    /// others go at the next tick, or once it has some of these.
    fn send_chunks(&mut self, to: u64) {
        let Some(s) = self.serving.get_mut(&to) else {
            return;
        };
        if s.share.is_none() {
            s.share = Share::new(&self.links, slot_of(to));
        }
        let Some(share) = &s.share else { return };
        let most = s.window.min(share.most());
        while !s.done && s.sent.len() < most && self.chunk_budget > 0 {
            self.chunk_budget -= 1;
            let after = s.next().clone();
            let chunk = self
                .db
                .snapshot_chunk(
                    s.index,
                    after.as_ref().map(|(k, ts)| (&k[..], *ts)),
                    self.tuning.snapshot_chunk_bytes,
                )
                .ok()
                .flatten();
            let (after, after_ts) = match after {
                Some((k, ts)) => (Some(k.into()), ts),
                None => (None, 0),
            };
            let gone = chunk.is_none();
            let reply = match chunk {
                Some(c) => {
                    s.done = c.done;
                    let end = c.last.as_ref().map(|l| (l.0.to_vec(), l.1));
                    // The last one can be empty.
                    let end = end.or_else(|| s.next().clone());
                    s.sent.push_back(end);
                    ipb::SnapshotChunk {
                        after,
                        after_ts,
                        data: c.data.into(),
                        last_ts: c.last.as_ref().map_or(0, |l| l.1),
                        last: c.last.map(|l| l.0.into()),
                        done: c.done,
                        gone,
                        asked_at: s.asked_at,
                    }
                }
                None => ipb::SnapshotChunk {
                    after,
                    after_ts,
                    gone,
                    ..Default::default()
                },
            };
            self.out.peer_messages.push(ipb::PeerMessage {
                from: self.node.raft.id,
                to,
                index: s.index,
                kind: Some(ipb::peer_message::Kind::Chunk(reply)),
            });
            if gone {
                self.serving.remove(&to);
                return;
            }
        }
    }

    /// Once per tick: send what waited for this one, and forget those that ask no
    /// more: they have given up.
    pub(super) fn tick_chunks(&mut self) {
        self.chunk_budget = CHUNKS_PER_TICK;
        let now = self.ticks;
        self.serving.retain(|_, s| now <= s.heard + LONGEST_WAIT);
        // Not the same one first each time.
        let mut all: Vec<u64> = self.serving.keys().copied().collect();
        if !all.is_empty() {
            let first = now as usize % all.len();
            all.rotate_left(first);
        }
        for to in all {
            self.send_chunks(to);
        }
    }

    /// Ask for what comes after the chunks that are here. `again` if any on
    /// their way are taken to be lost.
    pub(super) fn ask_for_chunks(&mut self, again: bool) {
        let Some(f) = &mut self.fetch else { return };
        f.asked = self.ticks;
        self.out.peer_messages.push(ipb::PeerMessage {
            from: self.node.raft.id,
            to: f.msg.from,
            index: f.stage.index(),
            kind: Some(ipb::peer_message::Kind::Fetch(ipb::SnapshotFetch {
                after: f.stage.after().map(|a| a.0.to_vec().into()),
                after_ts: f.stage.after().map_or(0, |a| a.1),
                again,
                window: f.pace.window as u32,
                at: self.ticks,
            })),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The groups that send to one node begin one after another, and share what may be
    /// on its way to it. One that is slowed down to a single chunk holds back the next.
    // spec: R-LAT-3
    #[test]
    fn groups_begin_to_send_one_after_another() {
        let links = Arc::new(Links::default());
        let mut a = Share::new(&links, 1).unwrap();
        assert!(Share::new(&links, 1).is_none());
        assert!(Share::new(&links, 2).is_some(), "another node");
        a.lets(2);
        assert_eq!(a.most(), LINK_WINDOW);
        let mut b = Share::new(&links, 1).unwrap();
        assert_eq!((a.most(), b.most()), (LINK_WINDOW / 2, LINK_WINDOW / 2));
        b.lets(5);
        a.lets(1);
        assert!(Share::new(&links, 1).is_none());
        drop(a);
        assert_eq!(b.most(), LINK_WINDOW);
        let c = Share::new(&links, 1).unwrap();
        drop((b, c));
        assert!(links.0.lock().unwrap().is_empty());
    }
}
