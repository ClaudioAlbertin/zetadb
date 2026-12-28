//! Shards that pass from an ordered group to another one on the same nodes
//! (R-PART-8, E-0321, `zeta_core::db::shard`).
//!
//! 1. The meta group logs that a shard is to go to another group. Until it is
//!    there, no replica of the two groups moves, and the meta group's leader
//!    asks the group that has it.
//! 2. That group's leader takes no more transactions that name the shard, and
//!    waits until every replica will know of all before them what it knows. If
//!    that takes long, it goes on as before and tries again later.
//! 3. It logs that it gives the shard. That decides it. From then on it tells
//!    the leader of the other group, until that says that it has it. If it
//!    cannot for long, because a node is down for one, it logs that it keeps the
//!    shard, which ends the move.
//! 4. The other group's leader sees to it that its own time is past all that
//!    anybody read of the shard, and logs that it takes it over.
//! 5. The one that has it now tells the meta group, whose directory says so from
//!    then on.
//!
//! Nothing here is stored: what is left to do follows from what the logs say,
//! so another leader goes on with it.

use super::*;
use std::collections::BTreeSet;

use crate::order::{Mark, Message as OrderMessage, Moving, ShardMessage, To};

/// How long a group may take to be done with a shard before it gives up, and
/// how long it then does not try again, in milliseconds.
const LEAVE_MS: u64 = 250;
const REST_MS: u64 = 1_000;
/// How long after it was first asked it says that it keeps the shard.
const KEEP_MS: u64 = 3_000;
/// How many entries a replica may lack when a group begins to be done with a
/// shard: about what it catches up on in that time.
const NEAR: u64 = 1_000;
/// How long to wait for an answer, or for an entry to be applied, before the
/// same is sent or logged again.
const AGAIN_MS: u64 = 200;
/// The most that is told about at once.
const MAX_TOLD: usize = 64;

/// What this leader is doing about shards. All of it is lost with the leader.
#[derive(Default)]
pub(super) struct Moves {
    /// The term this leader leads in.
    led: u64,
    /// The shards it was asked to give, which time that is, and since when.
    asked: BTreeMap<u32, (u32, u64)>,
    /// The one it is about to give, or to keep.
    leaving: Option<Leaving>,
    /// One that it was asked for when, and could not begin with yet: all
    /// replicas have to be heard from, which takes a moment.
    wanted: Option<(ShardMessage, u64)>,
    /// It gives none before this.
    rest_until: u64,
    /// Those it is about to take over, by id.
    taking: BTreeMap<u32, Taking>,
    /// Which of those it gave the other group has: id and term.
    taken: BTreeSet<(u32, u32)>,
    /// When the others were last told of those they do not have yet, and the meta
    /// group of those its directory does not know of.
    told_at: Option<u64>,
    moved_at: Option<u64>,
    /// Since which term the directory is to say that a shard is elsewhere, and
    /// when that was last logged.
    logged_at: BTreeMap<u32, (u32, u64)>,
}

struct Leaving {
    m: ShardMessage,
    since: u64,
    /// The end of the log then: every replica is to have that much.
    last: u64,
    /// The term and index of the entry that gives it.
    logged: Option<(u64, u64)>,
}

struct Taking {
    m: ShardMessage,
    from: u32,
    ts: u64,
    mark: Option<Mark>,
    logged_at: Option<u64>,
}

fn proto(m: &ShardMessage) -> ipb::ShardMove {
    ipb::ShardMove {
        shard: m.shard,
        term: m.term,
        to: m.to,
        ..Default::default()
    }
}

/// Whether something done at `at`, if ever, is to be done again.
fn due(at: Option<u64>, now: u64) -> bool {
    at.is_none_or(|at| now >= at + AGAIN_MS)
}

impl Replica {
    /// A message about a shard. Only leaders heed them.
    pub(super) fn step_shard(&mut self, m: ShardMessage) {
        if !self.is_leader() || self.paused() {
            return;
        }
        let now = order::now_ms(&self.hlc);
        self.moves_of_term();
        if m.what == Moving::Moved {
            let dir = self.db.directory();
            let new = dir
                .keyspaces
                .by_id(m.shard)
                .is_some_and(|d| d.term < m.term);
            let last = self.moves.logged_at.get(&m.shard);
            let last = last.filter(|(term, _)| *term == m.term).map(|(_, at)| *at);
            if new && due(last, now) {
                self.moves.logged_at.insert(m.shard, (m.term, now));
                self.propose_unawaited(ipb::command::Cmd::Moved(proto(&m)));
            }
            return;
        }
        if !self.orders() {
            return;
        }
        match m.what {
            Moving::Move => self.leave(now, m),
            Moving::Take { from, ts } => {
                if self.has_shard(m.shard, m.term) {
                    self.say_taken(from, m);
                    return;
                }
                let t = self.moves.taking.entry(m.shard).or_insert(Taking {
                    m,
                    from,
                    ts,
                    mark: None,
                    logged_at: None,
                });
                // One that was given again since is another matter. A later
                // time is no better: nobody read there after the first.
                if t.m.term < m.term {
                    *t = Taking {
                        m,
                        from,
                        ts,
                        mark: None,
                        logged_at: None,
                    };
                }
            }
            Moving::Taken => {
                let cat = self.db.catalog();
                let still = |id: u32, term| cat.given.get(&id).is_some_and(|g| g.term == term);
                self.moves.taken.insert((m.shard, m.term));
                self.moves.taken.retain(|(id, term)| still(*id, *term));
            }
            Moving::Moved => {}
        }
    }

    /// Whether this group has the shard since that term, or had it.
    fn has_shard(&self, id: u32, term: u32) -> bool {
        let cat = self.db.catalog();
        cat.by_id(id).is_some_and(|d| d.term >= term)
            || cat.given.get(&id).is_some_and(|g| g.term >= term)
    }

    fn say_taken(&mut self, from: u32, m: ShardMessage) {
        let m = ShardMessage {
            what: Moving::Taken,
            ..m
        };
        self.out
            .order
            .push((To::Group(from), OrderMessage::Shard(m)));
    }

    /// Begin to give a shard away, unless something is in the way: whoever wants
    /// it asks again.
    fn leave(&mut self, now: u64, m: ShardMessage) {
        let cat = self.db.catalog();
        let Some(def) = cat.by_id(m.shard).filter(|d| d.term + 1 == m.term) else {
            return;
        };
        let asked = self.moves.asked.entry(m.shard).or_insert((m.term, now));
        if asked.0 != m.term {
            *asked = (m.term, now);
        }
        let since = asked.1;
        if self.moves.leaving.is_some() {
            return;
        }
        let fits = m.to != def.group && m.to != zeta_core::layout::META_GROUP;
        if !fits || now >= since + KEEP_MS {
            let to = def.group;
            self.log_give(ShardMessage { to, ..m });
            return;
        }
        if !self.db.has_group(m.to)
            || now < self.moves.rest_until
            || !self.all_follow(self.applied.saturating_sub(NEAR))
        {
            self.moves.wanted.get_or_insert((m, now));
            return;
        }
        self.moves.wanted = None;
        // Invariant: it orders, as the caller saw.
        let order = self.order.as_mut().expect("an ordered group");
        order.group.leave(Some((def.id, &def.name)));
        self.moves.leaving = Some(Leaving {
            m,
            since: now,
            last: self.last_index(),
            logged: None,
        });
    }

    /// Whether the members are not changing and each has the log up to `index`.
    /// So each will give the shard itself, and has it whole then.
    fn all_follow(&self, index: u64) -> bool {
        let prs = self.node.raft.prs();
        !self.is_joint()
            && !self.node.raft.has_pending_conf()
            && prs.iter().all(|(_, pr)| {
                pr.recent_active && pr.matched >= index && pr.pending_request_snapshot == 0
            })
    }

    /// Forget what this leader did in an earlier term.
    fn moves_of_term(&mut self) {
        let led = if self.is_leader() { self.term() } else { 0 };
        if self.moves.led != led {
            self.moves = Moves {
                led,
                ..Moves::default()
            };
        }
    }

    /// Do what is due about shards. After the ordered group's own work.
    pub(super) fn run_moves(&mut self) {
        self.moves_of_term();
        if !self.is_leader() || self.paused() {
            return;
        }
        let now = order::now_ms(&self.hlc);
        if !self.orders() {
            self.ask(now);
            return;
        }
        self.give(now);
        self.tell(now);
        self.take(now);
    }

    /// As the meta group's leader, ask for the shards that are to move.
    fn ask(&mut self, now: u64) {
        if !due(self.moves.told_at, now) {
            return;
        }
        self.moves.told_at = Some(now);
        let dir = self.db.directory();
        let all = dir.moving().into_iter().take(MAX_TOLD).map(|(d, to)| {
            let m = ShardMessage {
                what: Moving::Move,
                shard: d.id,
                term: d.term + 1,
                to,
            };
            (To::Group(d.group), OrderMessage::Shard(m))
        });
        self.out.order.extend(all);
    }

    /// Log that a shard is given, if only to the group that has it. That it is
    /// not logged again before this is applied, or lost, is up to `leaving`.
    fn log_give(&mut self, m: ShardMessage) {
        let give = ipb::command::Cmd::Give(proto(&m));
        if self.propose_unawaited(give).is_none() {
            return;
        }
        let (logged, last) = (Some((self.term(), self.last_index())), self.last_index());
        let l = self.moves.leaving.get_or_insert(Leaving {
            m,
            since: 0,
            last,
            logged,
        });
        l.logged = logged;
        self.order_unsent = true;
    }

    fn give(&mut self, now: u64) {
        // Until it is asked again.
        match self.moves.wanted {
            Some((_, at)) if due(Some(at), now) => self.moves.wanted = None,
            Some((m, _)) => self.leave(now, m),
            None => {}
        }
        let Some(l) = &self.moves.leaving else { return };
        let (m, since, last) = (l.m, l.since, l.last);
        if let Some((term, index)) = l.logged {
            // Applied, it ends this. Else it may still come.
            if self.applied >= index || self.term() != term {
                self.stay(0);
            }
            return;
        }
        // Invariant: it orders, as the caller saw.
        let order = self.order.as_mut().expect("an ordered group");
        if order.group.has_left() && self.all_follow(last) {
            self.log_give(m);
        } else if now >= since + LEAVE_MS {
            self.stay(now + REST_MS);
        }
    }

    /// Go on with what was about to leave.
    fn stay(&mut self, rest_until: u64) {
        self.moves.leaving = None;
        self.moves.rest_until = rest_until;
        if let Some(o) = &mut self.order {
            o.group.leave(None);
        }
    }

    /// Tell the groups that shards were given to, until they have them.
    fn tell(&mut self, now: u64) {
        if !due(self.moves.told_at, now) {
            return;
        }
        let cat = self.db.catalog();
        // Above all that this group's replicas read of them, as nothing is read
        // there any more. Those that led before got no further than this one
        // began.
        let ts = self.order_reads.clock();
        let from = self.db.group();
        let new = cat.given.iter();
        let new = new.filter(|(id, g)| !self.moves.taken.contains(&(**id, g.term)));
        let new = new.take(MAX_TOLD).map(|(id, g)| {
            let m = ShardMessage {
                what: Moving::Take { from, ts },
                shard: *id,
                term: g.term,
                to: g.to,
            };
            (To::Group(g.to), OrderMessage::Shard(m))
        });
        self.out.order.extend(new);
        self.moves.told_at = Some(now);
    }

    /// Take over what is ready.
    fn take(&mut self, now: u64) {
        let mut elsewhere = false;
        let mut taking = std::mem::take(&mut self.moves.taking);
        taking.retain(|id, t| {
            if self.has_shard(*id, t.m.term) {
                self.say_taken(t.from, t.m);
                return false;
            }
            // Invariant: it orders, as the caller saw.
            let order = self.order.as_mut().expect("an ordered group");
            let ready = order.group.settled(t.ts, &mut t.mark) && due(t.logged_at, now);
            // This node must have it: a replica that does not goes on from a
            // snapshot of one that does.
            let claim = ready.then(|| self.db.claim(*id, t.m.term, t.from));
            if claim == Some(Ok(zeta_core::Claim::Free)) {
                // The other group's replica here went on from a snapshot
                // itself, and so skipped that it gave it.
                t.logged_at = Some(now);
                elsewhere = true;
            } else if claim == Some(Ok(zeta_core::Claim::Mine)) {
                let take = ipb::ShardMove {
                    from: t.from,
                    ts: t.ts,
                    ..proto(&t.m)
                };
                if self
                    .propose_unawaited(ipb::command::Cmd::Take(take))
                    .is_some()
                {
                    t.logged_at = Some(now);
                    self.order_unsent = true;
                }
            }
            true
        });
        self.moves.taking = taking;
        if elsewhere {
            self.step_aside();
        }
    }

    /// As leader, tell the meta group which shards came here of which its
    /// directory `dir` does not say so yet. Call it now and then.
    pub fn tell_moves(&mut self, dir: &zeta_core::Directory) {
        let now = order::now_ms(&self.hlc);
        if !self.orders() || !due(self.moves.moved_at, now) {
            return;
        }
        let moved = self.db.unheard_moves(dir);
        if moved.is_empty() {
            return;
        }
        self.moves.moved_at = Some(now);
        let moved = moved.iter().take(MAX_TOLD).map(|d| {
            let m = ShardMessage {
                what: Moving::Moved,
                shard: d.id,
                term: d.term,
                to: d.group,
            };
            (
                To::Group(zeta_core::layout::META_GROUP),
                OrderMessage::Shard(m),
            )
        });
        self.out.order.extend(moved);
    }

    /// The directory says since now that a shard is to move: ask for it.
    pub(super) fn ask_now(&mut self) {
        self.moves.told_at = None;
    }

    /// Apply that this group gives a shard.
    pub(super) fn apply_give(&mut self, index: u64, m: ipb::ShardMove) -> io::Result<()> {
        let cat = self.db.catalog();
        let def = cat.by_id(m.shard).filter(|d| d.term + 1 == m.term);
        let def = def.filter(|d| d.group != m.to);
        if let (Some(d), Some(o)) = (def, self.order.as_mut()) {
            o.leaves(&d.name)?;
        }
        let gave = self
            .db
            .give_at(m.shard, m.to, m.term, Some(index))
            .map_err(io_err)?;
        if gave {
            if let Some(o) = self.order.as_mut().filter(|_| def.is_some()) {
                o.gave(m.shard);
            }
            self.moves.told_at = None;
            self.out.gave = true;
        }
        Ok(())
    }

    /// Apply that this group takes a shard over. Whether it could: if not, the
    /// entry is to be applied later, or this replica goes on from a snapshot.
    pub(super) fn apply_take(&mut self, index: u64, m: ipb::ShardMove) -> io::Result<bool> {
        let held = self.db.commit_ts();
        if held < m.ts && !self.has_shard(m.shard, m.term) {
            // Held back only by records that expired, which are deleted first.
            let q = self.order.as_ref().map(|o| o.group.queue.resolved());
            let resolved = q.unwrap_or(0);
            assert!(resolved >= m.ts, "a shard is taken over too early");
            while self.db.commit_ts() < m.ts {
                self.db.settle(resolved, None).map_err(io_err)?;
            }
        }
        let taken = self.db.take_at(m.shard, m.term, m.from, Some(index));
        Ok(match taken.map_err(io_err)? {
            zeta_core::Taken::Done => {
                self.moves.moved_at = None;
                true
            }
            // The second is noticed where the replica looks for a snapshot.
            zeta_core::Taken::Wait | zeta_core::Taken::Lost => false,
        })
    }

    /// A replica that lost a shard, or waits for a snapshot in vain, asks for one
    /// that is new enough, once another replica leads.
    pub(super) fn ask_if_lost(&mut self) {
        if !self.active || self.db.whole() {
            return;
        }
        if self.is_leader() {
            self.step_aside();
            return;
        }
        if self.fetch.is_some() || self.installing.is_some() || self.fetched.is_some() {
            return;
        }
        // Nothing it acknowledged may go with the log that the snapshot
        // replaces, so it asks for one from there on, and takes no entries until
        // it comes. The others may need its vote to commit that far. So first
        // it takes what this leader has, if it still has that, and then goes on
        // confirming it.
        let last = self.last_index();
        let short = self.short_in == self.term();
        let enough = last >= self.snapshot_from && self.is_leaders(last);
        self.node.raft.pending_request_snapshot = match enough || short {
            true => last.max(self.snapshot_from),
            false => 0,
        };
    }

    /// Whether the entry at `index` is as in the log of this term's leader: its
    /// entries come from nobody else.
    fn is_leaders(&self, index: u64) -> bool {
        let raft = &self.node.raft;
        raft.raft_log.term(index).is_ok_and(|t| t == raft.term)
    }

    /// While it asks for a snapshot, a replica answers its leader with nothing
    /// else. Say again what it has, which may have been lost: the snapshot
    /// is made only once that is committed.
    pub(super) fn confirm_again(&mut self) {
        let raft = &self.node.raft;
        let (to, has) = (raft.leader_id, self.persisted());
        let asks = raft.pending_request_snapshot > 0 && !self.db.whole();
        if !asks || self.is_leader() || to == raft::INVALID_ID || !self.is_leaders(has) {
            return;
        }
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgAppendResponse);
        (m.from, m.to, m.term) = (self.id(), to, raft.term);
        (m.index, m.commit) = (has, raft.raft_log.committed);
        self.out.messages.push(m);
    }

    /// This node lacks what the group needs to go on. Its replica leads, perhaps
    /// because its log is the longest, and hands over to one that has all of
    /// it by now, whichever: that one may be no better off, and does the same.
    fn step_aside(&mut self) {
        if self.transferring() || self.led_ticks == 0 {
            return;
        }
        let last = self.last_index();
        let me = self.id();
        let prs = self.node.raft.prs();
        let voters = prs.conf().to_conf_state().voters;
        let ready = prs.iter().filter(|(id, pr)| {
            **id != me && voters.contains(id) && pr.recent_active && pr.matched == last
        });
        let mut ready: Vec<u64> = ready.map(|(id, _)| *id).collect();
        ready.sort_unstable();
        if !ready.is_empty() {
            let to = ready[self.rng.below(ready.len())];
            self.transfer_leader(to);
        }
    }
}
