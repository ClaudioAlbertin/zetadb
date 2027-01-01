//! Where a request goes: the group that holds its keyspace, the node that
//! leads it, and trying again elsewhere.

use std::cell::Cell;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use zeta_core::Error;
use zeta_proto::{self as wire, pb};

use super::conn::{CONNECT_TIMEOUT, CallError, Conn};
use super::{Client, LiveNodes, Node, ReadMode};

impl LiveNodes {
    /// A leader in `region` for a transaction across groups whose first group is led
    /// elsewhere (R-WIRE-2). It sends each group its part at once, so this saves the
    /// way to the first one's leader. None if no group is led in the region, or that is
    /// not known. A keyspace named for the first time is looked up when the nodes are listed
    /// next: no transaction waits for that.
    fn near_leader<'a>(
        &mut self,
        keyspaces: impl Iterator<Item = &'a str>,
        region: &str,
    ) -> Option<String> {
        let (mut groups, mut known, mut before) = (Vec::new(), true, "");
        for k in keyspaces.filter(|k| *k != std::mem::replace(&mut before, k)) {
            match self.groups.get(k) {
                Some(Some(g)) if groups.contains(g) => {}
                Some(Some(g)) => groups.push(*g),
                Some(None) => known = false,
                None => {
                    if self.groups.len() >= MAX_PLACEMENTS {
                        self.groups.clear();
                    }
                    self.groups.insert(k.into(), None);
                    known = false;
                }
            }
        }
        if !known || groups.len() < 2 {
            return None;
        }
        let near = |g: &u32| {
            let leader = self.leaders.get(*g as usize)?;
            let mut list = self.list.iter();
            list.find(|n| n.addr == *leader && n.region == region)
        };
        if near(&groups[0]).is_some() {
            return None;
        }
        groups.iter().find_map(near).map(|n| n.addr.clone())
    }
}

impl Client {
    /// Ask the next seed how many groups the cluster has, and who leads
    /// them.
    pub(super) async fn topology(&self) -> Result<(), Error> {
        let c = self.conn(0, None, Instant::now() + CONNECT_TIMEOUT).await?;
        let op = pb::request::Op::Topology(pb::TopologyRequest { keyspaces: vec![] });
        let t = match c
            .call(op, None, None, Bytes::new(), String::new(), self.timeout)
            .await
        {
            Ok((pb::response::Result::Topology(t), _)) => t,
            Ok(_) => return Err(unavailable("unexpected response to a topology request")),
            Err(e) => {
                if !e.answered {
                    self.forget(&c);
                }
                return Err(e.err);
            }
        };
        if t.groups == 0 || t.groups > zeta_core::layout::MAX_GROUPS {
            return Err(unavailable(format!(
                "a topology of {} groups cannot be right",
                t.groups
            )));
        }
        let leaders = (0..t.groups as usize)
            .map(|r| t.leaders.get(r).filter(|a| !a.is_empty()).cloned())
            .collect();
        *self.shared.leaders.lock().expect("client lock") = leaders;
        self.learn_places(t.leaders, t.holders);
        self.shared.groups.store(t.groups, Ordering::Relaxed);
        Ok(())
    }

    /// The group a request goes to. A keyspace this client has not met
    /// yet is looked up first; one no node knows goes to the meta group,
    /// which answers for it (R-PART-6).
    pub(super) async fn group(
        &self,
        op: &pb::request::Op,
        deadline: Instant,
    ) -> Result<u32, Error> {
        if let Some(ks) = wire::request_keyspace(op) {
            self.locate(ks, deadline).await?;
        }
        Ok(wire::request_group(
            op,
            self.shared.groups.load(Ordering::Relaxed),
            |k| self.placement(k),
        ))
    }

    /// The group that holds `keyspace`, looked up if this client has not
    /// met it yet; `None` if no node knows it.
    async fn locate(&self, keyspace: &str, deadline: Instant) -> Result<Option<u32>, Error> {
        if let Some(r) = self.placement(keyspace) {
            return Ok(Some(r));
        }
        self.look_up(keyspace, deadline).await?;
        Ok(self.placement(keyspace))
    }

    pub(super) fn placement(&self, keyspace: &str) -> Option<u32> {
        self.shared
            .placements
            .lock()
            .expect("client lock")
            .get(keyspace)
            .copied()
    }

    /// Note that `keyspace` is in `group`, as a node said. It may be one that
    /// began since this client last asked how many there are.
    pub(super) fn place(&self, keyspace: &str, group: u32) {
        if group >= zeta_core::layout::MAX_GROUPS {
            return;
        }
        if group >= self.shared.groups.load(Ordering::Relaxed) {
            let mut leaders = self.shared.leaders.lock().expect("client lock");
            let count = leaders.len().max(group as usize + 1);
            leaders.resize(count, None);
            self.shared.groups.fetch_max(group + 1, Ordering::Relaxed);
        }
        let mut p = self.shared.placements.lock().expect("client lock");
        if p.len() >= MAX_PLACEMENTS {
            p.clear();
        }
        p.insert(keyspace.into(), group);
    }

    /// Ask a node which group holds `keyspace`. If the node does not
    /// know, the request goes to the meta group, which knows it if any node
    /// does. A node that cannot be asked is an error, so that the request
    /// is not answered `KEYSPACE_NOT_FOUND` for a keyspace that exists. It
    /// is tried again until the deadline, as the request itself would be.
    async fn look_up(&self, keyspace: &str, deadline: Instant) -> Result<(), Error> {
        let t = loop {
            let e = match self
                .ask_topology(vec![keyspace.to_string()], deadline)
                .await
            {
                Ok(t) => break t,
                Err(e) => e,
            };
            if !matches!(e, Error::Unavailable(_)) || Instant::now() + RETRY_PAUSE >= deadline {
                return Err(e);
            }
            // A failed connection moves on to the next seed.
            tokio::time::sleep(RETRY_PAUSE).await;
        };
        for p in t.placements {
            if let Some(g) = p.group {
                self.place(&p.keyspace, g);
            }
        }
        Ok(())
    }

    async fn ask_topology(
        &self,
        keyspaces: Vec<String>,
        deadline: Instant,
    ) -> Result<pb::TopologyResponse, Error> {
        let c = self
            .conn(zeta_core::layout::META_GROUP, None, deadline)
            .await?;
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        let op = pb::request::Op::Topology(pb::TopologyRequest { keyspaces });
        match c
            .call(op, None, None, Bytes::new(), String::new(), left)
            .await
        {
            Ok((pb::response::Result::Topology(t), _)) => Ok(t),
            Ok(_) => Err(unavailable("unexpected response to a topology request")),
            Err(e) => {
                if !e.answered {
                    self.forget(&c);
                }
                Err(e.err)
            }
        }
    }

    /// A connection for `group`: to `to` (a leader hint), else to the
    /// group's known leader, else to any node already connected, else to
    /// the next seed.
    async fn conn(&self, group: u32, to: Option<String>, deadline: Instant) -> Result<Conn, Error> {
        let addr = to.or_else(|| {
            self.shared
                .leaders
                .lock()
                .expect("client lock")
                .get(group as usize)
                .cloned()
                .flatten()
        });
        {
            let conns = self.shared.conns.lock().expect("client lock");
            let open = match &addr {
                Some(a) => conns.get(a).filter(|c| !c.is_closed()),
                None => conns.values().find(|c| !c.is_closed()),
            };
            if let Some(c) = open {
                return Ok(c.clone());
            }
        }
        let addr = addr.unwrap_or_else(|| {
            let i = self.shared.next_seed.fetch_add(1, Ordering::Relaxed);
            self.shared.seeds[i % self.shared.seeds.len()].clone()
        });
        let limit = deadline.min(Instant::now() + CONNECT_TIMEOUT);
        let opened = tokio::time::timeout_at(limit.into(), Conn::open(&addr)).await;
        // Nothing is wrong with a node that the caller gave too little time.
        if opened.as_ref().map_or(limit < deadline, Result::is_err) {
            let mut nodes = self.shared.nodes.lock().expect("client lock");
            // No reads that others serve go there until they are listed again.
            nodes.list.retain(|n| n.addr != addr);
        }
        let timed_out = |_| Err(unavailable(format!("connecting to {addr} timed out")));
        let c = match opened.unwrap_or_else(timed_out) {
            Ok(c) => c,
            Err(e) => {
                self.forget_leader(&addr);
                return Err(e);
            }
        };
        let mut conns = self.shared.conns.lock().expect("client lock");
        // Another task may have connected meanwhile: keep one.
        let c = match conns.get(&addr) {
            Some(x) if !x.is_closed() => x.clone(),
            _ => {
                conns.insert(addr, c.clone());
                c
            }
        };
        Ok(c)
    }

    /// Drop a connection that failed, and forget its node led anything.
    fn forget(&self, c: &Conn) {
        self.drop_conn(c);
        self.forget_leader(&c.addr);
    }

    /// The client's region, if it knows it, for one of [`wire::REGION_ONE_IN`] requests, and
    /// for the others nothing: the nodes report where requests come from (R-OBS-7).
    fn region_now_and_then(&self) -> String {
        // By chance, so that clients with few requests are counted too.
        thread_local!(static SEEN: Cell<u32> = Cell::new(RandomState::new().hash_one(0) as u32));
        let Some(region) = &self.region else {
            return String::new();
        };
        let n = SEEN.get().wrapping_add(1);
        SEEN.set(n);
        // Evenly spread, but in no rhythm that requests could have too.
        match n.wrapping_mul(0x9E37_79B1) < u32::MAX / wire::REGION_ONE_IN {
            true => region.to_string(),
            false => String::new(),
        }
    }

    /// Close a connection: the next request to its node opens another.
    fn drop_conn(&self, c: &Conn) {
        let mut conns = self.shared.conns.lock().expect("client lock");
        if conns.get(&c.addr).is_some_and(|x| x.is_same(c)) {
            conns.remove(&c.addr);
        }
    }

    /// Forget that the node at `addr` leads anything.
    fn forget_leader(&self, addr: &str) {
        for l in self.shared.leaders.lock().expect("client lock").iter_mut() {
            if l.as_deref() == Some(addr) {
                *l = None;
            }
        }
    }

    /// Note a group's leader as a node reported it.
    pub(super) fn set_leader(&self, group: u32, leader: Option<String>) {
        if let Some(l) = self
            .shared
            .leaders
            .lock()
            .expect("client lock")
            .get_mut(group as usize)
        {
            *l = leader;
        }
    }

    pub(super) async fn call(&self, op: pb::request::Op) -> Result<pb::response::Result, Error> {
        Ok(self.call_ts(op).await?.0)
    }

    /// The response, and the timestamp it was served at (R-CONS-4).
    pub(super) async fn call_ts(
        &self,
        op: pb::request::Op,
    ) -> Result<(pb::response::Result, u64), Error> {
        use pb::request::Op;
        let deadline = self.deadline();
        let group = self.group(&op, deadline).await?;
        match op {
            Op::Put(_)
            | Op::AddKeys(_)
            | Op::RemoveKeys(_)
            | Op::Delete(_)
            | Op::Increment(_)
            | Op::SetTtl(_)
            | Op::Txn(_) => self.call_in_session(op, group, deadline).await,
            Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) => {
                let read = self.mode();
                let spread = read.is_some();
                self.send_read(op, group, read, spread, deadline).await
            }
            // Any replica serves a change feed (R-CDC-6).
            Op::Changes(_) => self.send_read(op, group, None, true, deadline).await,
            // The idempotent admin requests (SPEC §3.1).
            _ => self.send(op, group, None, deadline, &mut false).await,
        }
    }

    /// How fresh this handle's reads are, as a request says it.
    fn mode(&self) -> Option<pb::ReadMode> {
        use pb::read_mode::Mode;
        let mode = match self.read_mode {
            ReadMode::Strong => return None,
            ReadMode::Session => Mode::Session(self.session_ts()),
            ReadMode::Bounded(d) => Mode::BoundedMs(d.as_millis().min(u32::MAX as u128) as u32),
            ReadMode::AsOf(t) => Mode::AsOf(t),
        };
        Some(pb::ReadMode { mode: Some(mode) })
    }

    /// A page of a scan, which any replica serves, whatever its mode (R-HA-7).
    /// Its cursor begins with the node that served it, or is empty after the
    /// last page: that node holds the snapshot's history while the scan runs
    /// (E-0152), so all its pages go there.
    pub(super) async fn send_scan(
        &self,
        mut scan: pb::ScanRequest,
    ) -> Result<(pb::ScanResponse, u64), Error> {
        let bad = || Error::InvalidArgument("bad scan cursor".into());
        let mut node = None;
        if !scan.cursor.is_empty() {
            let (slot, rest) = scan.cursor.split_first_chunk().ok_or_else(bad)?;
            node = Some(u64::from_le_bytes(*slot));
            scan.cursor = scan.cursor.slice_ref(rest);
        }
        let deadline = self.deadline();
        let op = pb::request::Op::Scan(scan);
        let group = self.group(&op, deadline).await?;
        let (slot, to) = self.pick_node(group, node);
        let sent = self
            .send_to(op, group, None, self.mode(), Some(to), deadline, &mut false)
            .await?;
        match sent {
            (pb::response::Result::Scan(mut s), ts) => {
                if !s.cursor.is_empty() {
                    s.cursor = [&slot.to_le_bytes(), &*s.cursor].concat().into();
                }
                Ok((s, ts))
            }
            _ => Err(unavailable("unexpected response type")),
        }
    }

    /// Send one request, following redirects and retrying until the
    /// deadline. A read, a registration or a write with an `origin` is
    /// retried even after a send whose outcome is unknown, and
    /// `maybe_executed` notes that one was, and so is an idempotent schema
    /// change. Any other write is not: its unknown outcome is returned
    /// (R-API-5).
    pub(super) async fn send(
        &self,
        op: pb::request::Op,
        group: u32,
        origin: Option<pb::Origin>,
        deadline: Instant,
        maybe_executed: &mut bool,
    ) -> Result<(pb::response::Result, u64), Error> {
        self.send_to(op, group, origin, None, None, deadline, maybe_executed)
            .await
    }

    /// Send a read in `read` mode (`None`: strong). One that need not be
    /// strong, `spread`, goes to the next node in turn, spreading reads
    /// over the replicas; one that is not fresh enough redirects it to the
    /// leader (R-CONS-3, R-CONS-5).
    async fn send_read(
        &self,
        op: pb::request::Op,
        group: u32,
        read: Option<pb::ReadMode>,
        spread: bool,
        deadline: Instant,
    ) -> Result<(pb::response::Result, u64), Error> {
        let to = spread.then(|| self.pick_node(group, None).1);
        self.send_to(op, group, None, read, to, deadline, &mut false)
            .await
    }

    /// A node for a read that any replica of `group` may serve, by slot and
    /// address: of the live ones holding it, those in the client's zone in turn, or
    /// if there are none, those in its region, those in the leader's region, or
    /// all. A replica elsewhere has to ask the leader, far away. If none is known to
    /// hold it, any live node, chosen in the same way, which passes the read on; a seed, whose slot is not known and given as 0, until
    /// they have been listed. Lists them again now and then, while there are
    /// such reads. It is the node with slot `again` while that is live.
    fn pick_node(&self, group: u32, again: Option<u64>) -> (u64, String) {
        let mut nodes = self.shared.nodes.lock().expect("client lock");
        self.keep_listed(&mut nodes);
        if let Some(n) = nodes.list.iter().find(|n| Some(n.slot) == again) {
            return (n.slot, n.addr.clone());
        }
        let holders = nodes.holders.get(group as usize).map(|h| &h.slots);
        let leader = nodes.leaders.get(group as usize);
        let leads = nodes.list.iter().find(|n| Some(&n.addr) == leader);
        let (zone, region) = (self.zone.as_deref(), self.region.as_deref());
        let rank = |n: &Node| {
            let holds = holders.is_some_and(|h| h.contains(&n.slot));
            // Two regions may have zones of the same name.
            let other = region.is_some_and(|r| !n.region.is_empty() && n.region != r);
            let far = if zone.is_some_and(|z| n.zone == z) && !other {
                0
            } else if region.is_some_and(|r| n.region == r) {
                1
            } else if leads.is_some_and(|l| !l.region.is_empty() && l.region == n.region) {
                2
            } else {
                3
            };
            (!holds, far)
        };
        let ranks = nodes.list.iter().map(|n| (rank(n), (n.slot, &n.addr)));
        let ranks: Vec<_> = ranks.collect();
        let best = ranks.iter().map(|(rank, _)| *rank).min();
        let mut from: Vec<(u64, &String)> = ranks
            .into_iter()
            .filter(|(rank, _)| Some(*rank) == best)
            .map(|(_, n)| n)
            .collect();
        if from.is_empty() {
            // At least one seed.
            from = self.shared.seeds.iter().map(|addr| (0, addr)).collect();
        }
        let i = self.shared.next_seed.fetch_add(1, Ordering::Relaxed);
        let (slot, addr) = from[i % from.len()];
        (slot, addr.clone())
    }

    /// The node that a transaction goes to instead of the leader of its first group:
    /// see [`LiveNodes::near_leader`].
    pub(super) fn near_leader(&self, op: &pb::request::Op) -> Option<String> {
        let region = self.region.as_deref()?;
        let pb::request::Op::Txn(t) = op else {
            return None;
        };
        let first = wire::txn_keyspaces(t).next()?;
        if wire::txn_keyspaces(t).all(|k| k == first) {
            return None;
        }
        let mut nodes = self.shared.nodes.lock().expect("client lock");
        let near = nodes.near_leader(wire::txn_keyspaces(t), region);
        self.keep_listed(&mut nodes);
        near
    }

    /// A transaction sent to a near leader failed, maybe as that one is cut off from
    /// the others: they all go to the first group's until the nodes are listed again.
    pub(super) fn near_leader_failed(&self) {
        let mut nodes = self.shared.nodes.lock().expect("client lock");
        nodes.groups.values_mut().for_each(|g| *g = None);
    }

    /// List the nodes again if that is due.
    fn keep_listed(&self, nodes: &mut LiveNodes) {
        let now = Instant::now();
        if nodes.due <= now {
            nodes.due = now + LIST_NODES_EVERY;
            let c = self.with_timeout(LIST_NODES_EVERY);
            tokio::spawn(async move { c.list_nodes().await });
        }
    }

    /// Learn which nodes are live, and what they hold. After an error, what
    /// was known stands.
    async fn list_nodes(&self) {
        let deadline = Instant::now() + LIST_NODES_EVERY;
        let Ok(nodes) = self.nodes().await else {
            return;
        };
        let live = nodes
            .into_iter()
            .filter(|n| n.live && !n.removed && !n.addr.is_empty())
            .collect();
        self.shared.nodes.lock().expect("client lock").list = live;
        let named: Vec<String> = {
            let nodes = self.shared.nodes.lock().expect("client lock");
            nodes.groups.keys().cloned().collect()
        };
        let mut named = named.into_iter();
        loop {
            let some: Vec<String> = named.by_ref().take(ASKED_AT_ONCE).collect();
            let last = some.len() < ASKED_AT_ONCE;
            let Ok(t) = self.ask_topology(some, deadline).await else {
                return;
            };
            self.learn_places(t.leaders, t.holders);
            let mut nodes = self.shared.nodes.lock().expect("client lock");
            for p in t.placements.into_iter().filter(|p| p.group.is_some()) {
                nodes.groups.insert(p.keyspace, p.group);
            }
            if last {
                return;
            }
        }
    }

    /// Take in which node leads each group and which hold it. Of a group the node
    /// asked could not tell, what was known stands.
    fn learn_places(&self, mut leaders: Vec<String>, mut holders: Vec<pb::Holders>) {
        let mut nodes = self.shared.nodes.lock().expect("client lock");
        for (new, old) in leaders.iter_mut().zip(&mut nodes.leaders) {
            if new.is_empty() {
                std::mem::swap(new, old);
            }
        }
        nodes.leaders = leaders;
        for (new, old) in holders.iter_mut().zip(&mut nodes.holders) {
            if new.slots.is_empty() {
                std::mem::swap(new, old);
            }
        }
        nodes.holders = holders;
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn send_to(
        &self,
        op: pb::request::Op,
        mut group: u32,
        origin: Option<pb::Origin>,
        mode: Option<pb::ReadMode>,
        to: Option<String>,
        deadline: Instant,
        maybe_executed: &mut bool,
    ) -> Result<(pb::response::Result, u64), Error> {
        use pb::request::Op;
        let read = match &op {
            Op::Get(_) | Op::GetBy(_) | Op::GetMany(_) | Op::Scan(_) | Op::Changes(_) => true,
            Op::Nodes(n) => n.action == pb::nodes_request::Action::List as i32,
            Op::Shards(s) => s.r#move.is_none(),
            _ => false,
        };
        // A batch's writes each carry an origin, a range delete's step only
        // deletes what is there, and creating what exists or moving what is
        // there already succeeds: safe to send again (R-API-4, R-API-8).
        let retry_after_send = read
            || origin.is_some()
            || matches!(
                op,
                Op::RegisterSession(_)
                    | Op::Batch(_)
                    | Op::DeleteRange(_)
                    | Op::CreateKeyspace(_)
                    | Op::CreateIndex(_)
                    | Op::Shards(_)
            );
        // With room for what a request holds besides its operation.
        let size = op.encoded_len() + 128 + self.region.as_ref().map_or(0, |r| r.len());
        let mut hint: Option<String> = to;
        let gave_up = |maybe_executed: bool| {
            if maybe_executed && !read {
                unanswered()
            } else {
                Error::DeadlineExceeded
            }
        };
        loop {
            let c = match self.conn(group, hint.take(), deadline).await {
                Ok(c) => c,
                Err(e) => {
                    if Instant::now() + RETRY_PAUSE >= deadline {
                        return Err(if *maybe_executed { gave_up(true) } else { e });
                    }
                    tokio::time::sleep(RETRY_PAUSE).await;
                    continue;
                }
            };
            // What connecting left of it.
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(gave_up(*maybe_executed));
            }
            let called = match c.takes(size, group, left).await {
                Ok(()) => {
                    // What asking left of it.
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(gave_up(*maybe_executed));
                    }
                    let (trace, region) = (self.trace.clone(), self.region_now_and_then());
                    c.call(op.clone(), origin.clone(), mode, trace, region, left)
                        .await
                }
                Err(e) => Err(e),
            };
            match called {
                Ok((r, ts)) => {
                    self.shared.session_ts.fetch_max(ts, Ordering::AcqRel);
                    return Ok((r, ts));
                }
                Err(CallError {
                    err: Error::NotLeader { leader },
                    group: at,
                    ..
                }) => {
                    if let Some(at) = at.filter(|at| *at != group) {
                        // What it is about went there. All of a batch did.
                        let one = std::slice::from_ref(&op);
                        let all: Vec<_> = match &op {
                            Op::Batch(b) => b.ops.iter().filter_map(|r| r.op.as_ref()).collect(),
                            _ => one.iter().collect(),
                        };
                        for k in all.into_iter().filter_map(wire::request_keyspace) {
                            self.place(k, at);
                        }
                        group = at;
                    }
                    hint = leader.filter(|l| *l != c.addr);
                    // The node is healthy; it just does not lead this group.
                    self.set_leader(group, hint.clone());
                    if hint.is_none() {
                        // An election or a leadership hand-off is in
                        // progress, or this node is cut off or stopping:
                        // give it a moment, then ask the next seed. A
                        // stopping node keeps answering this way, so its
                        // connection is closed; the other groups it leads
                        // keep their hints, and only reconnect.
                        self.drop_conn(&c);
                        tokio::time::sleep(RETRY_PAUSE).await;
                        let i = self.shared.next_seed.fetch_add(1, Ordering::Relaxed);
                        hint = Some(self.shared.seeds[i % self.shared.seeds.len()].clone());
                    }
                }
                Err(CallError {
                    sent,
                    answered,
                    err: Error::Unavailable(m),
                    ..
                }) => {
                    if !answered {
                        self.forget(&c);
                    }
                    if sent {
                        if !retry_after_send {
                            return Err(Error::UnknownOutcome(m));
                        }
                        *maybe_executed = true;
                    }
                    tokio::time::sleep(RETRY_PAUSE).await;
                }
                // Overloaded: this attempt never ran, but an earlier one may
                // have, and only a retry can tell.
                Err(CallError {
                    err: Error::Overloaded { retry_after_ms },
                    ..
                }) if *maybe_executed => {
                    // As long as the server asks, within reason and the
                    // deadline.
                    let hint = retry_after_ms.map(|ms| Duration::from_millis(u64::from(ms)));
                    let pause = hint.unwrap_or(RETRY_PAUSE).min(MAX_RETRY_WAIT);
                    tokio::time::sleep(pause.min(left)).await;
                }
                // A server that refused it for its deadline never ran this
                // attempt, but an earlier one may have.
                Err(CallError {
                    err: Error::DeadlineExceeded,
                    ..
                }) => return Err(gave_up(*maybe_executed)),
                // As over a limit lower than the node had that may have run
                // an earlier attempt (R-DATA-8).
                Err(CallError {
                    err: Error::LimitExceeded(limit),
                    ..
                }) if *maybe_executed && !read => return Err(refused_unanswered(limit)),
                Err(CallError { err, .. }) => return Err(err),
            }
        }
    }
}

/// How often a client lists the live nodes, at most.
const LIST_NODES_EVERY: Duration = Duration::from_secs(10);

/// Keyspaces in one topology request: as many as a node takes.
const ASKED_AT_ONCE: usize = 64;

/// Keyspace placements a client remembers at most.
const MAX_PLACEMENTS: usize = 1 << 16;

/// Pause before retrying when no leader is known or a node is unreachable.
pub(crate) const RETRY_PAUSE: Duration = Duration::from_millis(20);

/// The longest pause a server's retry hint makes the client take.
pub(crate) const MAX_RETRY_WAIT: Duration = Duration::from_secs(1);

/// The error of a write that may have been applied, once its deadline is
/// past.
pub(super) fn unanswered() -> Error {
    Error::UnknownOutcome("no answer within the deadline".into())
}

/// The error of a write that may have been applied, and is over a limit of
/// the node now asked about it.
pub(super) fn refused_unanswered(limit: &str) -> Error {
    Error::UnknownOutcome(format!("a retry was over the {limit} limit"))
}

/// The error of a write that may have been applied, and can no longer be
/// asked about.
pub(super) fn expired_unanswered() -> Error {
    Error::UnknownOutcome("the session expired before an answer came".into())
}

/// The error of a write answered with something that is no answer to it.
pub(crate) fn unexpected() -> Error {
    Error::UnknownOutcome("unexpected response".into())
}

pub(super) fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(e.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;
    use std::sync::{Arc, Mutex};

    use zeta_core::tuple;

    use super::*;
    use crate::raw::tests::{fake_node, fake_server, written};

    fn leaders(c: &Client) -> Vec<Option<String>> {
        c.shared.leaders.lock().unwrap().clone()
    }

    fn not_leader(leader: Option<String>) -> pb::response::Result {
        pb::response::Result::Error(wire::error_to_pb(&Error::NotLeader { leader }))
    }

    /// A redirect is followed and remembered for its group alone, and so is
    /// a leader that steps down without naming another.
    // spec: R-API-5, R-WIRE-2
    #[tokio::test]
    async fn a_redirect_is_its_groups_own() {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let steps_down = Arc::new(AtomicU32::new(0));
        let (seen, step) = (asked.clone(), steps_down.clone());
        let other = fake_server(move |_| {
            seen.lock().unwrap().push("other");
            match step.swap(0, Ordering::Relaxed) {
                0 => written(),
                _ => not_leader(None),
            }
        })
        .await
        .to_string();
        let (seen, to) = (asked.clone(), other.clone());
        let seed = fake_server(move |op| {
            seen.lock().unwrap().push("seed");
            match wire::request_keyspace(&op) {
                Some("far") => not_leader(Some(to.clone())),
                _ => written(),
            }
        })
        .await;
        let c = Client::connect(seed).await.unwrap();
        let seed = Some(seed.to_string());
        assert_eq!(leaders(&c), [seed.clone(), seed.clone()]);
        // The nodes that a write reaches, in turn.
        let reached = async |ks: &str| {
            asked.lock().unwrap().clear();
            c.put(ks, tuple![1], "").await.unwrap();
            asked.lock().unwrap().clone()
        };
        assert_eq!(reached("k").await, ["seed"]);
        assert_eq!(reached("far").await, ["seed", "other"]);
        assert_eq!(leaders(&c), [seed.clone(), Some(other.clone())]);
        assert_eq!(reached("far").await, ["other"]);
        assert_eq!(reached("k").await, ["seed"]);
        steps_down.store(1, Ordering::Relaxed);
        // No one is named, so the seed is asked, which names it again.
        assert_eq!(reached("far").await, ["other", "seed", "other"]);
        assert_eq!(leaders(&c), [seed.clone(), Some(other.clone())]);
        // A group that does not exist has no leader to note.
        c.set_leader(2, Some(other.clone()));
        assert_eq!(leaders(&c), [seed.clone(), Some(other.clone())]);
        c.set_leader(1, None);
        assert_eq!(leaders(&c), [seed, None]);
    }

    /// A keyspace that moved to another group is looked for there from then on,
    /// and the leaders of both groups stay known. Of a batch, only the writes
    /// to it go there.
    // spec: R-PART-8, R-WIRE-2, R-API-8
    #[tokio::test]
    async fn a_keyspace_that_moved_is_found() {
        use pb::request::Op;
        let asked = Arc::new(Mutex::new(Vec::new()));
        let answer = |name: &'static str, asked: Arc<Mutex<Vec<String>>>, other: Option<String>| {
            move |op: Op| {
                let one = |op: &Op| match wire::request_keyspace(op).unwrap() {
                    // They are in group 1, which the other node leads.
                    k if k.starts_with("moved") && other.is_some() => {
                        let mut r = not_leader(other.clone());
                        if let pb::response::Result::Error(e) = &mut r {
                            e.group = Some(1);
                        }
                        r
                    }
                    _ => written(),
                };
                match &op {
                    Op::Batch(b) => {
                        asked
                            .lock()
                            .unwrap()
                            .push(format!("{name} {}", b.ops.len()));
                        let results = b.ops.iter().map(|r| pb::Response {
                            result: Some(one(r.op.as_ref().unwrap())),
                            ..Default::default()
                        });
                        pb::response::Result::Batch(pb::BatchResponse {
                            results: results.collect(),
                        })
                    }
                    op => {
                        asked.lock().unwrap().push(name.to_string());
                        one(op)
                    }
                }
            }
        };
        let other = fake_server(answer("other", asked.clone(), None)).await;
        let other = other.to_string();
        let seed = fake_server(answer("seed", asked.clone(), Some(other.clone()))).await;
        let c = Client::connect(seed).await.unwrap();
        for ks in ["moved", "moved", "k"] {
            c.put(ks, tuple![1], "").await.unwrap();
        }
        assert_eq!(*asked.lock().unwrap(), ["seed", "other", "other", "seed"]);
        assert_eq!(c.placement("moved"), Some(1));
        assert_eq!(leaders(&c), [Some(seed.to_string()), Some(other)]);

        c.put("k", tuple![1], "").await.unwrap();
        c.group(&wire::write_op_to_pb(&put("moved too")), c.deadline())
            .await
            .unwrap();
        asked.lock().unwrap().clear();
        let ops: Vec<_> = ["moved too", "k", "k"].map(put).into();
        assert!(c.batch(&ops).await.iter().all(Result::is_ok));
        assert_eq!(*asked.lock().unwrap(), ["seed 3", "other 1"]);
        assert_eq!(c.placement("moved too"), Some(1));
    }

    fn put(ks: &str) -> zeta_core::WriteOp {
        zeta_core::WriteOp::Put {
            keyspace: ks.into(),
            pk: tuple![1],
            value: vec![],
            keys: None,
            cond: None,
            ttl_ms: None,
        }
    }

    /// A node that cannot be reached leads none of its groups any more; the
    /// others keep their leaders.
    // spec: R-HA-3, R-WIRE-2
    #[tokio::test]
    async fn a_lost_node_leads_no_group() {
        // Nothing listens there.
        let gone = "127.0.0.1:1".to_string();
        let lost = gone.clone();
        let addr = fake_node(
            |_| Some(written()),
            move |t| {
                t.groups = 4;
                // Of the last group, it does not say.
                t.leaders.truncate(1);
                t.leaders.extend([lost.clone(), lost.clone()]);
                true
            },
        )
        .await;
        let c = Client::connect(addr).await.unwrap();
        let (seed, gone) = (Some(addr.to_string()), Some(gone));
        assert_eq!(leaders(&c), [seed.clone(), gone.clone(), gone, None]);
        c.put("far", tuple![1], "").await.unwrap();
        assert_eq!(leaders(&c), [seed, None, None, None]);
    }

    /// A keyspace that no node knows goes to the meta group, and is looked up
    /// again the next time; once found, it is not, though its group began after
    /// the client asked how many there are.
    // spec: R-PART-5, R-PART-6
    #[tokio::test]
    async fn only_a_known_placement_is_remembered() {
        let lookups = Arc::new(AtomicU32::new(0));
        let asked = lookups.clone();
        let addr = fake_node(
            |_| None,
            move |t| {
                for p in &mut t.placements {
                    p.group = match asked.fetch_add(1, Ordering::Relaxed) {
                        0 => None,
                        // No cluster has such a group.
                        1 => Some(1 << 16),
                        _ => Some(2),
                    };
                }
                true
            },
        )
        .await;
        let c = Client::connect(addr).await.unwrap();
        let get = pb::request::Op::Get(pb::GetRequest {
            keyspace: "new".into(),
            pk: None,
        });
        for (group, known, asked) in [(0, None, 1), (0, None, 2), (2, Some(2), 3), (2, Some(2), 3)]
        {
            assert_eq!(c.group(&get, c.deadline()).await, Ok(group));
            assert_eq!(c.placement("new"), known);
            assert_eq!(lookups.load(Ordering::Relaxed), asked);
        }
    }

    /// A number of groups that no cluster can have is not taken in: the
    /// client keeps state for each.
    // spec: R-PART-5
    #[tokio::test]
    async fn an_impossible_number_of_groups_is_refused() {
        for (groups, ok) in [(0, false), (1 << 16, true), ((1 << 16) + 1, false)] {
            let addr = fake_node(
                |_| None,
                move |t| {
                    t.groups = groups;
                    true
                },
            )
            .await;
            match Client::connect(addr).await {
                Ok(c) => assert!(ok && leaders(&c).len() == groups as usize, "{groups}"),
                Err(e) => assert!(!ok && matches!(e, Error::Unavailable(_)), "{groups}: {e}"),
            }
        }
    }

    // spec: R-WIRE-2, R-PART-9
    #[test]
    fn a_transaction_goes_to_a_near_leader() {
        let node = |slot: u64, region: &str| Node {
            slot,
            addr: format!("n{slot}"),
            region: region.into(),
            zone: String::new(),
            removed: false,
            member: true,
            live: true,
            replicas: 1,
        };
        let mut nodes = LiveNodes {
            list: vec![node(1, "x"), node(2, "y"), node(3, "z")],
            leaders: vec![String::new(), "n1".into(), "n2".into()],
            holders: Vec::new(),
            groups: Default::default(),
            due: Instant::now(),
        };
        let near =
            |n: &mut LiveNodes, all: &[&str], region| n.near_leader(all.iter().copied(), region);
        // Not looked up yet.
        assert_eq!(near(&mut nodes, &["k", "far", "k"], "y"), None);
        assert_eq!(
            nodes.groups,
            [("k".into(), None), ("far".into(), None)].into()
        );
        let at = |k: &str, g| (k.to_string(), Some(g));
        nodes.groups = [at("k", 1), at("k2", 1), at("far", 2)].into();
        let y = Some("n2".to_string());
        assert_eq!(near(&mut nodes, &["k", "far"], "y"), y);
        assert_eq!(near(&mut nodes, &["k", "k2", "far"], "y"), y);
        // The first group's leader is near: as any other request.
        assert_eq!(near(&mut nodes, &["k", "far"], "x"), None);
        assert_eq!(near(&mut nodes, &["k", "far"], "z"), None); // None is led there.
        assert_eq!(near(&mut nodes, &["k", "k2"], "y"), None); // One group.
        assert_eq!(near(&mut nodes, &["k", "far", "new"], "y"), None);
        nodes.groups.insert("far".into(), Some(1)); // It moved.
        assert_eq!(near(&mut nodes, &["k", "far"], "y"), None);
        nodes.groups.insert("far".into(), Some(2));
        nodes.leaders[2].clear();
        assert_eq!(near(&mut nodes, &["k", "far"], "y"), None);
        nodes.leaders[2] = "n2".into();
        nodes.list.remove(1); // It could not be reached.
        assert_eq!(near(&mut nodes, &["k", "far"], "y"), None);
    }
}
