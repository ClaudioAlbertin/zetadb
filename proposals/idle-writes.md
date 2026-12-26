# Proposal: an idle cluster that writes nothing

Date: 2026-12-25. Status: **set aside.** The owner liked none of the options
and wants to think it over. Nothing is built, and nothing here is to be built
until the owner returns to it.

Worked out between two Claude Opus agents and GPT-6.3 Astra: three designs
written independently, two rounds of attacks, then a round to make it simpler,
as the owner asked. This is the simpler version, which Astra and Claude agree on;
the fuller one is in this file's history (9bdd90e). All of it is reasoning from
the code **[analysis]**: nothing was built or simulated.

## 1. The problem

The leader of an idle range adds an `Advance` entry to the log about once a
second (R-TXN-10, E-0130), and every replica syncs it. The entry moves the
range's commit timestamp up to the clock. Followers serve `bounded`, `session`
and `as_of` reads by it, change feeds take their watermarks from it, and
applying it deletes expired records and old delete markers.

The owner's requirements: nothing written when nobody uses the cluster;
ordinary follower reads that do not depend on the leader, however long ago the
last write was; no answer that turns out wrong after any mix of crashes,
restarts, partitions and wrong clocks; no slower failover or strong reads; no new
settings, no more messages. In rare cases, something may take longer or be
refused, if that keeps the design simple.

## 2. The idea

One entry serves needs that differ:

| Reader | What it has to know | How it learns it |
|---|---|---|
| `bounded` | This state was current a moment ago. | From the heartbeat. It is about the past, so it can never become false, and nothing has to remember it. |
| `session` | Nothing at or below the last change the client saw is missing. | An entry in the log, but only after something changed somewhere. |
| `as_of` a recent time, change feeds | Nothing will ever commit at or below T. | An entry in the log, while someone asks. |

Only the last two are promises about the future. They must survive the restart
of every node, so they stay in the log, exactly as today. A promise carried by
heartbeats alone was tried in every round and broke each time: all nodes
restart with slow clocks, and a write lands below a time already answered for.

## 3. The rules

**1. Freshness, for `bounded`.**
- A follower's status message, sent with its heartbeat answer, carries a
  challenge: its incarnation and its own two clock readings.
- The leader answers on the next heartbeat with the challenge, its commit
  timestamp C and its clock. It does so only after it received the challenge,
  while its lease holds and it has applied all that is committed (the
  conditions of `ReadGate`), or after a ReadIndex round when the term has no
  lease; and not while a record is due to expire.
- The follower may use it once its resolved timestamp is at least C. The age is
  the time since the challenge, by the larger of its own two clocks, so no
  clock is compared with another node's.
- It does not use it if its state holds a record that expired before the
  leader's reading. With `--ack memory` its log must also be confirmed to match
  the leader's up to C.
- It answers at its real timestamp, which may be old although the data is
  known to be current.

**2. One target instead of a timer.** Every node keeps the highest commit
timestamp it knows of, M, in memory, and passes it on in messages it sends
anyway. An idle leader whose range is behind M proposes an `Advance` stamped
exactly M, once a second at most.
- After the last write, each range writes about once more, then stops: a stamp
  of exactly M never raises M. Stamped with the clock instead, ranges would set
  each other off for ever.
- A feed poll, or a read `as_of` a time not yet promised, raises M to its node's
  clock. That is all that feeds and such reads need: no record of who is asking.
- A timestamp sent by a client never raises M.
- A new leader raises M to its clock once. After that it does so once a second
  while another voter has sent no status message for an election timeout, or is
  being sent a snapshot, until all are back. Both sets of voters count during a
  swap, learners do not, and a new voter has one timeout to report. A cluster
  that has lost a node is not settled: its next loss may leave a node alone.
  The receipt times are those of `follower_debts`. raft-rs's `recent_active` will
  not do: it is cleared at every election timeout, just before the leader looks
  whether to advance, so a healthy cluster would start writing.

**3. Cleanup.** The leader's clock says when a record or a delete marker is due.
Markers that an unfinished transaction holds back do not cause entries.

**4. Snapshots on ranges without recent writes,** for scans and large multi-key
reads. Such a snapshot S is old from the start, and today the first write
expires it at once, though its data is still there. Before refusing S, look at
the state at the engine's horizon: if the last commit there is at or below S, and
no transaction was unfinished there, then nothing changed between the two and S is
still exact. Every commit already stores its timestamp as a version of its own
(`record_applied`), and compaction keeps the version the check needs, so nothing
new is stored. An installed snapshot's floor still applies. Pins hold the
horizon where it is, and their age counts from when they were taken.

## 4. What was left out, and why

| Left out | What it would have given |
|---|---|
| Records of the gaps between writes | Nothing more: rule 4 finds the same in what is stored already. |
| A session token beside the timestamp, in both clients | Silence of the other ranges while a feed is open. |
| Saving the last evidence when contact is lost | `bounded` reads at a node that restarts while cut off. |
| Tracking which ranges feeds and `as_of` reads need | Fewer entries while they are in use. |

## 5. What is worse than today, and what stays

- A node that restarts while cut off refuses `bounded` reads until it reaches
  another. A node that keeps running serves them until the bound has passed.
- A node left alone cannot serve `as_of` a time after the last entry it holds.
  - If the nodes fail one after the other, the leader left notices the first
    loss and writes again, so the node can serve up to about a second before the
    last failure, as today. That takes an entry committed between the two
    failures: about a second to notice a follower's loss, one to two to replace
    a leader. Slow elections, an unfinished transaction, or a replica that is
    heard from only now and then can delay or prevent it.
  - If they fail together, or closer than that, the whole quiet period before is
    refused, of which today's history covers 30 s by default. Nothing changed in
    it: `bounded`, `session` and `as_of` the last entry give the same data. This
    cannot be avoided without writing while quiet: the others could restart with
    slow clocks and commit below the time the node answered for.
- While a node is missing, all ranges write once a second, as today, for as long
  as it takes.
- While a feed is open, or anything is written, every range writes about once a
  second, as today.
- A replica that lags far behind may fail a scan with `SnapshotExpired`, as
  today. Never a wrong page.

## 6. Found on the way

- A leader whose clock runs ahead makes `bounded` reads look fresher than they
  are, today, by up to the 0.5 s that nodes tolerate. Rule 1 fixes it.
- A strong multi-key read that the client splits can return an expired record,
  or miss an acknowledged write (issue #116).

## 7. Order of work

Astra puts it at 430 to 760 lines without tests, a rough guess. Each step is safe
by itself, and the entry once a second stays until the last:

1. Fix split multi-key reads (#116). Worth it whatever happens to the rest.
2. Rule 4, checked in the simulator: every read at every timestamp allowed,
   against a model with the full history, with lagging replicas, unfinished
   transactions, compaction and installed snapshots. If it fails, think again
   before going on.
3. Rule 1, checked against real time, with wrong clocks, failed leadership
   transfers and lost majorities. Followers serve more reads from here on.
4. Rules 2 and 3, then drop the entry once a second. Test that a settled cluster
   writes zero bytes over thousands of election timeouts, that a read-only one
   sends no follower read to the leader, and that entries come back when a
   follower or the leader is lost, and stop when it returns.

## 8. A much simpler alternative

The owner found the rules above too complicated. One rule could replace them:
**when no node has had a request for a minute, stop the entries; the next request
starts them again.** Nodes tell each other when they last had one, in messages
they send anyway. Everything else stays as it is today **[analysis]**. Nobody has
attacked this one.

- It adds no new way to decide that data is fresh: without entries, followers
  find their data too old and pass the read on, as they do today.
- A request anywhere keeps all ranges awake, so follower reads of data that is
  only ever read stay local.
- After a quiet minute, `bounded` reads at followers may go to the leader for up
  to about a second.
- A node left alone by an outage in a quiet spell cannot serve `bounded` reads,
  which today it can until the bound has passed, nor `as_of` a time in the spell.
- A cluster that is only read still writes once a second.
- Expired records stay on disk, hidden, until the cluster is used again.

## 9. Where it stands

| Option | Against it |
|---|---|
| Leave the entry once a second | An unused cluster writes to disk for ever. |
| §3: freshness on heartbeats, one target, cleanup by the clock, the snapshot check | Several rules to get right, for a small write a second. |
| §8: stop after a quiet minute | A cluster that is only read still writes; the first follower reads after a pause go to the leader. |
| Entries only on demand, range by range | Follower reads depend on the leader wherever nothing was written lately. The owner rejected it. |

Issue #116, found on the way, is a bug of its own and does not wait for this.
