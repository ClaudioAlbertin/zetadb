# Proposal: an idle cluster that writes nothing

Date: 2026-12-25. Status: proposal, not built. It changes replication, so it
needs the owner's approval.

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
- While a leader does not hear from one of its range's replicas, it raises M to
  its clock, so entries come once a second as today until all are back. A
  cluster that has lost a node is not settled, and its next loss may leave a
  node alone. (Added after the rounds; not attacked yet.)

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
- If a quiet cluster loses its majority all at once, or a node is cut off from
  all others at once, a node left alone cannot serve `as_of` a time between the
  last entry and the outage. If the nodes fail one after the other, it can, up to
  about a second before the last failure, as today. What is lost is at most the
  history kept (30 s by default), in which nothing changed: `bounded`, `session`
  and `as_of` the last entry give the same data. This rest cannot be avoided
  without writing while quiet: the others could restart with slow clocks and
  commit below the time it answered for.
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
   writes zero bytes, and that a read-only one sends no follower read to the
   leader.

## 8. For the owner

Build steps 1 and 2, then report before replication changes?

Recommended: yes. Step 1 fixes a bug, and step 2 decides cheaply whether the
rest stays this simple. Neither touches replication.
