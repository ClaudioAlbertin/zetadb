# Proposal: an idle cluster that writes nothing

Date: 2026-12-25. Status: proposal, not built. It changes replication, so it
needs the owner's approval.

Worked out in three rounds between two Claude Opus agents and GPT-6.3 Astra:
three designs written independently, then each attacked by the others, then one
merged design attacked again. All of it is reasoning from the code
**[analysis]**: nothing was built or simulated. The final combination in §3,
for `session` reads, has not been through another round.

## 1. The problem

The leader of an idle range adds an `Advance` entry to the log about once a
second (R-TXN-10, E-0130), and every replica syncs it. The entry moves the
range's commit timestamp up to the clock. Followers serve `bounded`, `session`
and `as_of` reads by it, change feeds take their watermarks from it, and
applying it deletes expired records and old delete markers.

The owner's requirements: nothing written when nobody uses the cluster;
follower reads that never depend on the leader, however long ago the last write
was; no worse than today when nodes are lost; no answer that turns out wrong
after any mix of crashes, restarts, partitions and wrong clocks; no slower
failover or strong reads; no new settings, no more messages.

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

**Freshness, for `bounded`.**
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

**`session`.**
- Responses carry a session token beside the timestamp read at: the smaller of
  that and the range's last commit that changed or expired something. The
  reported timestamp keeps its meaning.
- Nodes pass on the highest token they know, in memory, on messages they send
  anyway. A range behind it proposes an `Advance`, stamped with the clock, once
  a second at most, and only once its clock has reached the token.
- An `Advance` that changes nothing raises no token, so ranges do not set each
  other off: each writes about once after the last change, then stops.

**`as_of` and feeds.** `Advance` while such reads or feed polls came within the
last 10 s, at the leader or at a follower, which says so in its status message.
Every poll counts, empty ones too.

**Cleanup.** The leader's clock says when a record or a delete marker is due.
Markers that an unfinished transaction holds back do not cause entries.

**History, for scans and large multi-key reads.** On a range without recent
writes a snapshot is old from the start, and today the first write would expire
it at once.
- An entry applied more than a second after the one before, with no transaction
  unresolved in between, stores the gap between the two. The state is the same
  throughout a gap.
- The history floor is the start of the gap that the engine's horizon lies in,
  if any, else as today; never below an installed snapshot's.
- Pins on a snapshot below the horizon hold the horizon where it is.

**After losing contact, or on a clean stop,** a follower saves its last
evidence once, so that it can go on after a restart.

## 4. What remains

| Limit | Avoidable? |
|---|---|
| While a feed is open or recent `as_of` reads keep coming, the ranges concerned write about once a second. | No: it is a promise that has to survive a restart. |
| A node left alone cannot serve `as_of` for the last moments before the outage, unless someone was using them. Today it can, up to about a second before. | No. It answers for T; the others restart with slow clocks and commit below T. |
| A node that crashes in a healthy, quiet cluster and comes back alone may refuse `bounded` reads until it reaches another. | No. Its disk looks the same as that of a node cut off long ago; only regular writes would tell them apart. |
| `bounded` below about 0.4 s may go to the leader. Today that is so below about a second. | Only with more messages. |
| While any range is written, the others still write about once a second, as today. | Perhaps, with a session timestamp per range, which the owner decided against (E-0154). |
| A follower more than 30 s behind may fail a scan with `SnapshotExpired`, as today. Never a wrong page. | Not looked into. |

Astra and Opus disagree on one point: after a restart, the age of saved evidence
rests on the wall clock. Opus accepts it, as today's rule does the same; Astra
would not. It is the last step, and can be left out.

## 5. Found on the way

- A leader whose clock runs ahead makes `bounded` reads look fresher than they
  are, today, by up to the 0.5 s that nodes tolerate. §3 fixes it.
- A strong multi-key read that the client splits can return an expired record,
  or miss an acknowledged write (issue #116).

## 6. Order of work

Each step is safe by itself, and the entry once a second stays until step 6:

1. Fix split multi-key reads (#116).
2. Gaps and pins.
3. Freshness on heartbeats. Followers serve more reads from here on.
4. Entries on demand for `as_of` and feeds.
5. Cleanup by the clock.
6. Session tokens; then drop the entry once a second. Only this makes an idle
   cluster silent.
7. Saved evidence.

**Tests that must pass, in the simulator:**
- every read at every timestamp allowed, against a model with the full history,
  with lagging replicas, unfinished transactions, compaction and snapshots
  (before step 3);
- `bounded` reads against real time, with wrong clocks, failed leadership
  transfers and lost majorities (before step 4);
- a read-only client beside an open feed: no `session` read reaches the leader
  once settled;
- a settled cluster writes zero bytes (before the entry is dropped).

## 7. For the owner

Build it in this order, stopping to report after step 3?

Recommended: yes. Steps 1 to 3 are worth having even if the rest is never
built. It is clearly more work than writing entries only on demand, which was
the first idea, but that would have made follower reads depend on the leader.
