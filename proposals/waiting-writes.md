# Proposal: writes that wait for their condition

Date: 2026-12-24. Status: proposal, not built. The owner asked for waiting
as an alternative to backing off and retrying, and decided that the order
of those who wait need not be strict: it is mainly there for speed.

Statements about Zeta were read in the code or the spec, and other systems
have a source. The rest, the design included, is **[analysis]**.

## 1. The problem

Conflicts inside Zeta already wait: writes to one range run one after
another, and a request that meets the lock of a cross-range transaction
waits for it (R-TXN-6). What an application retries is a write whose
**condition** fails: a lock that is taken, stock that has run out. Then:

- **Each attempt costs a replicated write.** Conditions are checked as the
  log is applied, so one that fails has been through a consensus round.
- **The pause between attempts is a guess.** A long one leaves a free lock
  idle, a short one adds load.
- **Newcomers win.** A client that has backed off for long tries least often.

## 2. What it looks like

One option, `Wait` (`.wait()` in Rust), on any single write:

```go
// Take 3 from stock, or wait until there are 3.
left, err := db.Increment(ctx, "stock", zeta.Key("widget"), -3, zeta.Min(0), zeta.Wait())
```

If the write fails for a reason that another write or an expiry can remove,
it waits and runs once that has happened. If its time runs out first, the
answer is the failure it would have had without `Wait`.

| The write failed because | With `Wait` |
|---|---|
| `IfExists`, `IfNotExists` or `IfValue` does not hold | waits |
| there is no record to update, or one to insert exists | waits |
| a unique index key is taken | waits |
| the sum of an increment is out of bounds | waits |
| `IfVersion` does not hold | fails at once: a version never comes back |
| anything else (no such keyspace, too large, ...) | fails at once |

Transactions and batches do not take it at first (§3, "Left out"). Taking
stock, a lock, or a turn to read and write needs single writes only.

### Read, decide, write

To wait with `IfVersion` would be useless, so a client that reads before it
writes has to queue before it reads. A record serves as the lock:

```go
turn, err := db.Insert(ctx, "locks", zeta.Key("acct-7"), nil,
	zeta.TTL(10*time.Second), zeta.Wait())
acct, err := db.Get(ctx, "accounts", zeta.Key(7))
// decide
_, err = db.Txn(ctx,
	zeta.Require("locks", zeta.Key("acct-7"), zeta.IfVersion(turn)),
	zeta.UpdateOp("accounts", zeta.Key(7), next, zeta.IfVersion(acct.Version)),
	zeta.DeleteOp("locks", zeta.Key("acct-7")))
```

The lock only saves work. The conditions keep the data correct, also when a
client stalls until its lock has expired: its transaction then aborts. So
data in Zeta needs no fencing token. Something outside Zeta still does
(T-100). etcd's locks work alike: a lock is a key that exists while it is
held, for transactions to check
([docs](https://etcd.io/docs/v3.5/dev-guide/api_concurrency_reference_v3/)).

This relies on a lock's version never coming back once the lock is deleted and
taken again. R-DATA-11 says so: all versions come from one counter. But
R-TXN-10 calls a version a "per-record counter", and R-DATA-11 has the commit
timestamp take over its role later. Both sentences need correcting.

R-TXN-2 stands: Zeta holds no lock of its own while it waits for a client.

## 3. Design

```mermaid
sequenceDiagram
  participant A as client A (has the lock)
  participant L as leader of the range
  participant B as client B
  B->>L: insert lock, wait
  Note over L: committed and applied, but the lock exists:<br/>B is listed in memory
  A->>L: delete lock
  Note over L: committed and applied:<br/>who waits for this key?
  L-->>A: ok
  Note over L: B's insert would succeed now:<br/>propose it again
  L-->>B: ok, version
```

**The rule everything rests on:** the list of waiting writes is a hint in the
leader's memory. It decides when to propose a write, never what to answer:
**every answer comes from the log**, as now. A list that is lost, late or
wrong costs time and never correctness.

- **Arriving.** The write goes through the log like any other, with a flag
  that says it waits. If it fails for a reason of §2, no replica remembers
  that failure for its session, as with `Locked` today, so its sequence
  number can run again. The leader lists it under the storage key in the way:
  the record's, or the unique index entry's. It does so as it applies the
  entry, on the thread that applies all others, so no change slips in between.
- **Waking.** After an entry is applied, the leader looks up the keys it
  changed, if anything waits at all. Keys that a cross-range transaction
  releases count as changed, also when it aborts, since it may have been in
  the way. For each key the leader tries the waiting writes against its own
  state, the longest waiting first, and proposes the first that would succeed.
  One that would fail on another key is listed under that one instead. The try
  goes by the leader's clock (HLC), as the entry will.
- **Passing it on.** When the proposed write ends, in whatever way, the next is
  tried. One release thus wakes one waiter, or several if there is enough for
  several. A write that fails after all, because another got in between, goes
  back to its place, and so does one refused as overloaded, which is tried
  again on the next turn.
- **Expiry.** If the record in the way has an expiry, the write is also tried
  when that has passed. A lock whose holder died is handed on without
  waiting for the deletion that follows.
- **Running out of time.** Shortly before the client's deadline, the leader
  proposes the write a last time, without the flag. Its result is the answer
  and is remembered. So no older copy of the request can run after the client
  was told that it failed. If the entry does not commit in time, the outcome is
  unknown, as now.
- **Order.** The longest waiting that can run goes first. One that wants 1
  may pass one that wants 100: otherwise a request that never fits would
  hold up all. Writes that arrive meanwhile can get in first. Redis also
  serves the client that has waited longest first
  ([docs](https://redis.io/docs/latest/commands/blpop/)).
- **Change of leader.** The old leader answers its listed writes with
  `NOT_LEADER`, which is true: they did not run. Clients send them to the new
  one, where they line up as they arrive.

A write that waits thus costs two log entries, however long it waits: one on
arrival, and one when it runs or gives up. Losing a race costs one more.

### Traps

- **A client must be able to release what others wait for.** Three limits
  could prevent that:
  - A connection is not read further once it has
    `--max-requests-per-connection` requests in hand. Waiting writes must not
    count.
  - A node refuses requests past `--max-requests`. Waiting writes may take at
    most half of it, also on a node that forwards them.
  - A session cannot use a number 1,024 past the oldest one in flight, so one
    long wait would stop all other writes. Clients send waiting writes in a
    session of their own, opened with the first. There, one long wait can
    still hold up the 1,025th waiting write after it.
- **A caller that gives up** must not get the lock later. Today a write
  ended early may still run; with `Wait` it could do so seconds later. So
  clients tell the server that they gave up, by a new message. A closed
  connection counts as giving up too. A node that forwarded the write passes
  either on, since its connection to the leader is shared by all its clients.
  This is best effort: a write already in the log still runs, and a lock's
  time to live covers that.
- **Memory.** Waiting writes may take at most half of `--max-waiting-size`,
  so that they cannot crowd out others. Past this or the limit on their number,
  a write fails with `Overloaded`. No new setting.
- **Long lists.** The number of tries per applied entry is bounded, and the
  rest follows in the next turn (R-LAT-3).

### Left out

- **Transactions.** They can fail on several keys, and one across ranges on
  several nodes. Allowing `Wait` only within a range would be worse than
  not at all: users do not choose where keyspaces live. If someone needs to
  take several locks at once, this is the next step.
- **Batches.** `Wait` on a write in a batch is refused.
- **Waiting reads.** A change feed does that.
- **A queue in the log.** Its order would survive a change of leader, but
  the order is not worth more replicated state.

An application that takes several locks one after another can deadlock with
another until one runs out of time. The guides should say to take them in a
fixed order.

## 4. Alternatives

- **A request that only waits,** after which the client sends its write
  again, like the watches of FoundationDB, which tell a client that a key
  changed ([docs](https://apple.github.io/foundationdb/developer-guide.html)).
  It needs no change to sessions or the log. But each handover takes another
  round trip, and a client that dies after it was woken leaves the others
  asleep. Waking everyone instead brings back the retries.
- **Retries inside the client library.** Simplest, and none of §1 improves.
- **A lock service of its own.** More API for what a record and `Wait` do.

## 5. What changes

- **Spec**, all in [PROPOSED] items: a new requirement in §3.1 for `Wait`;
  R-API-6 for failures that are not remembered and for the client's second
  session; R-LAT-2 for the limits; R-WIRE-1 for the message that gives up a
  request; the two sentences on versions in §2.
- **Replica thread** *(gated)*: listing, waking and the change of leader sit
  where the leader proposes and applies entries. What is replicated, elected
  or acknowledged, and when, stays as it is.
- **Protocol and log entry:** a flag on writes, and the new message. Both are
  approved in advance until the first release.
- **Settings:** none new. The descriptions of `--max-waiting-size`,
  `--max-requests` and `--max-requests-per-connection` change.
- **Cost when unused:** one check per applied entry.
- **Metrics:** how many writes wait and their bytes, and a stage of its own
  for the time. A request is not logged as slow for having waited, as for
  reads that wait for their timestamp.

It is one stage, in several commits. The list belongs in a core crate, so that
the simulator runs it.

**Tests:** the linearizability checks with waiting writes in the mix. Under
crashes, lost replies and changes of leader, no waiting write runs twice, runs
after it was reported as failed, fails after it ran, or sleeps on while it could
run. A client with more waiting writes than any limit in "Traps" can still
release the lock. A dead holder's lock is handed on when it expires.

**To measure,** small and on one machine: many clients on one lock, with `Wait`
and with retries, by handovers per second, time to get the lock and log
entries per handover. If `Wait` is not clearly better, it should not be kept.

It touches how requests are routed and served, which
[replica-placement.md](replica-placement.md) also changes in its first stage,
and should follow that.

## 6. Question for the owner

Should this be built as described, the gated part of §5 included, once the
first stage of replica-placement.md is done?
