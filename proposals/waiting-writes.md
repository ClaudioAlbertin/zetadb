# Proposal: writes that wait for their condition

Date: 2026-12-24. Status: proposal, not built. The owner asked for waiting
as an alternative to backing off and retrying, and decided that the order
of those who wait need not be strict: it is mainly there for speed. They
also asked for it on transactions from the start.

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

One option, `Wait` (`.wait(duration)` in Rust), on any single write or on a
transaction as a whole. It says how long to wait at most:

```go
// Take 3 from stock, or wait up to 30 seconds until there are 3.
left, err := db.Increment(ctx, "stock", zeta.Key("widget"), -3,
	zeta.Min(0), zeta.Wait(30*time.Second))

// Take both locks, or wait until both are free. Never holds just one.
locks, err := db.Txn(ctx, zeta.Wait(30*time.Second),
	zeta.InsertOp("locks", zeta.Key("a"), nil, zeta.TTL(10*time.Second)),
	zeta.InsertOp("locks", zeta.Key("b"), nil, zeta.TTL(10*time.Second)))
```

If the write fails for a reason that another write or an expiry can remove,
it waits and runs once that has happened. If the wait ends first, the
answer is the failure it would have had without `Wait`.

| The write failed because | With `Wait` |
|---|---|
| `IfExists`, `IfNotExists` or `IfValue` does not hold | waits |
| there is no record to update, or one to insert exists | waits |
| a unique index key is taken | waits |
| the sum of an increment is out of bounds | waits |
| `IfVersion` does not hold | fails at once: a version never comes back |
| anything else (no such keyspace, too large, ...) | fails at once |

A transaction fails at once if any failure it reports is of the second kind. It
does not report all: operations are not looked at while a condition fails. It takes
`Wait` as a whole: an operation inside it, or a write of a batch, that has the
option is refused.

### How long

The wait is separate from the call's timeout, because the two answer different
questions: how long the caller is willing to queue, and how long the cluster may
take to do the work.

- **The timeout does not count the wait.** The client's timeout, 5 seconds
  unless chosen, comes on top of it. Otherwise that default would cut every
  longer wait short, and the last try would have to fit before a deadline that
  the wait has used up.
- **It is per call, and the same in every language.** The timeout itself is not:
  a Go context can bring a deadline per call, while Rust has none and sets it on
  a client handle (`with_timeout`).
- **A Go context still ends the call,** wait included, if its deadline comes
  first or it is cancelled.
- **On the wire** a request carries both, as the time left in milliseconds, so
  clocks need not agree. One that is sent again carries what is left of the
  wait.

### Read, decide, write

To wait with `IfVersion` would be useless, so a client that reads before it
writes has to queue before it reads. A record serves as the lock:

```go
turn, err := db.Insert(ctx, "locks", zeta.Key("acct-7"), nil,
	zeta.TTL(10*time.Second), zeta.Wait(30*time.Second))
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

- **Arriving.** The write or transaction goes through the log like any other,
  with a flag that says it waits. If its result is one that waits (§2), or the
  lock of a cross-range transaction, no replica remembers it for its session,
  as with `Locked` today, so its sequence number can run again. Every other
  result is remembered and answered as now. Replicas tell the two apart by the
  result alone, so they decide alike. The leader lists what waits as it applies
  the entry, on the thread that applies all others, so no change slips in
  between.
- **One key is enough.** It is listed under one storage key that was in the way.
  A transaction may have failed on several. Any one will do, since it cannot
  succeed before that key changes. Which key:
  - a condition on a record: the record's, also when the record was found by a
    unique index, unless the index has no such entry: then the entry's;
  - a taken unique key: the index entry's;
  - a lock: the locked key.
- **Waking.** After an entry is applied, the leader looks up the keys it
  changed, if anything waits at all. Keys that a cross-range transaction
  releases count as changed, also when it aborts. For each key the leader
  tries what waits against its own state, without keeping the result, the
  longest waiting first. The try goes by the leader's clock (HLC), as the
  entry will. Then:
  - its session remembers a reply to it: an earlier copy, sent before a
    connection broke, has run. The leader proposes it, and the log returns that
    reply. Without this, a client could wait behind a lock that it holds;
  - it would succeed: the leader proposes it;
  - something else is in the way now: it is listed under that key instead;
  - it can no longer succeed, or is over a limit: the leader proposes it
    without the flag, so that the answer comes from the log.
- **Passing it on.** When a proposed one ends, in whatever way, the next is
  tried. One release thus wakes one waiter, or several if there is enough for
  several. One that fails after all, because another got in between, goes
  back to its place, and so does one refused as overloaded, which is tried
  again on the next turn.
- **A lock that stays.** If the lock of a cross-range transaction is still
  there after 200 ms, the leader has that transaction recovered, as requests
  that meet it do today.
- **Expiry.** If the record in the way has an expiry, it is also tried
  when that has passed. A lock whose holder died is handed on without
  waiting for the deletion that follows. For a taken unique key, the expiry is
  that of the record that owns it. If `set_ttl` brings that forward, what waits
  notices only when the record is deleted, up to about a second later.
- **Pacing.** What the leader proposes from the list is paced like a write that
  arrives (R-LAT-4).
- **The end of the wait.** The leader then proposes it a last time, without the
  flag, for which the call's timeout still leaves time. If a context's deadline
  comes first, the client shortens the wait so that some time is left. Its result is the answer
  and is remembered. So no older copy of the request can run after the client
  was told that it failed. If the entry does not commit in time, the outcome is
  unknown, as now.
- **Order.** The longest waiting that can run goes first. One that wants 1
  may pass one that wants 100: otherwise a request that never fits would
  hold up all. Writes that arrive meanwhile can get in first. Redis also
  serves the client that has waited longest first
  ([docs](https://redis.io/docs/latest/commands/blpop/)).
- **Change of leader.** The old leader answers what it has listed with
  `NOT_LEADER`, which is true: it did not run. Clients send them to the new
  one, where they line up as they arrive.

Waiting thus costs two log entries, however long it takes: one on arrival, and
one when the write runs or gives up. Losing a race costs one more.

### Transactions across ranges

No leader sees all their records, so the node that coordinates one does the
waiting. It works for every transaction, wherever its keyspaces live, but it
reacts more slowly than a list.

```mermaid
stateDiagram-v2
  [*] --> Attempt
  Attempt --> Answer: committed, or can never succeed
  Attempt --> Ask: a condition or operation failed
  Ask --> Ask: not yet (pause, 1 to 50 ms)
  Ask --> Attempt: every part would succeed,<br/>or one never can
  Ask --> Answer: the wait is over
```

- **An attempt** is a transaction as today: prepared on every range, then
  committed or aborted. It holds locks only while it runs. Nothing is held
  between attempts, so waiting cannot cause a deadlock.
- **Asking** is a new request between nodes, which only reads: the leader of
  each range tries its part, as for waking, and answers:
  - *yes*: the part would succeed;
  - *not yet*, with the holder if a lock is in the way: the coordinator has a
    holder recovered after 200 ms, as when any request meets a lock;
  - *never*, or over a limit: the coordinator makes an attempt, whose failure is
    the answer.
- **One yes at a time.** Otherwise a released lock would send every coordinator
  that waits for it into an attempt, all but one in vain, which are the retries
  of §1 again. After a yes, a leader answers *not yet* to others that touch the
  same keys, until that attempt has come through or 50 ms have passed. This is
  in memory only: a yes that is lost or doubled costs time or an attempt.
- **Asks are bounded.** The pauses are drawn at random around their length, and
  a leader over its budget of tries answers *not yet* without trying.
- **Polling, not a list.** A list at each range would react sooner. But its
  waiters sit on other nodes, which can die after they were woken. Not worth it
  unless measured. Several locks of one keyspace are in one range and use the
  list.
- **Each attempt after a wait begins anew,** with an age and the 8 seconds of
  R-TXN-6 of its own. With the old age, other nodes would take it for abandoned
  after 10 seconds and abort it.
- **When the wait is over,** the answer is the failure of the last attempt. It was
  true after the request began, it is in the logs, and an aborted attempt cannot
  run later: its id is not used again. An attempt under way has the call's
  timeout to finish, so that it is not cut off, which would turn a plain failure
  into an unknown outcome.
- **If the coordinator dies,** the client cannot know whether an attempt was
  under way, and reports an unknown outcome. That is so today (T-059), but
  waiting makes it likelier. A node that is stopped in an orderly way answers
  those between attempts with `NOT_LEADER`, so that they are sent elsewhere.

### Traps

- **A client must be able to release what others wait for.** Three limits
  could prevent that:
  - A connection is not read further once it has
    `--max-requests-per-connection` requests in hand. Waiting writes must not
    count.
  - A node refuses requests past `--max-requests`. Waiting writes may take at
    most half of it, also on a node that forwards or coordinates them.
  - A session cannot use a number 1,024 past the oldest one in flight, so one
    long wait would stop all other writes. Clients send waiting writes in a
    session of their own, opened with the first. There, one long wait can
    still hold up the 1,025th waiting write after it.
- **A caller that gives up** must not get the lock later. Today a write
  ended early may still run; with `Wait` it could do so seconds later. So
  clients tell the server that they gave up, by a new message. A closed
  connection counts as giving up too. A node that forwarded the write passes
  either on, since its connection to the leader is shared by all its clients.
  A coordinator makes no further attempt. The message names the request on its
  connection, not its sequence number, so that a copy sent since on another
  connection goes on waiting.
  This is best effort: a write already in the log still runs, and a lock's
  time to live covers that.
- **A long wait is not a dead connection.** Clients take a connection for silent
  if it brought no answer for a second while requests are open, and replace it
  when a call on it is cancelled. Waiting writes must not count.
- **Memory.** Waiting writes may take at most half of `--max-waiting-size`,
  so that they cannot crowd out others. Past this or the limit on their number,
  a write fails with `Overloaded`. No new setting.
- **Long lists.** The number of tries per applied entry is bounded, and so are
  the bytes they read, since a transaction can read a lot. The rest follows in
  the next turn (R-LAT-3).

### Limits to know

- **A transaction that needs much can starve.** One that waits for two locks
  runs only when both are free at once. Others that take one at a time can
  prevent that for as long as they keep coming. Across ranges it is more
  likely: what waits in a range's list is proposed at once and gets in before a
  coordinator asks again.
- **A doomed transaction may wait on.** One that waits for stock and also has an
  `IfVersion` is not tried when that record changes, only when the stock does.
  It then fails at the latest when the wait is over.

- **A node that hangs is noticed late.** While a write waits, the client cannot
  tell a node that says nothing because there is nothing to say from one that
  hangs with its connections open. It finds out when the wait and the timeout
  are over. A connection that breaks is noticed as today.

### Left out

- **Batches.** `Wait` on a write in a batch is refused.
- **Waiting reads.** A change feed does that.
- **A queue in the log.** Its order would survive a change of leader, but
  the order is not worth more replicated state.

An application that takes several locks one after another can deadlock with
another until one runs out of time. The guides should say to take them in one
transaction.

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

- **Spec**, in [PROPOSED] items: a new requirement in §3.1 for `Wait`,
  R-API-3 for a wait beside the deadline; R-API-6 for results that are not remembered and for the client's
  second session; R-LAT-4 for the pacing of what the
  leader proposes itself; R-TXN-6 for the age and the 8 seconds, which begin
  anew after a wait; R-WIRE-1 for the message that gives up a request; R-OBS-5
  for what counts as slow; the two sentences on versions in §2.
- **R-LAT-2** *(gated, in a decided section)* gains the limits on what waits.
  Nothing it says now changes.
- **Replica thread** *(gated)*: listing, waking and the change of leader sit
  where the leader proposes and applies entries. New are a flag in the log
  entry, that the leader proposes some writes by itself, and that a flagged write
  that has to wait is not answered when its entry is applied. Elections, leases,
  membership, how entries are replicated, and when a write that succeeded is
  acknowledged stay as they are.
- **Coordinator:** the loop around its attempts, and the request that asks. How
  one attempt commits, aborts or is recovered does not change.
- **Protocol and log entry:** how long a request may wait, a flag in the log
  entry on writes and transactions, the message that gives up, and the request
  between nodes that asks. All are approved in advance until the first release.
- **Settings:** none new. The descriptions of `--max-waiting-size`,
  `--max-requests` and `--max-requests-per-connection` change.
- **Cost when unused:** one check per applied entry.
- **Metrics:** how many writes wait and their bytes, and a stage of its own
  for the time. A request is not logged as slow for having waited, as for
  reads that wait for their timestamp.

**Order of building.** The list belongs in a core crate, so that the simulator
runs it. Each step is one or more commits:

1. The list, with single writes and transactions within a range.
2. The coordinator's waiting.
3. Both clients. `Wait` is offered on transactions only once 1 and 2 are done,
   so that it never depends on where a keyspace lives.

**Tests:** the linearizability checks with waiting writes in the mix. Under
crashes, lost replies and changes of leader, no waiting write runs twice, runs
after it was reported as failed, fails after it ran, or sleeps on while it could
run. The same for transactions across ranges, whose coordinator also dies
between and during attempts. A client with more waiting writes than any limit in
"Traps" can still release the lock. A dead holder's lock is handed on when it
expires.

**To measure,** small and on one machine: many clients on one lock, with `Wait`
and with retries, by handovers per second, time to get the lock and log
entries per handover. The same with two locks per transaction, in one range and
in two. If `Wait` is not clearly better, it should not be kept.

It touches how requests are routed and served, which
[replica-placement.md](replica-placement.md) also changes in its first stage,
and should follow that.

## 6. Question for the owner

Should this be built as described, the gated part of §5 included, once the
first stage of replica-placement.md is done?
