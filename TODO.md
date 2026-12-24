# Zeta — TODO

Work that is deferred, and issues noticed in passing, so that nothing is
dropped or forgotten. [ROADMAP.md](ROADMAP.md) holds the stages and larger
themes, and [GitHub issues](https://github.com/ClaudioAlbertin/zetadb/issues)
the concrete next steps. This file holds what is further off, and issues noticed.

How to use it:
- Read it at the start of a session. Add an item whenever you defer work or
  notice a problem you are not fixing now, in the same commit as the work
  that led to it, if there is one.
- One item: an ID (`T-nnn`, never reused), the date it was added, one or two
  lines on what and why, and links to the spec (R-…, Q-…), EVOLUTION (E-…)
  or research it relates to.
- Delete an item when it is done; the commit and EVOLUTION keep the history.
  Move it between sections as its priority changes.
- Items that need the owner's decision or approval say so.

## Now and next

They are [issues on GitHub](https://github.com/ClaudioAlbertin/zetadb/issues)
since 2026-12-24 (E-0274), so that the owner can plan them on a board and start
an agent on one. Todo holds what was "Now", Backlog what was "Next". New work of
that kind becomes an issue, not an entry here.

Where the documents name an entry that moved:
T-003 is #57, T-004 is #58, T-005 is #59, T-006 is #60, T-007 is #61, T-008 is
#62, T-021 is #33, T-035 is #21, T-038 is #23, T-039 is #24, T-040 is #25,
T-041 is #22, T-042 is #32, T-043 is #31, T-044 is #30, T-045 is #29, T-046 is
#28, T-047 is #26, T-048 is #27, T-050 is #47, T-053 is #49, T-054 is #46,
T-056 is #53, T-058 is #52, T-059 is #50, T-060 is #51, T-061 is #20, T-064 is
#16, T-065 is #18, T-066 is #17, T-067 is #19, T-068 is #54, T-069 is #55,
T-071 is #15, T-072 is #12, T-073 is #35, T-074 is #44, T-075 is #45, T-076 is
#36, T-078 is #42, T-079 is #43, T-080 is #41, T-082 is #40, T-084 is #37,
T-085 is #39, T-086 is #38, T-087 is #11, T-088 is #10, T-089 (on the gateway) is #56, T-090 is
#9, T-107 is #14, T-108 is #13, T-115 is #48, T-120 is #34.

## Later

- T-116 · 2026-12-24 · An insert in a transaction that leaves an existing
  record in place and lets the rest go on, as SQL's `ON CONFLICT DO NOTHING`
  does (R-API-1, R-TXN-8). Today a failed insert aborts everything, so it
  takes a second transaction without the insert. Suggested: an option of
  insert, `SkipIfExists()` in Go and `.skip_if_exists()` in Rust. Not
  `IfNotExists`: a condition that does not hold aborts everywhere else. A key
  taken in a unique index would still abort. The owner put it off.
- T-062 · 2026-12-18 · Review how long history is kept: done (E-0152),
  scans hold their snapshots on the node serving their pages. Left: a
  scan whose node is lost partway gets only the 30 s window elsewhere;
  `AsOf` reads and change feed rounds still have only the window.
- T-009 · 2026-12-17 · Relaxed durability (R-STOR-3, Q-26, E-0070): a
  majority in memory or the leader alone, the bound on disk lag, how it is
  chosen. Benchmark it like for like against the others' relaxed modes:
  Postgres with `synchronous_commit = off` (3 nodes too), Redis with
  `appendfsync everysec`, RocksDB without a log sync.
- T-024 · 2026-12-17 · Real-cluster histories are now checked by an
  end-to-end test (E-0080), but it is weak: seeded bugs that the
  simulator catches pass it. Record histories in the benchmark driver
  too, over long runs with faults injected (partitions with a proxy,
  paused processes), where the rare windows actually occur.
- T-025 · 2026-12-17 · Sessions (R-API-6): the client registers a session
  on its first write, one extra round trip per client. A server could
  register implicitly on first use, at the cost of letting an evicted
  session come back unnoticed. Also measure what remembering a reply
  costs per write (one more key in the same engine write). Remembered
  replies can reach gigabytes in the worst case (E-0075), more so since a
  transaction may have any number of operations (E-0224): weigh lower
  limits, a byte budget, or a way for a client to end its session.
- T-012 · 2026-12-17 · Storage-fault recovery in the log (P3) and
  replacement nodes joining as learners (P4). Consensus changes: gated.
- T-013 · 2026-12-17 · Compaction is 63% of a write's CPU (E-0065
  profile): CRC 14%, memmove 11%, read syscalls 10%. Candidates: verify
  each block's CRC once, fewer copies in the merge, larger reads.
- T-018 · 2026-12-17 · Runs keep only the newest version of each key. The
  memtable keeps every version, tagged with its commit sequence number,
  but flushes (`Memtable::for_each_latest`) and compactions write one, and
  a run entry's `ts` field is always 0 (`lsm/run.rs`, E-0045, E-0047).
  Stage 3 needs snapshot reads at a timestamp (R-STOR-4, R-CONS-2,
  R-CONS-3, R-CDC-5), so flushes and merges must keep every version newer
  than a retention horizon, plus the newest one older than it, stamped
  with replicated HLC timestamps rather than local sequence numbers.
  Revisit when stage 3 starts, and before any change to what flushes or
  merges write.
- T-019 · 2026-12-17 · Memory grows with the data. Every open run keeps
  its bloom filter (10 bits per key) and its block index in memory
  (`lsm/run.rs`, ARCHITECTURE §3.5). An index entry is a heap-allocated key
  plus offset and length, about 80 bytes per 4 KiB block [analysis], so
  with 1 KiB values the two come to roughly 1–2% of the data: 1–2 GB per
  100 GB stored. Keys over 4 KiB, possible since E-0224, get a block
  each, so all of them are in memory: hold a short separator instead. That conflicts with a fixed memory budget (R-EXEC-2,
  R-K8S-4) once nodes hold a lot of data. Options: partitioned indexes and
  filters paged through the block cache, as RocksDB does
  (`research/rocksdb.md` §2.3); filter bits budgeted per level (Monkey,
  `research/lsm-research-2015-2026.md`). First measure the real bytes per
  run, and settle how much data a node is meant to hold (the spec does not
  say), since that decides when this matters. Not urgent.
- T-033 · 2026-12-17 · Forwarding (E-0087; a session write retried
  through forwarding is tested): test a forward to a node that lost
  leadership; remember failed connects to a peer for a moment, so
  requests to an unreachable leader fail fast instead of each trying to
  connect. Forwarding runs on tokio sockets, outside the simulator.
- T-032 · 2026-12-17 · A graceful stop within one election timeout of a
  peer's restart leaves its ranges without a leader for an election
  (about 150 ms in tests): the restarted peer refuses every vote for its
  first election timeout, so its lease promises hold (replica.rs), and
  that includes a hand-off candidate's. Granting a vote whose request
  carries Raft's transfer context looks lease-safe: such a candidate
  holds a term only the current leader could have sent it, and that
  leader revoked its lease before sending. It is a consensus change, so
  it needs a simulation case first. Kubernetes readiness gating may make
  it rare in practice (R-HA-4).
- T-031 · 2026-12-17 · Ranges in the server (E-0084; nodes check each
  other's range count since E-0088, and failover and graceful stops
  with several ranges are tested, as is a session evicted in one range).
  Unit-test the client's per-range state.
- T-030 · 2026-12-17 · Simulate crashes inside a pass (between a range
  install and its log reset) and uneven load across ranges (E-0082).
  Compactions no longer sync the log (E-0086).
- T-029 · 2026-12-17 · Range snapshots in a shared engine (E-0081):
  before replicas use them, bound the receiver's memory (cut the run, or
  install several level-0 runs), keep one cursor over the old state
  instead of a scan per entry, budget deletions per chunk, and
  crash-test the install. M3 must move range identity out of keyspace
  ids. (Installs no longer wait for merges under the write lock.)
- T-028 · 2026-12-17 · Shared-log retention (E-0085): a range that pins
  the oldest segment past the log limit now compacts. Still open: the
  log's size is bounded by ranges times their limit, not by one limit
  per node; rewriting a pinning group's few live records forward (Raft
  Engine) would avoid snapshots for lagging followers.
- T-027 · 2026-12-17 · Measure a large snapshot (E-0077): how long a
  follower takes to catch up from 10 GiB, what serving it does to the
  leader's write latency (a latency gate with a snapshot in progress,
  R-VER-4), and whether twice `max_log_bytes` is enough to avoid restarts
  under steady writes. Count snapshot bytes in the peer queues while at
  it: they are bounded in messages, not bytes.
- T-026 · 2026-12-17 · Snapshots send every key (E-0077), so a large
  state costs a full scan on the leader and a full rewrite on the
  follower. Shipping the pinned view's immutable runs instead would copy
  files without decoding them; it needs a way to install runs alongside
  `replace_all_sorted`, and installing only a range needs range
  tombstones (E-0045). Related to T-012. Measure a large snapshot first.

- T-102 · 2026-12-23 · **Range conditions**: a transaction that commits
  only if a range of keys still holds what a scan found. `version == v` on
  each record misses new ones; today only a counter that every writer of
  the range changes catches them. Design first: how the client says what
  it saw (a digest of keys and versions, or a timestamp), the bound on
  what is read again at commit, and transactions across ranges, which lock
  keys and would have to keep others out of a range.

- T-103 · 2026-12-24 · **Settings that must be the cluster's** (R-K8S-4,
  E-0227). The election timeout, the clock difference allowed (500 ms) and
  the sessions remembered per range (16,384) are chosen values too, but
  nodes that differ in them are unsafe: they would have to be stored with
  the cluster and changed through its log. The session window stays fixed.
- T-106 · 2026-12-24 · **Bound what one log entry makes a node write.** A
  transaction's work is bounded (E-0226), but an entry holds up to 1024
  single writes or transactions, and a single write may rewrite a whole
  record: `set_ttl` on a thousand records of 1 MiB is a gigabyte in one
  commit. A few hundred transactions close to their own bound are far more.
  The leader counts only the bytes of the requests when it fills an entry.
- T-112 · 2026-12-24 · **Observability: untested** (E-0240, E-0242,
  E-0244). No test
  with a cluster has a transaction run out of time on a range that does not
  answer (`no_answer_from_range`). The metrics read from `/proc` were written
  on macOS and have not been seen on Linux. What timing each request by stage
  costs was not measured, nor what recording spans does with a collector
  (R-OBS-6), which allocates for each request.
- T-110 · 2026-12-24 · **Metrics for each range** (E-0239) are affordable
  while a cluster has few ranges. Before ranges split, decide what stays for
  each and what becomes a sum or a worst value for the node.
- T-109 · 2026-12-24 · **Change feed size limit: loose ends** (R-CDC-5,
  E-0228; commit bcefd84 calls it T-107). Two things cost more than they need to with a size and no time.
  The purge walks past the feed entries of live records to find markers, so
  after loading 100 million records the first purge starts late, and a
  steady stream of deletions can go gigabytes over the size before it
  catches up; it could skip ahead to the oldest marker instead. And the
  sizes have a row for each minute with a deletion, all read every 5 s,
  which after years of few deletions is hundreds of thousands. Untested: a
  size limit reached by several ranges together, and a purge that stops at
  its 16 MiB of keys.
- T-105 · 2026-12-24 · **Large values in pieces.** One message holds a
  whole value, so a very large one holds up its connections and is limited
  by protobuf (E-0219). Only if someone stores such values.

- T-100 · 2026-12-23 · **Needs more thought before anything is built:
  distributed locks, and what they would need.** A lock is already
  possible: `put` with `not_exists` and a time to live, and a delete on
  condition of its version. Missing are a fencing token and a client
  helper that does it all. Wanted: a lock released or expired
  leaves nothing behind.
  - **Fencing token.** The version works only because of how versions are
    assigned today; R-DATA-2 promises no order once the record is deleted.
    A counter kept beside the locks leaves a record behind. The commit
    timestamp of the write that took the lock needs no storage and always
    rises within a range (R-TXN-10). But a write now reports its commit
    timestamp or a later one (E-0139), and a later one could exceed the
    next holder's.
  - **Exact timestamps and retries.** A retry gets the remembered reply
    (R-API-6), which holds no timestamp. Storing it costs about 8 bytes a
    reply and a format change. Open: could it be kept in memory only? A
    restart or failover, when retries are likeliest, would lose it, so the
    retry would have to say that the timestamp is unknown, and the client
    give the lock up and take it again.
  - **Locks in memory only,** never in the log, are the other reading of
    that question. A new leader would not know who holds what, so it would
    have to grant nothing until every lock the old one gave has expired,
    and tokens would need another source.
  - **Renewal.** By `set_ttl`, which is built (R-API-10).
  - **Waiting** for a lock: [waiting-writes.md](proposals/waiting-writes.md)
    proposes it for any write with a condition, and waits for the owner. It
    also shows that data in Zeta needs no fencing token: the transaction
    that writes it requires the lock's version. A token is only for what
    lies outside Zeta.
- T-114 · 2026-12-24 · Lower what additional ranges cost, asked for by the
  owner, so that a cluster can start with many. Idle, with every range on
  each of three nodes, a node used about 1% of a core and 18 MB with 1
  range, 3% and 76 MB with 12, 9% and 79 MB with 64, 27% and 85 MB with
  256 (one run, [replica-placement.md](proposals/replica-placement.md) §6).
  Profile first. Candidates: one heartbeat per node pair, which R-REPL-2
  asks for and does not exist yet; idle ranges that stop ticking; one
  message per node pair instead of an `Advance` entry per range and second
  (E-0130); and what each replica thread allocates, which memory seems to
  follow.

## Issues

- T-127 · 2026-12-24 · **Bug**: a strong `get_many` that takes several
  requests (over 1000 keys, or the byte limit) can miss an acknowledged
  write (R-CONS-1, E-0279). Its first request waits only for locks on its
  own keys, and the others read as of its timestamp, which may lie below
  the commit timestamp of a transaction acknowledged but not yet resolved.
  In both clients. Suggested: the server waits for all locks of the
  keyspace, as a scan does, when more requests are to follow.
- T-128 · 2026-12-24 · **Needs the owner**: a write can commit below a
  cross-range transaction acknowledged before it, though they share a range,
  which R-CONS-7 does not permit (E-0279). Rare, and seen only by `as_of`
  reads and change feeds.
- T-125 · 2026-12-24 · `--follower-log-size` is per range (1 GiB) and held
  in memory. With 12 ranges by default, a node whose ranges are all busy
  while a follower is down may hold 12 GiB, where one range held 1. Make
  it a budget of the node, shared by its ranges, or keep the entries on
  disk only.
- T-117 · 2026-12-24 · Left over from T-091 (E-0253), both only with
  `--ack memory`. First, a possible bug, not reproduced: in a group of two
  voters, a forgetful leader always ends its recovery by the timeout, with a
  short log that may lack the last removal. The removed node, if it has not
  applied its removal, might then win with that vote, or the forgetful node
  with the removed one's, after a single failure. Refusing votes to
  candidates outside one's own members covers only the first. A fix changes
  consensus, so it needs the owner. Second, the simulator restarts a node
  that gave up as forgetful, while the server writes `CLEAN` for it, so the
  simulated node votes later than a real one would.
- T-096 · 2026-12-22 · **Needs the owner (gated)**: a possible fault in
  consensus code, found by reading and not reproduced: `check_role` misses
  leadership lost and regained between two calls, which could leave reads
  unanswered.

- T-118 · 2026-12-24 · `--ack memory`, left over from E-0257:
  - An acknowledgement a node sent before it crashed may reach the leader
    after the node, back up, asked how far to catch up. The leader then
    counts an entry the node lacks, until the node refuses the next append.
    If the leader fails right then, an acknowledged write can be lost. It
    takes a leader that reads the closed connection after the new one.
    Naming the process's start in each acknowledgement would close it.
  - The simulator runs `Ack::Memory` with three nodes only, where a replica never
    takes the place of one that is up. Moves are tested with `Ack::Disk`.
  - After a majority failed at once, so outside the mode's promise (E-0189):
    a node may come back with entries it had committed and the others
    lost. As the code reads, its log then never matches the leader's: it
    refuses each append and stays behind for good, while the leader takes
    it to hold what it says it committed. Reproduce it. Taking the
    leader's state would delete the only copy of those writes, so what
    should happen is the owner's to decide.
  - A group whose nodes all crashed waits ten election timeouts before it
    elects a leader (E-0189). It could do so once every voter is back, as nobody
    can then hold more.

- T-098 · 2026-12-22 · Overload, small gaps left by E-0208. A
  cross-range transaction whose prepare is refused by pacing until the
  deadline ends as `Unavailable`, although that part certainly did not
  run, and its other parts keep their locks meanwhile (`coord::refuses`
  leaves `Overloaded` out; E-0199 chose to retry). And a connection that
  never sends a whole first frame is under no limit or timeout
  (`handle_conn`). If the resend of a batch is refused as a whole,
  a batch reports a write of unknown outcome at once, where a single
  write would ask until its deadline (`batch_in`). A step of
  `delete_range` that ran in part can answer `NotLeader` or `Overloaded`;
  trying again is safe, but the count returned is then too low.

- T-113 · 2026-12-24 · When three nodes started together for the first time,
  some of them lost connections a second later, and logged an outage that was
  none (seen twice, in `deploy/observability`). Probably [not verified] they
  had reached the listener that the others use while they found the cluster
  (`join.rs`), which goes away; a link learns that it is dead only with its
  first message, as it sends its hello with that.

- T-099 · 2026-12-23 · Tests: the simulator does not run the server's check
  of a strong read against the clock (`current_read`, R-API-9), so only
  end-to-end tests on one node cover it. That a record stays gone when a
  node with a slower clock takes over follows from commit timestamps never
  going back, and no test tries it with the check in place. Moving the
  check into `zeta-replica` would let the simulator run it.

- T-097 · 2026-12-22 · Tests: a cluster helper for e2e.rs, its tests in
  files by topic within one test target, and the simulators' shared code in
  one place, drawing random numbers in the same order so that the
  regression seeds still reproduce.

- T-094 · 2026-12-22 · **Needs the owner (a test expectation):
  `a_forgetful_follower_neither_loses_a_write_nor_stalls` asserts more
  than `--ack memory` promises.** Seed 673327989001193: with the leader
  cut off, the forgetful follower's recovery ran out while the leader's
  three campaigns each lost a message to the simulator's 1% loss, so it
  voted for a node with a shorter log, which overwrote committed entry 8.
  R-STOR-3 and E-0189 count a node cut off while another recovers as a
  majority failure, so the loss is allowed, but the test assumes any cut
  shorter than the fallback survives. Options: stop the run as "gave up
  recovering" once the follower stops recovering with no leader (tried:
  the seed passes, 960 seeds show one such stop and no failure); give
  this test a lossless network; or a replica change that extends the
  fallback when a longer log asks for a vote, which can deadlock two
  forgetful nodes. Changing the expectation needs an EVOLUTION entry.

- T-092 · 2026-12-22 · **Needs the owner (gated): a replica answers
  NotLeader for a write that may still commit** (R-API-5, E-0201). Found
  by the extended tier: `replicated_group_is_consistent_under_faults`,
  seed 726684429000278 (not `--ack memory`). `drop_lost`
  (`crates/zeta-replica/src/replica.rs`, from 0873f34) fails a pending
  proposal with `not_leader()` when this node's log no longer reaches
  its index or holds another term's entry there; the replaced-pending
  branch of `propose_data` does the same. Neither proves the entry
  cannot commit: in the seed, node 2's (1375, 17) was overwritten in
  memory by node 1's (1375, 18) and failed NotLeader, node 2 crashed
  before that reached disk, came back with (1375, 17), won term 19 with
  the lagging node 3's vote, and committed it. A client that retried
  after NotLeader would apply the write twice. A 5-node group can do the
  same without a crash. Proposed fix: answer `unknown_outcome()` in both
  places, as snapshot install already does for the indexes it covers;
  0873f34's purpose (no stalled resolved timestamp) is kept. Tried in a
  diagnosis worktree: the seed passes, and the default `sim` and
  `ranges_sim` seeds (including seed 89) still pass; tiers not run.
  Cost: a client without a session hears Unavailable rather than a safe
  retry in this rare case. A finer alternative keeps such proposals
  pending without blocking `advance_if_idle`, settling them when an
  entry commits at their index. Then add the seed to `REGRESSIONS`.



- T-063 · 2026-12-18 · Open points from the review of commit timestamps
  and versions (E-0123, E-0124):
  - a history floor at a snapshot install, so reads below it are refused
    (phase 3, with reads at a timestamp);
  - the peer-frame clock check compares against an HLC that already
    observed other nodes' time, so one node far ahead can make healthy
    nodes refuse each other; a node that refuses everything still sends;
  - per-commit meta keys (applied index, commit timestamp) keep a
    version per commit for the history window, so their runs grow with
    the write rate and old reads of them scan linearly;
  - the simulations run a logical clock, so the horizon stays at zero
    and no version is ever dropped there; untested too: the manifest's
    horizon across a reopen, equal (key, timestamp) in two sources, blob
    values read at a past timestamp;
  - writes recorded with no log index keep monotonic timestamps only by
    the order the caller applies them;
  - one engine shares one horizon across ranges, so a lagging range's
    entries may land below it.
  - a resolve's timestamp is checked only against its intent's, so a
    corrupt or buggy one far ahead moves every replica's commit timestamp
    and clock with it; the leader could bound it by its clock before
    proposing. A recovery that meets contradictory timestamps stops
    silently rather than reporting the broken invariant;
  - a leader whose own wall clock runs far ahead stamps entries far in
    the future, and every replica's commit timestamp and clock follow
    with no check (the peer-frame guard covers only clocks of other
    nodes). Idle-range `Advance` entries (E-0130) make this happen with
    no client write. A leader could refuse to stamp beyond its physical
    clock plus the allowed jump;
  - idle-range `Advance` entries cost one log entry per idle range per
    second, with no budget, and every range a node leads fires on the
    same tick after an election (no jitter). Measure once splits bring
    many ranges per node; the per-node side transport is the
    alternative (E-0130);
  - an install trusts that the sender's history extends the receiver's
    (snapshot timestamps never below the receiver's versions); nothing
    asserts it, and no simulation mixes cross-range transactions,
    installs and restarts.

- T-014 · 2026-12-17 · The memtable's per-entry overhead (128 bytes,
  E-0066) is an estimate; measure real memory against the counted size.
- T-023 · 2026-12-17 · Open points from the review of write pacing
  (E-0071):
  - nothing checks the server's pacing end to end (refusal before the
    deadline, nothing executed, debt held below the hard limits under
    sustained overload), and the server loop is not under the simulator;
  - the pacer is one mutex shared by every connection, which R-EXEC-1
    rules out once execution is per core.
- T-015 · 2026-12-17 · `make_room` runs on the replica thread, so a write
  stall there also stops Raft ticks (A4 moves throttling above the
  engine). Measured under W2 at 16 in flight (E-0105): it never waited;
  the tail comes from file-system stalls instead.
- T-119 · 2026-12-24 · `--cdc-retention-size` limits what deletions take on
  a node by the retention its leaders propose, but a node's replicas go by
  other nodes' leaders. Now that nodes hold different ranges, one whose
  ranges have the most deletions can stay above its size. Each node could
  announce the retention that would fit, and leaders take the shortest of
  their range's nodes.
- T-121 · 2026-12-24 · Left over from the review of moving replicas:
  - A leader whose own replica goes, as its last act (E-0267), leaves the writes
    that it appended after that unanswered: the client waits for its deadline
    before it asks the next leader. The outcome is unknown, as it should be, only
    late.
  - A node that was removed while down, and whose configured peers are all gone,
    finds nobody to tell it so. It runs, never ready.
- T-122 · 2026-12-24 · `TestUnreachableUntilTheContextEnds` of the Go client
  fails now and then on a busy machine (1 of 240 runs, also without
  replica placement): a read whose context ran out while no node could be reached
  returned an error that is not `context.DeadlineExceeded`, but the client's own.
  Find out whether the client should always wrap it.
- T-123 · 2026-12-24 · `scripts/k8s-smoke.sh` cannot pass: it wants no request to
  fail, but its transfers span ranges, and such a transaction is not sent again
  once it may have run (R-API-5), so a node that goes away leaves some with an
  unknown outcome: 86 of 438,050, and 64 of 555,727 before replica placement.
  All its steps complete, and the ledger adds up. Either count those apart, or give
  the transfers one range.
- T-124 · 2026-12-24 · Measure what replica placement costs. In one run each of
  `scripts/k8s-smoke.sh`, W7 did 1,441 transfers a second with it and 1,831
  before it (p99 89 ms and 60 ms, the longest 1.24 s and 0.56 s). One run on a
  laptop, with nodes being stopped and other work beside it, proves nothing
  either way. Compare both builds on a steady cluster of three nodes, W7 first.
