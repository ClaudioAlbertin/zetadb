# Zeta — TODO

Work that is deferred, and issues noticed in passing, so that nothing is
dropped or forgotten. [ROADMAP.md](ROADMAP.md) holds the stages and larger
themes; this file holds the concrete next steps.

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

## Now

- T-090 · 2026-12-22 · Remote benchmarks (`scripts/bench/do.sh`, E-0192),
  still to do: MariaDB, Galera, SQLite, TiKV, FoundationDB and
  TigerBeetle do not run remotely yet (they build images, copy files or
  start containers outside the per-node helpers); fsync latency and CPU
  steal are not yet measured and recorded with each remote run.
  The first session (2026-12-22, Basic droplets in fra1) found: fsync
  about 5.3 ms per 4 KiB write; ping between droplets averaging 3.6 ms
  with spikes to 37 ms, so p99 never got under 10 ms for either system
  at any rate, and the slo:10 searches found no capacities; CPU never
  above 40%, because 64 connections at these latencies cannot load the
  servers (remote runs need CONNECTIONS in the hundreds). Try a steadier
  network (dedicated-CPU droplets, or another provider) and check ping
  jitter before trusting tail latencies.
- T-088 · 2026-12-21 · `--ack memory` (E-0185, E-0187, E-0189), still to do:
  - A forgetful node's fallback can lose writes when the node holding
    them is merely down (E-0189). A safe wait needs the newest members
    from peers, and an escape when that node never returns (a lost
    disk). Revisit if the mode's promise needs to cover two failures.
  - Measure process-memory acks against `--ack disk` with fsyncs batched,
    pacing metrics recorded, and enough passes to see past the noise
    that hid the earlier comparison.
  - Test the case where forgetting uncovers another term's entries under
    a follower's last index. The heartbeat rule stops it from committing
    them, but no test builds it: it needs a follower that fsynced old
    uncommitted entries, then held their replacements only in memory.
  - Test the writer's full queue blocking the replica thread, an fsync
    failure while jobs count as written, a graceful stop whose log
    does not become durable in time or whose ranges are still
    recovering, a stop timeout, and forgetful recovery across several
    nodes end to end.
  - A node switched from `--ack memory` to `--ack disk` after an unclean
    stop skips recovery: `disk` never looks for `CLEAN`.
  - Let a keyspace choose its mode instead of the node-wide
    `--ack` setting (Q-26).
  - Measure it on the SSD against `--ack disk`, with network delay between
    the nodes.
  - Log-lag pacing (E-0188) counts log batches while the pacer meters
    bytes, and no test covers a follower reporting a lag or a leader
    pacing by it (the simulator's writers have none). A bound in bytes
    or milliseconds would fit both the pacer and R-STOR-3's loss window.

- T-087 · 2026-12-21 · `scripts/bench/run.sh` cannot run prebuilt
  binaries. The script it replaced took `ZETA_BIN`, a directory of
  `zeta-server`, `zeta-bench` and `libfdb_c.so`, to compare server
  builds without rebuilding this checkout. Port it when server builds
  are compared again.
- T-072 · 2026-12-21 · Benchmarks at a rate (R-PERF-5, E-0159, E-0160),
  written while builds were paused and not yet run in Docker: run the
  new scripts once per target (the Galera
  cluster's state transfer and MariaDB's sequence engine are untested);
  check that the closed loop reproduces the last headline numbers before
  trusting the refactor; check the durability defaults research/mariadb.md
  marks unverified; settle the p99 target per operation (10 ms is only
  the default) and whether arrivals should be Poisson; then measure every
  target's rated capacity and rewrite BENCHMARKS.md's headline around it.
  W8 (E-0161) has its first closed-loop run (BENCHMARKS.md, 2026-12-21,
  every target but FoundationDB): write the proposal on logic Zeta's
  transactions cannot express (server-side scripts against richer
  operations or R-TXN-5), citing it, and run FoundationDB's W8.
  The TiKV target drops an optimistic transaction that failed part way
  without rolling it back, which the client library turns into a panic;
  W8 rolls back, W2 and W3 do not yet.
  W8's declines never happen at the opening stock and credit, so no run
  exercises the path where an order is refused and must change nothing;
  a run with little stock and credit would.
  The rated row reports latency at 80% of the rate without checking it
  against the target, and does not flag a rate capped by the client's
  connections (CONNECTIONS) rather than by the target.
  Requests still out after the grace period include warmup ones and are
  counted as failures; one that finishes between the drain and the
  tally can be counted twice. Both matter only for short runs.
  The search now rests after each overload (E-0198); rates found before
  2026-12-22 that followed a failed step may be understated.
  Compare by R-PERF-1's two counts in one run: find both rated
  capacities, then run Zeta and Postgres at 80% of the lower (E-0162).
  Smaller gaps: one p99 per window cannot show R-LAT-1's "at all times"
  (per-second percentiles would).
- T-108 · 2026-12-24 · `scans_and_range_deletes_pass_over_expired_records`
  (`crates/zeta-server/tests/e2e.rs`) can fail on a busy machine: it expects
  expired records to be stored still, and the leader may have deleted them all
  by the time it scans.
- T-107 · 2026-12-24 · Benchmark a batch of writes against the same writes
  sent side by side, then see whether the server should take a `write_many`
  as one unit instead of as one request for each write (E-0237).
- T-071 · 2026-12-21 · Bulk operations (R-API-8, E-0157), left out of
  the first cut: no test resends a batch after an unknown outcome to
  show each write applies once; no simulator runs batches or range
  deletes under faults; ingesting sorted runs that bypass
  the log waits for a measurement. Also untested: scans served by a load balancer
  in front of the nodes, where the client cannot keep a scan's pages on
  one node (E-0158).
- T-064 · 2026-12-19 · Build CDC as a state feed (E-0131,
  proposals/cdc.md), in steps:
  1. ~~the changes index and delete markers, maintained by every write
     path~~ done (E-0133);
  2. ~~`subscribe` in the core~~ done (E-0136);
  3. ~~the wire protocol, the server and the client's `subscribe`~~
     done (E-0140); a follower behind a cursor redirects to the leader,
     which waits. Left: the client polls rather than the server pushing;
     the page budget is a count per node (`--max-feed-reads`), not a
     measure of the work, and has no test; a round's common end uses the resolved
     timestamps of the last round, so watermarks trail by about a round;
     cursors do not record the key bounds; and no test covers a
     subscription from `now` or a timestamp, one whose round outlives the
     history, or a follower forwarding a page;
  4. ~~retention of delete markers and `CursorExpired`~~ done (E-0141);
     retention by time, size or both is done (E-0228); untested: a purge in a commit that also re-creates or
     creates-and-deletes a record, a mid-round cursor that crosses a
     purge, several keyspaces sharing the budget, and the client's
     handling of `CursorExpired`;
  5. ~~the R-VER-7 conformance test in the simulator~~ done (E-0142);
     left: it reads replicas directly, not through the server and the
     client's subscription, and never runs long enough to purge.
  Noticed while building step 3: the consumer test samples its cursor
  restarts and round ends at random but never across a server restart
  or leader change, which step 5 covers.
  Noticed while building step 1: a resolve looks up each record's keyspace with a
  linear scan of the catalog; and no test yet checks that a keyspace
  created without saying gets the cluster's default through the server.
  The one approved benchmark run after step 1 is done (BENCHMARKS.md,
  2026-12-19); it could not isolate the index's cost (T-065).
- T-066 · 2026-12-19 · Finish read modes (E-0139). Left out of the
  first cut:
  - the range simulator checks reads from any replica in every mode
    across faults: `session` reads see the client's writes and never go
    back, and every replica agrees on each snapshot served. Left: the
    single-range simulator and the linearizability checker still see
    strong reads only (R-VER-2);
  - ~~nearest replica~~: done, `with_zone` (E-0155, E-0233); left: the client
    does not learn its own zone;
  - `bounded` measures staleness by the serving node's clock, so clock
    skew shifts it;
  - the client reports a read's timestamp only for a scan page and
    through `session_ts`, not for each `get`;
  - a follower that is not fresh enough redirects at once rather than
    waiting briefly, which R-CONS-5 also allows;
  - the session timestamp spans all ranges, and an idle range's resolved
    timestamp trails the clock by a second or more (E-0130), so after a
    write to one range, `session` reads of an idle one mostly fall to its
    leader, and `bounded` reads under a second or two always do (the
    range simulator shows it: about half its follower reads go to the
    leader). A timestamp per range would fix the first, but then a
    session read of one range need not see a write the session made in
    another, which R-CONS-4's snapshots "even across ranges" rule out;
    the owner kept one timestamp (2026-12-21). Idle ranges that serve
    such reads are now advanced every 200 ms (E-0154), which fixes
    `bounded` reads; a `session` read of an idle range right after a
    write elsewhere still goes to the leader, unless a follower waited
    up to 200 ms for the next advance, which costs more than the hop;
  - a deposed leader that still thinks it leads makes an `as_of` read
    wait until it steps down, within an election timeout (`check_quorum`),
    and only then redirects it. Shorter only with a leadership check while
    waiting; not worth it unless measured;
  - end-to-end gaps: ~~a `session` read after a cross-range
    transaction~~ (it caught a read that skipped a lock its view still
    held, fixed in E-0204), ~~a lock met on a follower or the leader~~ (in every
    mode, for a transaction decided at its anchor and not yet applied in
    another range), ~~scan pages in a mode across nodes~~ (`session` and
    `bounded`), ~~whether a `bounded` read keeps its bound~~ (its data;
    the timestamp a leader reports when it serves the read as a strong
    one is its last commit's, however old), all in `e2e.rs`. Left: the
    leader's fallback on `SnapshotExpired`, and a lagging follower; the
    lock tests do not cover a coordinator that dies between steps with
    the anchor undecided.
- T-065 · 2026-12-19 · Measure what the change feed index costs writes,
  properly. The single run after E-0133 compared builds twenty commits
  apart, one run each, on a host whose write numbers move by up to 40%,
  so only W7's drop (three feed entries per transfer) stands out. Run
  one build with `--changes on` against `--changes off`, every
  workload, one and three nodes, five runs per configuration
  interleaved, and report the difference with its spread; profile W7 if
  it holds. Needs the owner's go-ahead while benchmarks are paused, and
  enough free disk (about 13 GiB was free on 2026-12-19).

- T-067 · 2026-12-19 · Clients outside the cluster's Kubernetes
  namespace cannot follow leaders: nodes report leaders by their peer
  addresses, which the chart makes short pod names
  (`zeta-0.zeta-peers:7400`) that resolve only in the namespace. Found
  while writing docs/cluster.md. Options: give peers fully qualified
  names, or let a node advertise a client address of its own, separate
  from its peer address (needed anyway for clients outside Kubernetes,
  behind NAT or a load balancer).
- T-061 · 2026-12-18 · The meta range (M3) is built (E-0144). Left:
  - a node whose replica of the meta range has not yet applied a new
    keyspace routes requests for it to the meta range's leader, which
    answers with a redirect if it does not lead the keyspace's range.
    The meta leader confirms with a read permit before it answers
    `KEYSPACE_NOT_FOUND`, but a node asked not to forward does not;
  - a cross-range transaction's coordinator splits it by its own replica
    of the directory: a keyspace created just before, which that replica
    has not applied yet, goes to the meta range and fails there;
  - a range's leader notices a directory change only on its loop's next
    pass, up to a tick (100 ms) later: creating a keyspace outside the
    meta range takes that long. Waking the ranges' threads when the
    meta range applies a change would cut it;
  - the range simulator installs hand-made definitions; no simulator
    covers the directory with faults yet, nor the meta range's
    directory after a snapshot install, nor installs past
    `MAX_INSTALL` definitions;
  - the directory has no cap beyond the ids per range, and each change
    copies it whole.
- T-035 · 2026-12-17 · Cut the hand-offs around a commit. Measured
  (E-0093): about 0.27 ms of 2.5 ms, most of it the wake-up of the request
  task from the replica thread; replies no longer wait for the whole
  pass. Left: have the replica thread queue a reply straight to its
  connection's writer (one wake-up per connection per pass, not one per
  request), once T-038 and T-005 are done.
- T-041 · 2026-12-18 · The memtable's keys now carry their first 16
  bytes inline, which cut comparisons through a pointer (E-0100: W7 +10%
  at 16 in flight). Left to try, each benchmarked against today's tree
  with five interleaved runs: an adaptive radix tree, or a skiplist with
  inline keys, which would also let commits insert without the exclusive
  lock (T-040). A cheaper lookup that only moves cache misses gains
  nothing (E-0097).
- T-038 · 2026-12-18 · Apply is the ceiling with requests in flight: 85%
  of the replica thread at 16 in flight (E-0095), which is the node's
  write ceiling. Encoding moved off the thread and reads no longer copy
  values; what remains, by the replica thread's profile: run lookups 21%
  (bloom probes and index searches, for the transfer's not-exists check
  above all), memtable lookups 17% and memcmp under them 16% (a B-tree of
  `Bytes`, each comparison a call through a pointer), memtable inserts
  14%, remembered replies 8%, dropping the applied requests 7%. Next: a
  memtable that compares keys cheaply (prefix in the node, or a skiplist
  with inline keys), and blocked bloom filters (an on-disk format
  change). Removing the bloom probes' division and presizing reply
  encoding gained nothing measurable (about 1%).
  A hash index per cached block moved the run lookup's cache misses
  rather than removing them: no change in the thread's CPU (E-0097).
  The lookups cost memory latency; cut the number of memory accesses
  per write instead. Measured at 16 in flight, W7 is now bound by the
  log's sync latency and the 3.5 ms from durable to applied, not by
  this thread's CPU alone.
- T-039 · 2026-12-18 · Apply on a thread of its own (TiKV's apply pool):
  Raft and proposing on one thread, applying and replies on another.
  With apply at 85% of the replica thread (E-0095) it raises one range's
  ceiling by at most about 15%; its other gain is latency, as Raft
  messages and proposals stop waiting behind applies, most on 3 nodes.
  Needs an injected applier (inline in the simulator), and care with
  the applied index, checkpoints, snapshot installs and reads that wait
  for an applied index. Replication logic: needs approval.
- T-040 · 2026-12-18 · Scale a node with its cores, from 2 to 64
  (R-PERF-4, E-0098), sharing as little as possible between threads.
  Approaches, not exclusive:
  - Replica threads per group of ranges: done (E-0103), one per core.
    W2 over 8 ranges +19% on 4 and 6 CPUs; reads lost 7-12% while each
    read permit went through a replica thread, until E-0104. Helps only loads
    spread over ranges; a single hot keyspace is still one thread.
  - Thread-per-core with nothing shared (R-EXEC-1): each core owns its
    ranges, memtable and perhaps its own log, and cores exchange
    messages. Removes the shared memtable, engine lock and pacer, at the
    cost of one fsync stream per core (fine on NVMe, which has many
    queues) and more complex cross-core transactions.
  - A pipeline across threads: proposing, applying (T-039), replies and
    encoding each on their own. Bounded by the slowest stage, so it
    scales to a few cores, not 64.
  - Parallel execution within a range: apply the non-conflicting ops of
    an entry in parallel, with results that stay deterministic (as Calvin
    and Aria do), which would let one hot range use many cores.
  - Splitting ranges by key (M4), so that a hot keyspace spreads over
    ranges and so over cores.
  Shared resources to remove as core counts grow: the memtable (one
  B-tree behind one lock, taken by every commit), the engine's write lock
  and commit sequence, checkpoints (a freeze records every range's
  applied index), the pacer and its one debt, the log's append lock and
  single fsync stream, the block cache's shards, the allocator. Measure
  at 2, 4 and 8 cores on this host (10 cores) before choosing; keep the
  range-threads design as the default candidate, open to the others.
  The allocator was the first found: glibc's arena lock blocked the
  replica thread a third of the time, until jemalloc (E-0106). After it,
  one range's W7 on 6 CPUs uses about 2 cores: at 32 in flight fsync
  latency limits it (102-112k), at 64 the replica thread is 86% busy
  (117k). Past that, only the approaches above add cores to one range.
  W1 on the same node serves 357-363k reads at 16 and 32 in flight with
  its network threads using 2.4-2.7 cores: the 4-CPU load generator and
  the host's networking are the limit there, so reads need a larger
  host (or several load generators) to find the server's ceiling.
  W2 over 8 ranges gives the same throughput at 4 and 6 CPUs at every
  depth from 64 to 4,096 requests in flight, with the node using about
  3 cores and no thread near a full one (BENCHMARKS, 2026-12-18): the
  wait is the one log's fsync stream, so a log per core (or per group
  of ranges), or parallel fsyncs on NVMe, is the next thing to measure;
  replica threads are also unbalanced with 8 ranges on 6 threads.

- T-047 · 2026-12-18 · Stop moving allocations between threads on the
  write path (R-EXEC-2). A request's operations are allocated on a
  network thread and freed on the replica thread after apply, and
  replies are encoded on the replica thread and freed on the network
  thread. jemalloc made this cheap (E-0106), but it is still allocation
  on the hot path: reuse buffers per connection, or hand them back to
  the thread that allocated them.

- T-048 · 2026-12-18 · Simulate clocks that drift: done (E-0156) in
  the single-range simulator, each node's ticks and read gate at its own
  phase and rate (up to 1% off); the range simulator's clocks are up to
  250 ms apart. Left: SPEC R-HA-2 states no drift bound (the margin
  holds at 5% and fails at 30%); the range simulator still lacks an
  R-CONS-1 checker that allows R-CONS-7's anomaly.
- T-046 · 2026-12-18 · Measure tail latency on a file system that does
  not stall every sync at once: on this host btrfs makes every fsync,
  the log's and the engine's alike, take 100-370 ms about every 5 s,
  which sets W2's p99.9 (E-0105). Repeat on ext4 or XFS on NVMe (a cloud
  VM), with the log on a volume of its own, before tuning anything for
  the tail.
- T-045 · 2026-12-18 · A 3-node W7 run at 16 in flight, right after W1
  and W2 in the same script run, stalled for about 4 s (32.7 k, p99.9
  4.0 s) where reruns on their own give 50-53 k (BENCHMARKS, 2026-12-18).
  Find out whether a leader moved or an election ran, and why: record
  leader changes and elections in the benchmark's output.
- T-044 · 2026-12-18 · From the review of E-0103 and E-0104. (1) Done:
  the simulator serves half its reads through the gate. (2) With several replica threads, thread 0's maintenance locks
  every range every 5 ms and may wait for the log's fsync meanwhile,
  stalling every thread; measure its share of p99 and shorten the
  critical section. (3) On stop, thread 0 stops the storage workers when
  its own hand-off ends, while other threads may still be handing off.
  (4) `Config::replica_threads` is a field for tests, not exposed to
  operators; confirm that this is acceptable under R-K8S-4.
- T-043 · 2026-12-18 · Blob files (E-0102), what is left. Reads cost
  2-10% more (W1, W4, W5): a second lookup and a second memory location
  per value, and its checksum on every read. (Point reads no longer read
  a whole region once the cache is full, E-0164 and E-0167, nor cache
  values then, and scans read spans per file, E-0172.)
  Ideas: remember which
  values of a cached region were verified (values are at least 512 B, so
  64 bits per 32 KiB region suffice); keep small values of hot keys
  inline; give blob regions a lower cache priority than blocks, as
  BlobDB and Titan do. Also: measure space amplification under sustained
  overwrites (W3 for an hour, extended tier) and the cost of garbage
  rewrites on p99.9; measure the threshold (512 B) against a
  primary-key scan workload; consider BlobDB's age cutoff if
  garbage-driven rewrites prove too eager.
- T-042 · 2026-12-18 · The log writes 2.7 times its content to disk at
  1 in flight, 1.2 times at 16 (E-0101): each fdatasync writes whole
  pages, the last one again at the next sync, plus file-system metadata.
  Try preallocated segments (no size change to sync) and page-aligned
  writes, later O_DIRECT (R-EXEC-3). Measure the sync latency and the
  bytes on disk, W2 and W7 at 1 in flight.

- T-021 · 2026-12-17 · Win back the throughput write pacing costs
  (E-0071, R-LAT-4, committed provisionally: walk it back if something
  better turns up). Paced overwrites run at about 200 k/s at 1 M keys
  where an unpaced run that keeps up does 528 k/s, and pacing raises write
  amplification. Make compaction cheaper (T-013), then try paced
  compaction (A7), merging level 0 into itself while level 1 is busy, and
  a soft limit that follows compaction's measured rate. Judge each on at
  least three runs.
## Next

- T-073 · 2026-12-21 · Storage prototypes (E-0163): the owner picks from
  `proposals/ssd-storage-directions.md` §4. A3 (point reads of blobs)
  is done (E-0164); a form of A1 (compaction parts, for value rewrites
  only) was built and removed with those rewrites (E-0165, E-0172); `scripts/bench-engines.sh` runs the in-process
  comparison with RocksDB's three shapes and Bf-Tree on a RAM disk.
- T-076 · 2026-12-21 · Engine gaps to RocksDB left after E-0172, in
  process. Write amplification with 128 B values is now level with
  RocksDB's (it was 4.4x), by a larger level-0 batch rather than
  RocksDB's bottom-up level sizing, which at this size has the same
  shape; RocksDB's runs are bigger per memtable (55 MB against Zeta's
  36 MB from 64 MiB with 128 B values), since Zeta's memtable counts 144
  bytes of overhead per entry, and a denser memtable would let level 0
  batch more with fewer runs. The benchmark's reads still vary with how
  many level-0 runs remain after settling; give it a canonical settled
  shape so comparisons are steadier.
- T-083 · 2026-12-21 · The engine series E-0164-E-0174 was measured
  only on a RAM disk, where the page cache held everything and a miss
  cost about a microsecond. Re-validate on a device with the page cache
  bypassed (macOS F_NOCACHE, a Linux container's memory limit) the
  decisions about I/O shape: E-0172's reversal of the key-order value
  rewrite (E-0165), the 8 KiB scan span, value caching on a second miss,
  E-0174's rejection of prefix-compressed blocks, and the Bf-Tree and
  hash-log verdicts. Record any that flip as reversals. Done on Linux
  (E-0176): E-0172 and E-0174 hold. The Bf-Tree and hash-log verdicts
  need no device run: Bf-Tree was rejected for writing 12-15x its input
  at a tenth of Zeta's write speed, which a device only makes costlier
  (and a run would write about 30 GB), and the hash log for keeping
  every key in memory and for its scans, which do not depend on the
  medium. Value caching on a second miss holds: on Linux, Zeta's skewed
  reads lead RocksDB's at both value sizes (802 against 698 k/s with
  128 B values, 1,200 against 704 k/s with 1 KiB; E-0177). The 8 KiB
  scan span holds: a scan of 1 KiB values reads 80 KiB from the device
  for its 100 KiB of values (RocksDB 93 KiB), so a longer span could only
  add bytes. Done.
- T-084 · 2026-12-21 · Scans read far more from the device than
  RocksDB's: on Linux with a 1 GiB limit, 81 KiB against 12 KiB per scan
  of 100 with 128 B values, 258 KiB against 79 KiB with 1 KiB values
  (E-0176). Found: the kernel's readahead (fixed in E-0177: 148 -> 44
  KiB a scan with 128 B values, 268 -> 80 KiB with 1 KiB, where RocksDB
  reads 13 and 93). What is left with 128 B values is level 0: with 11
  runs when the reads began, each costs a scan one 4 KiB block, 44 KiB
  in all, where RocksDB keeps 2-4 files in level 0. Reading ahead only
  from a cursor's third block (1, 1, 2, 4 blocks instead of 1, 2, 4, 8)
  changed device bytes by 0-12%, within noise, and was not kept. Closing
  the rest is E-0172's trade of write amplification against level-0
  runs, for the owner to weigh with numbers (a lower cap cost 25-55% of
  overwrite throughput in E-0176).
- T-086 · 2026-12-21 · Loading 1 M keys of 1 KiB on Linux (a 1 GiB
  container) stalls some writes for 2-4 s in about a third of rounds,
  in every Zeta build measured (E-0176, E-0177); the other rounds' worst
  write is 4 ms. Find what blocks the writer then (a flush waiting on
  dirty-page writeback under the memory limit, an fsync, a level-0
  stall), with ENGINE_TRACE, and bound it.
- T-085 · 2026-12-21 · Benchmarks read right after the writes, so their
  reads depend on where the level-0 cycle stood when the writes ended:
  with 4 M keys of 128 B, the same build read 137 or 171 k/s and scanned
  8 or 18 k/s depending on whether level 0 held runs (E-0176). Make the
  comparison independent of it, for example by reading both after a
  settle that leaves level 0 empty and with level 0 half full, for every
  engine alike. Done in part: the harnesses sample reads at each tenth
  of the overwrite (`rw-get x4`, `rw-scan100`), which covers the cycle;
  the reads after settling still depend on it.
- T-082 · 2026-12-21 · Prefix-compressed run blocks (E-0174, branch
  `trial/prefix-blocks`) saved 6-9% of disk with hashed keys and cost 7%
  of in-cache point reads. Measure them with keys that share long
  prefixes (secondary indexes, keys within a table), and with blocks
  kept compressed in the cache, before deciding.
- ~~T-081 · 2026-12-21 · Owner decision: scans triggering level-0
  merges (E-0173) against SPEC §5's write-paced compaction.~~ Dropped
  (E-0179).
- T-080 · 2026-12-21 · Since E-0172 nothing rewrites blob values for
  order, so a key range's values lie in about one file per flush until
  garbage collection relocates them. Past 32 files under one scan, a
  scanning cursor's per-file list thrashes and each value costs an
  8 KiB read. Measure scans after long random-write histories (many more
  flushes than the 16 per GiB measured), and if they degrade, rewrite
  values for order only in ranges that scans read, or keep a larger,
  byte-bounded list. Also: the in-process benchmarks run on a RAM disk,
  where a missed value costs about a microsecond, so they cannot show
  what caching hot values (E-0172's doorkeeper) is worth on an SSD;
  measure a skewed read workload with direct I/O or a constrained page
  cache.
- T-078 · 2026-12-21 · Index scan (W4) CPU left after E-0168 and E-0169,
  from a native profile: about 57% in the storage lookups (in a run's
  lookup, the binary search of the block index, whose first keys are
  separate allocations, and the in-block search), 20% in encoding the
  response (prost recomputes nested `encoded_len`), 10% in socket writes,
  and the allocator throughout (about 23%, much of it frees on another
  thread). Candidates: batched primary-key fetches sorted by key (A10 in
  the proposal), a flat block index, and encoding records straight from
  their stored bytes.
- T-079 · 2026-12-21 · Race, seen twice in the quick tier under load:
  `nodes_are_removed_evacuated_and_admitted` failed with "node 4 started
  on data marked removed". The removal probe (`zeta-server` tasks.rs,
  the loop that asks peers whether this node was removed) sets
  `ctx.removed`, which `/readyz` reports, before it writes the `REMOVED`
  file, so the test can kill the node between the two. Writing the file
  first, as the other path does, would close it. Membership code, so
  left for the owner. Seen a third time on 2026-12-22, in the quick tier
  beside a release build.
- T-074 · 2026-12-21 · Measure the log write path (B1-B3 in that
  proposal) on an NVMe drive with power-loss protection. This host's VM
  flushes in about 1 ms whatever the method, so it can compare only the
  bytes written.
- T-075 · 2026-12-21 · Simulate disk faults the way real drives fail:
  writes lost or torn at a power cut, a single corrupted block, and a
  misdirected write. Check that a replica repairs from its peers rather
  than serving bad data or blocking (Protocol-Aware Recovery, FAST 2018;
  `research/replication-aware-storage.md` §2).
- T-054 · 2026-12-18 · Smaller hand-off gaps seen on Kubernetes (E-0112).
  A stopping leader answers "not leader" naming itself, so the client
  falls back to its seeds; with only the client Service as a seed, a
  connect routed to a pod that is going away takes the full 1 s connect
  timeout before the Service stops routing to it. Name the transferee
  (or no leader) while handing off, and consider a short `preStop`
  delay so endpoints are removed before the listener closes. Measured
  worst case with both today: 249 ms. Also check whether the 5 s
  `TCP_USER_TIMEOUT` (E-0111) drops connections to a follower that is
  alive but stops reading for that long (recent Linux kernels apply it
  to zero-window probes), and whether that churn matters.
- T-050 · 2026-12-18 · Kubernetes, after the first slice (E-0108):
  (1) run the chart on a real multi-zone cluster, with a rolling upgrade
  and a node drain under load, and measure the blip against R-HA-4;
  (2) zone detection (R-K8S-3): done (E-0149), shown on the status page
  and in metrics; nothing places by zone yet; (3) done: CI publishes the
  image to ghcr.io on pushes to main and version tags, linux/amd64 only
  (arm64 needs native runners or cross-compiling, not emulation);
  (4) done: structured logs (E-0147); (5) done: queue depths,
  background-work time, writes paced, resolved-timestamp lag (E-0147);
  (6) a second volume for the log (T-005).
- T-053 · 2026-12-18 · Light-load commit latency: measured. At 64 in
  flight Zeta's log fsyncs take 2.6-3.1 ms against Postgres's 1.0 ms,
  with the same batching, because each lands past the file's end: on
  ext4 a 16 KiB synced append takes 1.8-5.7 ms against 0.7-1.4 ms into
  zero-filled space (fallocate does not help on ext4). The fix, a
  zero-filled runway ahead of the records (E-0116), is in. Left: measure
  it end to end once benchmarking resumes.
- T-059 · 2026-12-18 · **Cross-range transactions are not deduplicated.**
  The origin is ignored and each attempt has a fresh id, so one sent again
  may apply twice. The clients therefore do not send it again, and report
  an unknown outcome (E-0222), more often than for other writes: whenever
  its coordinator crashes or a connection drops. Fix: the anchor's
  prepare admits the origin in its session table, the anchor's intent keeps it, and whoever resolves the
  anchor remembers the whole outcome there (the resolve must carry the
  merged outcomes, or each intent its positions in the transaction).
- T-060 · 2026-12-18 · Cross-range transactions, still to do: forget
  markers of decided transactions after a while (`CrossOp::Forget` exists,
  nothing proposes it yet, so markers grow without bound; the design
  waits on the owner: proposals/forget-markers.md); multi-range
  strong reads (R-TXN-9); accept cross-range steps
  (`CrossRequest`) only from peers, as today any client can send one
  (a hello alone would not tell them apart, since anything can send
  one; this waits for authentication), and check the values in them,
  which only the coordinator does (E-0219). Done: a step refused with
  `Overloaded` is tried again (E-0199); a part refused with an
  error no retry changes (a missing keyspace, say) now fails the
  transaction with that error.
- T-058 · 2026-12-18 · **Is multi-range worth it?** Once cross-range
  transactions work, build or configure a variant with one Raft group for
  the whole keyspace and none of their machinery (no ranges, intents,
  records or recovery), and compare it with the multi-range build on every
  workload, at one and three nodes. The owner asked for this so we never
  keep a design that is slower than the simple one. Needs benchmarking to
  resume.
- T-056 · 2026-12-18 · Replica placement: every node holds a replica of
  every range, so growing raises the replication factor, and four nodes
  in three zones no longer survive losing the zone with two of them
  (R-REPL-4a). Place three (or five) replicas per range across zones and
  move them when nodes join; joint consensus helps there, since a move
  keeps the old replica alive. Needs a spec decision.
- T-051 · 2026-12-18 · Membership changes. Done: one change at a time
  (E-0113), a node that lost its data rejoining as a new replica,
  growing a cluster (E-0114), an identity marker in the log directory
  (E-0148), and removing nodes and evacuating a zone (E-0150). Left:
  evacuation that rebuilds a zone's replicas on other nodes once
  replicas are placed (T-056).
- T-068 · 2026-12-20 · The chart refuses to lower `replicas`, so the
  pods of removed nodes keep running, unready. It cannot tell whether
  the slots it would drop were removed. Options: a chart value that
  allows a shrink, a pre-upgrade hook that asks the cluster with
  `zeta nodes`, or nodes that publish their removal where the chart can
  read it.
- T-070 · 2026-12-20 · A node down when it was removed never learned
  it: done (E-0151), peers tell it.
- T-069 · 2026-12-20 · The gRPC gateway (R-WIRE-5) does not exist yet;
  the owner wants the whole API reachable through gRPC or HTTP, and the
  `zeta` command to grow beyond node management (reads, writes, scans,
  schema) once it does.
- T-089 · 2026-12-22 · When the gRPC gateway (T-069, R-WIRE-5) is built,
  decide what `Request.id` and `Request.no_forward` mean there (E-0192).
  Most likely the gateway ignores `id`, since gRPC matches answers to
  calls itself, and decides `no_forward` on its own.

- T-003 · 2026-12-17 · Scans at 5 M keys: 2.3-3.9 k ops/s against
  RocksDB's 5.2 k, point reads close. Profile; likely the block cache
  (FIFO, SipHash per lookup) and readahead. Block cache redesign is A6.
- T-004 · 2026-12-17 · Make the larger-than-memory run (5 M keys of 1 KiB
  in 2 GiB) a standard benchmark, with 4 KiB values too, the share of time
  writers stall and bytes written (A8). Report run-to-run spread: two runs
  of the same build gave 443 k and 147 k overwrites/s.
- T-005 · 2026-12-17 · Log fsyncs slowed by the engine's writes on the
  same disk (E-0091). Priority from user space did not help on the
  benchmark host (E-0094); the log may now have its own volume
  (`--log-dir`). The two directories carry one store id, so another
  node's log is refused (E-0148). Left: measure W2 with the log on a second volume, on
  hardware that has one; put the second volume claim in the Helm chart
  (R-K8S-1) when there is one; consider a longer checkpoint interval
  than 64 MiB of log, which would cut how often the engine flushes.
- T-006 · 2026-12-17 · Append-only manifest and misplaced-write protection
  (C1, C2). On-disk format change, approved; its own commit.
- T-007 · 2026-12-17 · raft-rs: pin to a git revision (P1), and add
  simulator cases for the bugs open upstream: node removal and snapshot
  timing panics (#609-#611), empty ReadIndex (#595)
  ([raft-rs.md](research/raft-rs.md)).
- T-008 · 2026-12-17 · BENCHMARKS.md still shows results from before
  leveled compaction. Refresh it from a full stage-2 run, including the
  3-node Postgres quorum (`pgsync`).

## Later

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
  - **Waiting** for a lock: polling at first. Change feeds report an expiry
    late (R-CDC-3).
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

- T-115 · 2026-12-24 · `--follower-log-size` is per range (1 GiB) and held
  in memory. With 12 ranges by default, a node whose ranges are all busy
  while a follower is down may hold 12 GiB, where one range held 1. Make
  it a budget of the node, shared by its ranges, or keep the entries on
  disk only.
- T-116 · 2026-12-24 · **Needs the owner (gated).** A replica that joins a
  range can come to lead alone. If its node crashes while it installs its
  first snapshot, after the state is durable and before the log is, the
  next start resets the log but does not know the members the snapshot
  named (`Replica::open_parts`). Made a voter later, the replica takes
  itself for the only one: cut off from the others, it would elect itself.
  Or the node aborts at every start, if the change that added it follows
  the snapshot. This can happen today when a node is added or replaced,
  and moving replicas makes it far more frequent. Reproduced by failing
  each I/O operation of the install in turn. Proposed fix: write the
  members to the log, durably, before the state is installed. With it the
  test passes at every point.

- T-096 · 2026-12-22 · **Needs the owner (gated)**: two possible faults in
  consensus code, found by reading and not reproduced: `confirmed` and
  `leader_commit` are not reset when a vote request, rather than an
  append or heartbeat, brings the new term; `check_role` misses
  leadership lost and regained between two calls, which could leave reads
  unanswered.

- T-098 · 2026-12-22 · Overload, small gaps left by E-0208. A
  cross-range transaction whose prepare is refused by pacing until the
  deadline ends as `Unavailable`, although that part certainly did not
  run, and its other parts keep their locks meanwhile (`coord::refuses`
  leaves `Overloaded` out; E-0199 chose to retry). And a connection that
  never sends a whole first frame is under no limit or timeout
  (`handle_conn`). If the resend of a batch is refused as a whole,
  `write_many` reports a write of unknown outcome at once, where a single
  write would ask until its deadline (`write_many_in`). A step of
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

- T-093 · 2026-12-22 · **Needs the owner (gated): two ways an
  `--ack memory` node never ends its recovery** (R-STOR-3, E-0203). Both
  found by the extended tier, both stalls rather than lost writes, and a
  recovering node refuses votes, so a two-voter group stops for good:
  - A forgetful follower brought up to date by a snapshot stays
    recovering. `confirmed` advances only on a matching append at or past
    `committed` (`replica.rs`, the `confirmed` update near 1029), and
    after the install the appends still in flight are below it, so an
    idle leader's heartbeats never let `check_recovered` finish. Seeds
    20933737001017 and 675167468000641 of
    `a_forgetful_follower_neither_loses_a_write_nor_stalls`. Proposed
    fix: on restoring a snapshot, `confirmed = max(confirmed, index)`
    (raft-rs restores only a current leader's), and reset `leader_commit`
    and `confirmed` on a snapshot of a higher term; the receive path that
    needs no data (near 1114) could do the same.
  - The recovery timeout counts leaderless ticks only while raft-rs's
    `leader_id()` is 0, and raft-rs keeps a stale id. In seeds
    628287694000249 and 966012551000113 of
    `replicated_group_is_consistent_under_faults`, node 1 restarted
    forgetful and then received old messages from node 2, which had
    already stepped down by check-quorum: node 1 never timed out, never
    voted, and node 2 could never be elected. A partition could do the
    same in production. Seed 144329477000221 failed the same way ("node 2
    did not catch up", 1533 of 1535), and so did seed 360715122000217
    ("node 1 did not catch up"); both pass with the patch in
    `worktree-agent-a546443314cc7aebe`.
    Proposed fix: reset the count on a current-term
    append or heartbeat (in `screen_forgetful`), count up on every other
    tick.
  Both fixes were tried in diagnosis worktrees (branches
  `worktree-agent-ab4d8d4c7db1f430c` and `worktree-agent-a546443314cc7aebe`,
  uncommitted diffs): the seeds pass, as do 320 further `--ack memory`
  seeds from each failing base and the default `sim` seeds. Then add the
  seeds to `REGRESSIONS`.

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

- T-095 · 2026-12-22 · **Needs the owner (a simulation check): the
  removed-node check can look at a deposed leader.** Seed
  994287796000075 (`--ack disk`): the term-10 leader stepped down, so
  the newest term among leaders was node 1's stale term 8, and the check
  found node 1's old configuration. Proposed fix: compare with the
  newest term any replica knows, so only a leader of that term is
  checked (in the `worktree-agent-a546443314cc7aebe` diff). A second
  seed, 238094397000151 (`--ack disk`), shows that is not enough: the
  check reads the configuration a replica has applied, and a newly
  elected leader of the newest term (node 2, elected with the votes of
  itself and the removed replica, a legitimate majority of the old
  configuration) had the removal entry but could not apply it until an
  entry of its own term committed. Better fix: once a leader without the
  removed slot is seen, record its applied index, and from then on check
  only leaders that have applied that far. Both seeds pass with it, and
  it still catches a removed replica re-added as a learner (mutation
  check); diff in `worktree-agent-acdf936fde84eaca3`. It narrows what
  the check looks at, so it waits for the owner. Then add both seeds to
  `REGRESSIONS`. Four later seeds fail the same check and pass with the
  better fix: 181713989000011, 918307257000007, 950816715000175 and
  434915667000247 (all `--ack disk`).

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

- T-091 · 2026-12-22 · **Needs the owner (gated).** The extended tier
  found `replicated_group_is_consistent_under_faults` failing at seed
  390946348000081 (`--ack memory`, two voters after a removal): a node
  applied a different entry at index 983 (E-0200). Diagnosis: the
  simulator let both holders of committed entries fail. Node 2's
  recovery after an unclean stop ended by its timeout
  (`RECOVERY_TICKS`) without relearning what it forgot; the gates
  (`recovering_besides`, `may_forget` in `crash()`, the wipe gate) test
  only `recovering()`, which the timeout clears, so the sim then crashed
  node 1, the only other holder. The removed node 3, which never applied
  its removal, won an election with node 2's vote and committed at 983.
  Seed 157 was the same gap, with the holder down before the give-up.
  Proposed fix (simulation invariants, so gated): a read-only
  `lacking()` on the replica, set on a forgetful open and cleared only
  when a leader's appends confirm its log or it is elected, used by
  those gates, and no partitions or stalls of a lacking node. Checked
  in a diagnosis worktree: the seed passes with it, and 480 nearby
  seeds show no agreement failure either way. Then add the seed to
  `REGRESSIONS`. Possible real bug, unconfirmed: in a two-voter group a
  forgetful leader always ends recovery by the timeout and then votes
  with a short log, so a removed node that has not applied its removal
  might win with that vote after a single failure; a mitigation would be
  refusing votes from candidates outside one's configuration after
  giving up recovery (a consensus change). Seed 673327989000217 is the
  same gap: the sim also isolated the lacking leader of a two-voter
  group, and once the timeout cleared `recovering()`, crashed the only
  other holder; the removed node, which had not applied its removal, won
  with the lacking node's vote. A worktree patch with `lacking()` in the
  gates, and no stalls or isolation of a lacking node, passes it and the
  other seeds (`worktree-agent-a546443314cc7aebe`). It restarts a still
  lacking node forgetful, whereas the server writes `CLEAN` once a
  recovery ends by timeout; decide which the sim should copy.
  Two later seeds of the extended tier, 698855314000261 and
  364098671000221 (both `--ack memory`), also had a node apply a
  different entry, at 1439 and 1787. Both pass with the same worktree
  patch; not traced further, so that they are the same gap is likely but
  unconfirmed.

- T-089 · 2026-12-21 · **Needs the owner (gated).** With `--ack memory`,
  a group can stay without a leader for good. Found by the replication
  simulation at `ZETA_SEED=305`, diagnosed 2026-12-24. A follower that
  restarted after an unclean stop does not vote until it has relearned
  what it may have lost, or has had no leader for `RECOVERY_TICKS`
  election timeouts. That fallback never comes if it heard a leader
  first and the leader then dies for good: `check_recovered` counts only
  while no leader is known, and `tick_elapsed` holds back the election
  timer whose end would make raft-rs forget the dead one. With two of
  three voters up, no leader came within 30 simulated seconds in 100 of
  100 seeds. Proposed fix: count from the last append or heartbeat of a
  leader instead; then a leader came in all 100, and 1,600 seeds of the
  simulation pass. Its cost: a recovering node cut off from a leader
  that lives gives up as well, and may then vote with a short log, which
  widens the gap of T-091. So decide the two together. The seed itself
  passes since f2ade79, which changed the simulated crashes, so the fix
  needs that scenario as its test.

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
