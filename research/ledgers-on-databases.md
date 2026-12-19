# Ledgers on general-purpose databases: what Zeta can learn from them

Research note for Zeta, a distributed key-value database whose north star includes being the system of record for ledgers and payments. Date: 2026-12-17.

## Method and confidence

Read: Modern Treasury's "How to Scale a Ledger" part III and part IV and their high-throughput engineering post; Stripe's engineering post on its Ledger; Formance's ledger documentation (performance model page); TigerBeetle's docs for contrast (see `research/tigerbeetle.md`). Several sources could not be read in full: Modern Treasury part IV was summarised by the fetch tool and did not cover idempotency; Stripe's post does not discuss idempotency or storage; Formance's v3 architecture comes only from a third-party roundup. General techniques at the end (sharded balances, escrow, outbox) come from common engineering practice and are **[analysis]** or **[unverified]** as marked.

Sources:
- Modern Treasury part III (transactions): https://www.moderntreasury.com/journal/how-to-scale-a-ledger-part-iii
- Part IV (recording and authorization): https://moderntreasury.com/journal/how-to-scale-a-ledger-part-iv
- High throughput post: https://moderntreasury.com/journal/behind-the-scenes-how-we-built-ledgers-for-high-throughput
- Stripe Ledger: https://stripe.dev/blog/ledger-stripe-system-for-tracking-and-validating-money-movement
- Formance performance model: https://docs-git-main-formance.vercel.app/modules/ledger/advanced/performance-model
- Formance architecting for scale: https://docs-git-main-formance.vercel.app/modules/ledger/advanced/architecting-for-scale
- TigerBeetle docs: https://docs.tigerbeetle.com/concepts/performance/

## 0. Overview

```mermaid
flowchart TD
  API["API (idempotency key per request)"] --> LS["ledger service (stateless)"]
  LS -->|"transaction = N entries, sum(debits) == sum(credits)"| TXN
  subgraph TXN["one DB transaction"]
    S1["1. INSERT idempotency key (unique index, duplicate retry detected)"]
    S2["2. INSERT entries (immutable, append-only)"]
    S3["3. UPDATE balance row(s) (cached running totals), hot-row contention"]
    S4["4. conditional check (version == v, balance >= 0)"]
    S1 --> S2 --> S3 --> S4
  end
  TXN --> PG["Postgres (primary + sync standbys)"]
  PG -.-> AS["async path: queue to batched balance updates"]
```

## 1. What a ledger needs from a database

1. **Double entry and atomicity.** A money movement is a transaction of at least two immutable entries that must sum to zero; a partial write loses money. Modern Treasury makes the Transaction the only thing a client creates, with entries derived and states pending, posted, archived; entries are immutable, so posting means discarding the pending entries and writing new posted ones (part III).
2. **Immutability and audit.** Stripe's Ledger is "an immutable and auditable log": published records are never edited; corrections are reversals and reprocessing, and past state is rebuilt by replaying events to a point in time. About 5 billion events a day, 300 million transactions and $18.6 B over one Black Friday to Cyber Monday week, over 99.9999% of money movement explained, even as volume grew tenfold. Clearing accounts must be zero at steady state, so a non-zero clearing balance is a detector for missing or late events.
3. **Balance reads in O(1).** Summing entries is too slow, so ledgers keep cached balances. Modern Treasury keeps a total balance, an effective-time balance (for back-dated entries) and a resulting balance per entry (statement-at-version). Those caches are exactly where contention appears.
4. **Overdraft protection.** A write must be conditional on the balance (balance >= 0, or a ceiling), checked atomically with the write.
5. **Idempotency.** Retries after network loss must not move money twice. (Not covered in the pages I read; the TigerBeetle docs state the standard: the client generates the id once, stores it, reuses it on retry, and the id is unique in the database so the retry returns `exists`.)
6. **Pending/posted (authorization holds) and expiry.** Card authorizations reserve funds, then post or void; MT models it with pending entries and balance locks; TigerBeetle with two-phase transfers and timeouts.
7. **Time.** `effective_at` (when it counts) vs `created_at` (when recorded), back-dating, and point-in-time balance queries.
8. **Reconciliation.** Independent re-derivation: Stripe's Data Quality platform scores each flow on clearing, timeliness (target 99.999%) and completeness; it also uses statistical expected-arrival models to flag missing events.

## 2. Contention and the techniques used

### 2.1 The hot account

A bank settlement or fee account is in most transactions. In Modern Treasury's design, any entry with a balance lock takes an exclusive row lock on its account's balance row in Postgres, so writes to that account serialise; at high load that single row makes write latency spike. Their part IV says authorizing mode degrades at around 100 entries per second on one account. Formance's v2 documentation likewise says locks apply per account and asset pair, so heavy concurrency on one source account serialises, and its log hashing takes a ledger-wide advisory lock (can be disabled or made asynchronous).

Independent measurement (SoftwareMill, GCP, Postgres with two synchronous standbys): under Zipf exponent 2.0 hot-account skew at 5k offered TPS, Postgres reached 753 TPS (FOR UPDATE) or 977 TPS (atomic update) with p50 1.0-1.3 s, while TigerBeetle reached 4,461 TPS with p50 32 ms (see `tigerbeetle.md`).

### 2.2 Techniques

| Technique | How it works | Cost |
|---|---|---|
| Optimistic version lock (MT) | Each entry bumps `account_version`; client sends expected version; write rejected if it moved | On a hot account the version moves faster than commits, so some never succeed; extra round trips (their example: 6 calls vs 2) |
| Balance lock / condition (MT) | Client sends a condition on the resulting pending balance (`gte: 0`); the DB checks it inside the write | Row lock serialises; retries removed |
| Hybrid async (MT) | Entries needing no immediate answer go to a queue (SQS) and a scheduled job applies them in batches; target 60 s, p90 about 1 s; clients choose per entry | Eventual consistency: reads stale by seconds; batch wait trades latency vs contention |
| Recording vs authorizing modes (MT) | Per entry: unlocked high-volume side (processor account) eventual; locked side (cardholder) strongly consistent; both succeed or fail together | Complexity; two consistency levels on one transaction |
| Sharded balances **[analysis, common practice]** | Split a hot balance into N sub-rows; writes pick one at random; reads sum them; overdraft checks use a reserved per-shard budget | Reads cost N; limit checks become approximate or need escrow |
| Escrow / reservation **[analysis]** | Pre-allocate part of a balance to a shard or service instance; spend locally without coordination; refill in batches | Funds appear locked elsewhere; refill logic |
| Batching into one commit | Group many transfers into one DB transaction/log entry | Only helps if the arithmetic is done server-side in order |
| Move the logic into the DB (TigerBeetle) | One-at-a-time execution of limits inside the engine; batch of up to 8,189 | Single leader; fixed schema |
| Split control and data plane | Metadata in Postgres, counters in the ledger engine | Two systems |
| Multiple ledgers (Formance) | Partition by ledger to avoid shared locks; the "architecting for scale" page recommends multiple ledgers | Cross-ledger moves need a protocol |

**[analysis]** Everything in the list except batching and in-database logic works by *relaxing* strictness or splitting the counter; batching plus server-side arithmetic is the only technique that keeps strict per-transaction semantics without extra round trips.

## 3. Performance numbers

- Modern Treasury (vendor): load test of 1,200 transactions/s (4,800 entries/s) of writes plus 3,600 reads/s on AWS ECS, SQS and Postgres with autoscaling and read replicas; p90 297 ms for create and 89 ms for balance reads; instance sizes not given. Asynchronous balance processing p90 about 1 s. Not a ceiling.
- Stripe: volumes only (5 billion events/day), no latency or hardware figures; ingestion is an offline pipeline plus real-time data quality, not a hot path measurement.
- Formance: documentation gives cost formulas (commit O(N)+W, balance aggregation O(log N * M)), no throughput numbers; its tests live in the repository under `tests/perf`. A third-party roundup (low confidence) says v3 moved to a Raft cluster with Pebble (LSM), and estimates Postgres-plus-Redis designs at low thousands of TPS per instance. **[unverified]**
- SoftwareMill: see section 2.1.

None of these are comparable to each other: different hardware, durability and workloads.

**Benchmark by Zeta.** Postgres is already in BENCHMARKS.md (R-PERF-1). Add a ledger workload: N accounts with Zipf skew 0.99/1.5/2.0, transfers of 2 accounts, with a no-overdraft condition and an idempotency key, run against (a) Zeta using CAS transactions (current API), (b) Zeta with a server-side add (proposed), (c) Postgres `UPDATE ... WHERE balance >= x` (both `FOR UPDATE` and atomic), and (d) TigerBeetle in a Linux Docker container (see `tigerbeetle.md`). Report successful TPS, rejected-insufficient TPS, p50/p99/p99.9 and checks that total money is conserved. Formance can be run as a Docker image with Postgres, but I would not spend time on it; MT is closed source.

## 4. What Zeta should take (ranked)

1. **Idempotency as a first-class feature.** A client-chosen request id with a bounded server-side record of the outcome (replicated in the same Raft entry as the write), returning the original result on retry; plus unique ids on created records. Closes the `UNAVAILABLE` gap (R-API-5, Q-21). Evidence: every ledger source depends on it; TigerBeetle docs. Effect: correctness, no performance cost if the record is in the same entry. Effort: medium. Changes state-machine/log format and wire protocol: gated.
2. **Atomic conditional arithmetic in the transaction language.** Extend `txn` ops with `add(field, delta)` and conditions `field >= x` / `field <= y` evaluated in apply order inside one log entry, with per-op result codes (not just "txn failed"). Evidence: MT's balance lock vs version lock (2 calls vs 6; hot-account retries starve under version locks); TigerBeetle's limit flags. Effect: removes client retries, lets the leader batch updates of a hot key into one entry; the main lever for hot accounts. Effort: medium; needs typed integer values (u128 or i128) in the value encoding. Wire and format change: gated.
3. **Leader-side batching of same-key updates.** Keep consensus batching (already there) and make the apply path fold ordered conditional adds to the same key without re-reading storage per op (memtable lookup cache). Effect: hot-key throughput limited by CPU, not log round trips. Effort: small-medium; no format change.
4. **Immutable, append-only entry records + derived balance records in one transaction.** Document the recommended data layout (entry keys include a transaction id and sequence; balance as a counter record; pending/posted as two counters, as in TigerBeetle). Cheap; validates that `txn` with 2-4 records is the common case and must stay one consensus round (R-TXN-3).
5. **Pending holds with timeouts as a native pattern** (reserve, post, void, expire) or at least a TTL on records handled deterministically through the log (no wall clock in apply). Effort: medium; **[analysis]** needs an agreed time source; the leader can stamp time in the entry.
6. **CDC with transactional grouping** (SPEC §3.5) is the right primitive for reconciliation and audit; Stripe's data quality and clearing checks are built on replayable events. Keep it.
7. **Hot-key diagnostics**: per-key contention counters exposed so applications can see which account serialises.

## 5. What Zeta should not take

- Eventual-consistency queues for balance updates (MT's async path): reasonable for a service on Postgres, wrong for a system of record whose pitch is RPO 0 and strict serializability.
- Exclusive row locks held in a database transaction across several statements (the cause of the Postgres collapse); R-TXN-2 already forbids it.
- Ledger-wide advisory locks for log hashing (Formance); if tamper-evident hash chains are wanted, hash per partition asynchronously.
- Application-level sharded balances as the default advice; offer them only as a documented fallback for extreme skew, because they make limit checks approximate.
- Building a full ledger product inside Zeta. Provide primitives (atomic add, conditions, idempotency, CDC) and a reference data model; leave accounts/transfers semantics to a library.
