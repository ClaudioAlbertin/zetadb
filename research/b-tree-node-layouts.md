# B-tree node layouts: "B-Trees Are Back" (SIGMOD 2025)

Research note for Zeta. Date: 2026-12-21.

Source: Marcus Müller, Lawrence Benson and Viktor Leis, "B-Trees Are Back:
Engineering Fast and Pageable Node Layouts", Proc. ACM Manag. Data 3(1)
(SIGMOD 2025), article 14, https://doi.org/10.1145/3709664. The owner
supplied a copy, read in full. Code: https://github.com/m-mueller678/btree-cpp
and https://github.com/m-mueller678/btree24 (not read). Figures below are
the paper's. **[analysis]** marks reasoning for Zeta.

## What the paper is and is not

It studies the layout inside one B-tree node for variable-length keys and
values: how keys sit in a 4 KiB slotted page and how a lookup searches
them. It measures single-threaded throughput in memory, then integrates the
tree into vmcache (a buffer manager) for many threads and data larger than
memory.

It does not compare B-trees with LSM-trees, measure write amplification, or
model durability. Its out-of-memory test covers lookups only (one Samsung
980 PRO, 256 threads). So it is evidence about the CPU cost of searching
nodes or blocks, not about which structure Zeta should use. **[analysis]**

## Baseline

The node is a slotted page:
- a header with the node type, the slot count, heap bookkeeping, the fence
  keys (the node's lower and upper bounds) and the common prefix length;
- an array of slots sorted by key, each holding a 16-bit offset, key length
  and value length;
- a heap of keys and values that grows from the end of the page.

A split picks a short separator near the median: among the 16 keys around
it, the first key that differs after their common prefix, truncated just
past the differing byte.

## The six techniques and their measured effects

Setup: AMD Ryzen 9 7950X at 4.5 GHz, 300 MB of data, 8-byte values, four key
sets (URLs averaging 62 B, Wikipedia titles averaging 23 B, dense 32-bit
integers, random 32-bit integers), Zipf 0.99 lookups and scans of 1-50
records. Medians of five runs. Each technique is measured against the
configuration without it.

1. **Prefix truncation.** Every key in a node shares the prefix of the
   node's two fences, so it is stored once and skipped in comparisons.
   - Space fell by 7-64%; for URLs, records per leaf rose from 36 to 96.
   - It sped up scans most, and changed point operations little except
     for URLs.
   - The average truncated prefix was 49 B for URLs, 7 B for titles and
     about 2 B for integers.
2. **Heads.** A copy of each key's first 4 bytes sits in its slot and is
   compared as an integer.
   - Lookups and inserts were 16-64% faster, most for integers, where
     instructions and cache misses per lookup about halved.
   - Scans gained only 3-12%.
   - Each record cost about 5-6 B more.
3. **Hints.** 16 heads sampled at even intervals sit in the header (64 B).
   A linear search over them narrows the binary search.
   - Integer lookups were 25-26% faster; strings changed by -0.6% to +6%.
   - Inserts slowed for strings, since the hints must be maintained.
   - The space cost was 1.5-2%.
4. **Fingerprinting leaves.** A one-byte hash per key, with the leaf left
   unsorted until a scan needs it sorted.
   - String lookups were up to 20% faster than with heads and hints, and
     inserts gained about twice that.
   - Integer lookups were about 10% slower.
   - Every scan was slower, and the space saved was 9-15%.
5. **Semi-dense leaves.** When all of a leaf's keys share everything but
   their last 4 bytes, those bytes, read as an integer offset from the
   lower fence, index an array of slots directly.
6. **Fully dense leaves.** As semi-dense, with fixed-size values held in
   the array itself.
   - At 100% key density: lookups 71% faster, inserts 213% faster, scans
     up to 105% faster, and 52% less space.
   - They pay off above about 44-58% density.
   - With IDs inserted in order from many separate ranges, inserts were up
     to 2.7× faster.
   - They need a split rule that cuts at the end of a dense run rather than
     at the median.

The first three help almost always. The best leaf layout depends on the keys
and the operations, so the paper makes the leaf adapt:
- it becomes dense whenever the keys allow;
- otherwise it uses fingerprints if the keys' heads collide often and
  scans are rare (a small saturating counter tracks the mix);
- otherwise it keeps the comparison layout with hints.

## Against other structures

The paper also compares its adaptive B-tree with in-memory indexes (ART,
HOT, Wormhole, LITS) and with TLX's generic B-tree:
- **Scans:** the adaptive B-tree beat the tries by 85-219%.
- **String lookups:** within 5-14% of HOT, and ahead of ART.
- **Integer lookups:** ART was 73-129% faster.
- **Space:** the adaptive B-tree used the least in every case. The
  in-memory structures lose about a third of their space to allocator
  overhead and pointers to separately allocated records.
- **Generic B-trees** that keep keys behind pointers did worst: TLX was
  62-108% slower than even the baseline on strings. The paper names Rust's
  standard `BTreeMap` as such a generic, template-based tree.

Out of memory, once the data exceeded the buffer pool, space efficiency
mattered more than in-memory speed. It decides how often a read goes to the
SSD. At a 1 GiB pool the tree issued 661-777 k SSD reads per second, 61-72%
of the drive's measured random-read rate.

## The paper on LSM-trees

The paper's related work says most of the techniques should carry over to
LSM blocks:
- hints sampled from restart points should help;
- dense layouts help, though the fully dense one cannot be combined with
  value compression;
- fingerprints should use two bytes, since a false hit costs a
  decompression;
- heads are probably not worth their space in blocks that are already
  sorted.

## What Zeta should take

**[analysis]**

1. **Prefix truncation in run blocks.** Each Zeta key starts with its
   keyspace and index identifiers, and tuple keys share leading
   components, yet every entry stores its key in full behind a 17-byte
   header (`lsm/run.rs`).
   - Storing the block's common prefix once, and the lengths in fewer
     bytes, fits more entries per block and more of the data in the cache.
   - The paper's result that space decides performance once data spills to
     the SSD applies directly.
   - Unlike delta encoding with restart points, which RocksDB uses, the
     block stays binary-searchable.
2. **Hints in the block header**, or sampled from restart points if the
   block uses delta encoding: cheap, and helpful for integer-like keys.
3. **Dense blocks for keys ending in sequential integers.** Ledger
   accounts, time-ordered IDs and auto-incremented keys are common. A
   block whose keys differ only in a dense trailing integer could index
   its entries by offset. Version timestamps complicate this, since a key
   may have several versions.
4. **The memtable.** The paper's finding on generic trees supports A7 in
   `proposals/ssd-storage-directions.md`: Zeta's memtable is a `BTreeMap`
   with keys behind pointers.
5. **Not the evidence for C1.** The paper strengthens the case that a
   well-built B-tree is fast in memory, but it measures neither writes nor
   an LSM. The out-of-place B-tree (C1) still rests on LeanStore's 2026
   write results (`postgres.md` §6) and must be tested against Zeta.

What not to take: fingerprinting leaves for sorted runs, which slow scans,
and heads in blocks, which the authors themselves doubt for LSMs.
