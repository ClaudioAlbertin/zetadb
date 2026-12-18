//! Runs: immutable sorted files of key → value-or-tombstone.
//!
//! ```text
//! block*  index  bloom  footer
//!
//! block  := entry* crc32c(entries):u32
//! entry  := kind:u8 klen:u32 vlen:u32 ts:u64 key value
//!           kind: 0 put, 1 delete (no value), 2 range delete (value: the
//!           exclusive end key; reserved for range-scoped snapshot installs,
//!           E-0045, and rejected until implemented)
//!           ts: the version's timestamp, for MVCC (E-0045); 0 until then.
//!           Entries are ordered by key, then by ts descending.
//! index  := (klen:u32 first_key offset:u64 len:u32)*
//! bloom  := k:u8 bits*
//! footer := index_off:u64 index_len:u64 bloom_off:u64 bloom_len:u64
//!           entries:u64 crc32c(index ‖ bloom ‖ footer[..40]):u32
//!           format:u32 magic:u64
//! ```
//!
//! All integers are little-endian. Every block, and the index with the
//! bloom filter, is checksummed: corruption is detected, never returned
//! (SPEC R-STOR-1). The index and the bloom filter stay in memory.

use std::collections::{HashMap, VecDeque};
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use crate::crc::crc32c;
use crate::error::{Error, Result};
use crate::vfs::VfsFile;

const MAGIC: u64 = 0x7a65_7461_5255_4e31; // "zetaRUN1"
const FORMAT: u32 = 1;
const FOOTER: usize = 56;
const PUT: u8 = 0;
const DELETE: u8 = 1;
/// Bytes before an entry's key.
const ENTRY_HEADER: usize = 17;
/// Target block size. Small blocks keep point reads cheap.
const BLOCK: usize = 4096;
/// Finished blocks are written to the file in chunks of about this size.
const WRITE_CHUNK: usize = 1 << 20;
/// A run being written is synced every this many bytes.
const SYNC_EVERY: u64 = 8 << 20;
/// Most blocks a cursor reads ahead in one read (256 KiB of 4 KiB blocks).
/// It starts at one block and doubles while the cursor keeps going, as
/// RocksDB's iterators do: short scans read little, long ones read in
/// large sequential chunks (E-0054).
const MAX_READAHEAD: usize = 64;
const BLOOM_BITS_PER_KEY: usize = 10;
const BLOOM_K: u8 = 7;

fn se(e: impl std::fmt::Display) -> Error {
    Error::Storage(e.to_string())
}

fn corrupt(what: &str, num: u64) -> Error {
    Error::Corruption(format!("run {num:016x}: {what}"))
}

/// Writes a run in one pass. Keys must arrive in strictly ascending order.
pub struct RunWriter {
    file: VfsFile,
    num: u64,
    /// Bytes of finished blocks; `off` counts them, `written` those
    /// already handed to the file.
    off: u64,
    out: Vec<u8>,
    written: u64,
    /// Bytes written since the last sync.
    unsynced: u64,
    /// Where the open block starts in `out`; blocks are built in place.
    block_start: usize,
    block_first: Option<Vec<u8>>,
    index: Vec<(Vec<u8>, u64, u32)>,
    hashes: Vec<u64>,
    /// The last key added, if any (reused, to check the order).
    last: Vec<u8>,
}

impl RunWriter {
    pub fn new(file: VfsFile, num: u64) -> Result<RunWriter> {
        file.set_len(0).map_err(se)?;
        Ok(RunWriter {
            file,
            num,
            off: 0,
            out: Vec::with_capacity(WRITE_CHUNK + BLOCK * 2),
            written: 0,
            unsynced: 0,
            block_start: 0,
            block_first: None,
            index: Vec::new(),
            hashes: Vec::new(),
            last: Vec::new(),
        })
    }

    /// Bytes of the run so far, without its index and filter.
    pub fn bytes(&self) -> u64 {
        self.off + (self.out.len() - self.block_start) as u64
    }

    pub fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        assert!(
            self.hashes.is_empty() || self.last.as_slice() < key,
            "run keys must be strictly ascending"
        );
        self.last.clear();
        self.last.extend_from_slice(key);
        if self.block_first.is_none() {
            self.block_first = Some(key.to_vec());
        }
        let out = &mut self.out;
        out.push(if value.is_some() { PUT } else { DELETE });
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        let vlen = value.map_or(0, |v| v.len() as u32);
        out.extend_from_slice(&vlen.to_le_bytes());
        // The timestamp: 0 until MVCC.
        out.extend_from_slice(&0u64.to_le_bytes());
        out.extend_from_slice(key);
        if let Some(v) = value {
            out.extend_from_slice(v);
        }
        self.hashes.push(hash(key));
        if self.out.len() - self.block_start >= BLOCK {
            self.finish_block()?;
        }
        Ok(())
    }

    fn finish_block(&mut self) -> Result<()> {
        let Some(first) = self.block_first.take() else {
            return Ok(());
        };
        let crc = crc32c(&self.out[self.block_start..]);
        self.out.extend_from_slice(&crc.to_le_bytes());
        let len = self.out.len() - self.block_start;
        self.index.push((first, self.off, len as u32));
        self.off += len as u64;
        self.block_start = self.out.len();
        if self.out.len() >= WRITE_CHUNK {
            self.write_out()?;
        }
        Ok(())
    }

    /// Hand buffered blocks to the file, syncing every [`SYNC_EVERY`]
    /// bytes: a flush or merge then never leaves hundreds of megabytes for
    /// the final sync, which would stall the Raft log's fsyncs on the same
    /// disk behind it (E-0049).
    fn write_out(&mut self) -> Result<()> {
        if self.out.is_empty() {
            return Ok(());
        }
        self.file.write(self.written, &self.out).map_err(se)?;
        self.written += self.out.len() as u64;
        self.unsynced += self.out.len() as u64;
        self.out.clear();
        self.block_start = 0;
        if self.unsynced >= SYNC_EVERY {
            self.file.sync_data().map_err(se)?;
            self.unsynced = 0;
        }
        Ok(())
    }

    /// Write the index, bloom filter and footer, and sync. Returns the run,
    /// ready to read.
    pub fn finish(mut self, cache: Arc<BlockCache>) -> Result<Run> {
        self.finish_block()?;
        self.write_out()?;
        assert_eq!(self.written, self.off, "every block is written");
        let mut meta = Vec::new();
        for (k, off, len) in &self.index {
            meta.extend_from_slice(&(k.len() as u32).to_le_bytes());
            meta.extend_from_slice(k);
            meta.extend_from_slice(&off.to_le_bytes());
            meta.extend_from_slice(&len.to_le_bytes());
        }
        let index_len = meta.len() as u64;
        let bloom = Bloom::build(&self.hashes);
        meta.push(bloom.k);
        meta.extend_from_slice(&bloom.bits);
        let bloom_len = meta.len() as u64 - index_len;
        let mut footer = Vec::with_capacity(FOOTER);
        footer.extend_from_slice(&self.off.to_le_bytes());
        footer.extend_from_slice(&index_len.to_le_bytes());
        footer.extend_from_slice(&(self.off + index_len).to_le_bytes());
        footer.extend_from_slice(&bloom_len.to_le_bytes());
        footer.extend_from_slice(&(self.hashes.len() as u64).to_le_bytes());
        meta.extend_from_slice(&footer);
        let crc = crc32c(&meta);
        meta.extend_from_slice(&crc.to_le_bytes());
        meta.extend_from_slice(&FORMAT.to_le_bytes());
        meta.extend_from_slice(&MAGIC.to_le_bytes());
        assert_eq!(meta.len() as u64, index_len + bloom_len + FOOTER as u64);
        self.file.write(self.off, &meta).map_err(se)?;
        self.file.sync_data().map_err(se)?;
        let size = self.off + meta.len() as u64;
        Ok(Run {
            num: self.num,
            file: self.file,
            first: self
                .index
                .first()
                .map(|(k, _, _)| k.clone())
                .unwrap_or_default(),
            index: self.index,
            bloom,
            cache,
            size,
            entries: self.hashes.len() as u64,
            last: self.last,
        })
    }
}

/// An open run.
pub struct Run {
    pub num: u64,
    file: VfsFile,
    /// (first key, offset, length) of each block.
    index: Vec<(Vec<u8>, u64, u32)>,
    bloom: Bloom,
    cache: Arc<BlockCache>,
    /// File size in bytes.
    pub size: u64,
    pub entries: u64,
    /// The smallest and largest key (empty if the run has no entries).
    first: Vec<u8>,
    last: Vec<u8>,
}

impl Run {
    pub fn open(file: VfsFile, num: u64, cache: Arc<BlockCache>) -> Result<Run> {
        let size = file.len().map_err(se)?;
        if size < FOOTER as u64 {
            return Err(corrupt("too short", num));
        }
        let mut f = [0u8; FOOTER];
        file.read(size - FOOTER as u64, &mut f).map_err(se)?;
        let u64_at = |i: usize| u64::from_le_bytes(f[i..i + 8].try_into().expect("8 bytes"));
        let u32_at = |i: usize| u32::from_le_bytes(f[i..i + 4].try_into().expect("4 bytes"));
        if u64_at(48) != MAGIC || u32_at(44) != FORMAT {
            return Err(corrupt("bad footer", num));
        }
        let (index_off, index_len) = (u64_at(0), u64_at(8));
        let (bloom_off, bloom_len) = (u64_at(16), u64_at(24));
        let entries = u64_at(32);
        // At least the k byte and 64 bits of filter.
        if bloom_off
            .checked_add(bloom_len)
            .and_then(|e| e.checked_add(FOOTER as u64))
            != Some(size)
            || index_off.checked_add(index_len) != Some(bloom_off)
            || bloom_len < 9
        {
            return Err(corrupt("bad layout", num));
        }
        let mut meta = vec![0u8; (index_len + bloom_len) as usize + 40];
        file.read(index_off, &mut meta).map_err(se)?;
        if crc32c(&meta) != u32_at(40) {
            return Err(corrupt("bad index checksum", num));
        }
        meta.truncate((index_len + bloom_len) as usize);
        let mut index = Vec::new();
        let mut rest = &meta[..index_len as usize];
        while !rest.is_empty() {
            let bad = || corrupt("bad index", num);
            let (kl, r) = rest.split_at_checked(4).ok_or_else(bad)?;
            let kl = u32::from_le_bytes(kl.try_into().expect("4 bytes")) as usize;
            let (k, r) = r.split_at_checked(kl).ok_or_else(bad)?;
            let (o, r) = r.split_at_checked(8).ok_or_else(bad)?;
            let (l, r) = r.split_at_checked(4).ok_or_else(bad)?;
            index.push((
                k.to_vec(),
                u64::from_le_bytes(o.try_into().expect("8 bytes")),
                u32::from_le_bytes(l.try_into().expect("4 bytes")),
            ));
            rest = r;
        }
        let b = &meta[index_len as usize..];
        let bloom = Bloom {
            k: b[0],
            bits: b[1..].to_vec(),
        };
        // Blocks lie before the index, in order, within the file.
        let mut end = 0;
        for (_, off, len) in &index {
            if *off != end || *len < 4 {
                return Err(corrupt("bad block index", num));
            }
            end = off + *len as u64;
        }
        if end != index_off {
            return Err(corrupt("bad block index", num));
        }
        let mut run = Run {
            num,
            file,
            first: index.first().map(|(k, _, _)| k.clone()).unwrap_or_default(),
            index,
            bloom,
            cache,
            size,
            entries,
            last: Vec::new(),
        };
        // The largest key is the last entry of the last block.
        if let Some(i) = run.index.len().checked_sub(1) {
            let b = run.block(i)?;
            let n = b
                .len()
                .checked_sub(1)
                .ok_or_else(|| corrupt("empty block", num))?;
            run.last = b.key(n).to_vec();
        }
        Ok(run)
    }

    /// The smallest key in the run.
    pub fn first_key(&self) -> &[u8] {
        &self.first
    }

    /// The largest key in the run.
    pub fn last_key(&self) -> &[u8] {
        &self.last
    }

    /// Whether the run may hold keys within `[lo, hi]`.
    pub fn overlaps(&self, lo: &[u8], hi: &[u8]) -> bool {
        self.first.as_slice() <= hi && lo <= self.last.as_slice()
    }

    /// Block `i`, from the cache or read and verified.
    fn block(&self, i: usize) -> Result<Arc<Block>> {
        let (_, off, len) = &self.index[i];
        if let Some(b) = self.cache.get(self.num, *off) {
            return Ok(b);
        }
        let mut buf = vec![0u8; *len as usize];
        self.file.read(*off, &mut buf).map_err(se)?;
        let b = Arc::new(Block::parse(buf, self.num)?);
        self.cache.insert(self.num, *off, b.clone());
        Ok(b)
    }

    /// Blocks `first..first + n`, with a single read, verified. Blocks are
    /// contiguous in the file. With `fill_cache`, they are cached as well.
    fn read_blocks(&self, first: usize, n: usize, fill_cache: bool) -> Result<Vec<Arc<Block>>> {
        assert!(n > 0 && first + n <= self.index.len(), "blocks in range");
        let (_, start, _) = self.index[first];
        let (_, last_off, last_len) = self.index[first + n - 1];
        let end = last_off + u64::from(last_len);
        let mut buf = vec![0u8; (end - start) as usize];
        self.file.read(start, &mut buf).map_err(se)?;
        let mut out = Vec::with_capacity(n);
        for (_, off, len) in &self.index[first..first + n] {
            let at = (off - start) as usize;
            let block = buf
                .get(at..at + *len as usize)
                .ok_or_else(|| corrupt("blocks are not contiguous", self.num))?;
            let b = Arc::new(Block::parse(block.to_vec(), self.num)?);
            if fill_cache {
                self.cache.insert(self.num, *off, b.clone());
            }
            out.push(b);
        }
        Ok(out)
    }

    /// The block that would hold `key`, if any.
    fn block_for(&self, key: &[u8]) -> Option<usize> {
        self.index
            .partition_point(|(first, _, _)| first.as_slice() <= key)
            .checked_sub(1)
    }

    /// `f` of the run's entry for `key`, read in place (`None` for a
    /// tombstone); `None` if the run has no entry for it. `h` is
    /// `hash(key)`, computed once for all runs.
    pub fn get_with<R>(
        &self,
        key: &[u8],
        h: u64,
        f: &mut impl FnMut(Option<&[u8]>) -> R,
    ) -> Result<Option<R>> {
        if !self.bloom.may_contain(h) {
            return Ok(None);
        }
        let Some(b) = self.block_for(key) else {
            return Ok(None);
        };
        let block = self.block(b)?;
        let i = block.partition_point(|k| k < key);
        Ok((i < block.len() && block.key(i) == key).then(|| f(block.value(i))))
    }
}

/// One block's entries, checksum-verified and indexed: entries are read in
/// place, without decoding the whole block.
pub struct Block {
    data: Vec<u8>,
    /// Offset of each entry in `data`.
    offsets: Vec<u32>,
}

impl Block {
    fn parse(mut buf: Vec<u8>, num: u64) -> Result<Block> {
        let bad = || corrupt("bad block", num);
        if buf.len() < 4 {
            return Err(bad());
        }
        let body_len = buf.len() - 4;
        let crc = u32::from_le_bytes(buf[body_len..].try_into().expect("4 bytes"));
        buf.truncate(body_len);
        if crc32c(&buf) != crc {
            return Err(bad());
        }
        // Validate the layout once, so the accessors can index freely.
        let mut offsets = Vec::new();
        let mut pos = 0usize;
        while pos < buf.len() {
            let h = buf.get(pos..pos + ENTRY_HEADER).ok_or_else(bad)?;
            let kind = h[0];
            let kl = u32::from_le_bytes(h[1..5].try_into().expect("4 bytes")) as usize;
            let vl = u32::from_le_bytes(h[5..9].try_into().expect("4 bytes")) as usize;
            match kind {
                PUT => {}
                DELETE if vl == 0 => {}
                DELETE => return Err(bad()),
                _ => return Err(corrupt(&format!("entry kind {kind} is not supported"), num)),
            }
            let end = pos + ENTRY_HEADER + kl + vl;
            if end > buf.len() {
                return Err(bad());
            }
            offsets.push(pos as u32);
            pos = end;
        }
        Ok(Block { data: buf, offsets })
    }

    pub fn len(&self) -> usize {
        self.offsets.len()
    }

    /// (where the key starts, key length, value length, kind). `parse`
    /// validated every entry, so the slicing cannot fail.
    fn header(&self, i: usize) -> (usize, usize, usize, u8) {
        let p = self.offsets[i] as usize;
        let h = &self.data[p..p + ENTRY_HEADER];
        let kl = u32::from_le_bytes(h[1..5].try_into().expect("4 bytes"));
        let vl = u32::from_le_bytes(h[5..9].try_into().expect("4 bytes"));
        (p + ENTRY_HEADER, kl as usize, vl as usize, h[0])
    }

    pub fn key(&self, i: usize) -> &[u8] {
        let (k, kl, _, _) = self.header(i);
        &self.data[k..k + kl]
    }

    pub fn value(&self, i: usize) -> Option<&[u8]> {
        let (k, kl, vl, kind) = self.header(i);
        (kind == PUT).then(|| &self.data[k + kl..k + kl + vl])
    }

    /// The first entry whose key fails `pred` (keys are sorted).
    fn partition_point(&self, pred: impl Fn(&[u8]) -> bool) -> usize {
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if pred(self.key(mid)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// The entries within the bounds, as a range of entry numbers.
    fn range(&self, lo: &Bound<Vec<u8>>, hi: &Bound<Vec<u8>>) -> std::ops::Range<usize> {
        let start = match lo {
            Bound::Included(l) => self.partition_point(|k| k < l.as_slice()),
            Bound::Excluded(l) => self.partition_point(|k| k <= l.as_slice()),
            Bound::Unbounded => 0,
        };
        let end = match hi {
            Bound::Included(h) => self.partition_point(|k| k <= h.as_slice()),
            Bound::Excluded(h) => self.partition_point(|k| k < h.as_slice()),
            Bound::Unbounded => self.len(),
        };
        start..end.max(start)
    }

    fn bytes(&self) -> usize {
        self.data.len() + 4 * self.offsets.len() + 64
    }
}

const CACHE_SHARDS: usize = 16;

/// Verified blocks, shared by all runs of an engine, bounded in bytes.
/// Eviction is first-in, first-out: simple, and enough while the hot set
/// fits (SPEC §1.4: measure before building more).
pub struct BlockCache {
    shards: Vec<Mutex<CacheShard>>,
    shard_bytes: usize,
}

#[derive(Default)]
struct CacheShard {
    map: HashMap<(u64, u64), Arc<Block>>,
    order: VecDeque<(u64, u64)>,
    bytes: usize,
}

impl BlockCache {
    pub fn new(bytes: usize) -> Arc<BlockCache> {
        Arc::new(BlockCache {
            shards: (0..CACHE_SHARDS).map(|_| Mutex::default()).collect(),
            shard_bytes: bytes / CACHE_SHARDS,
        })
    }

    fn shard(&self, run: u64, off: u64) -> std::sync::MutexGuard<'_, CacheShard> {
        let i = (run.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (off >> 12)) as usize % CACHE_SHARDS;
        // A panic while holding the lock is fatal to the node (R-IMPL-3).
        self.shards[i].lock().expect("cache lock poisoned")
    }

    fn get(&self, run: u64, off: u64) -> Option<Arc<Block>> {
        self.shard(run, off).map.get(&(run, off)).cloned()
    }

    fn insert(&self, run: u64, off: u64, block: Arc<Block>) {
        let size = block.bytes();
        if size > self.shard_bytes {
            return;
        }
        let mut s = self.shard(run, off);
        if s.map.insert((run, off), block).is_some() {
            return;
        }
        s.order.push_back((run, off));
        s.bytes += size;
        while s.bytes > self.shard_bytes {
            let old = s.order.pop_front().expect("bytes > 0 means entries");
            let b = s.map.remove(&old).expect("order and map agree");
            s.bytes -= b.bytes();
        }
    }
}

/// A cursor over a run's entries within bounds, a block at a time. Entries
/// are read in place: `key` and `value` borrow from the cached block.
pub struct RunCursor<'a> {
    run: &'a Run,
    lo: Bound<Vec<u8>>,
    hi: Bound<Vec<u8>>,
    reverse: bool,
    /// The next block to load, if any.
    next: Option<usize>,
    /// Blocks already read ahead, in visiting order, with their numbers.
    ahead: VecDeque<(usize, Arc<Block>)>,
    /// Blocks to read at the next miss.
    readahead: usize,
    /// Whether blocks read go into the cache (not for merges, whose input
    /// would evict what readers use).
    fill_cache: bool,
    /// The current block, the entries of it still to visit, and the entry
    /// the cursor is on.
    block: Option<Arc<Block>>,
    rest: std::ops::Range<usize>,
    pos: Option<usize>,
}

pub(super) fn after_lo(k: &[u8], lo: &Bound<Vec<u8>>) -> bool {
    match lo {
        Bound::Included(l) => k >= l.as_slice(),
        Bound::Excluded(l) => k > l.as_slice(),
        Bound::Unbounded => true,
    }
}

pub(super) fn before_hi(k: &[u8], hi: &Bound<Vec<u8>>) -> bool {
    match hi {
        Bound::Included(h) => k <= h.as_slice(),
        Bound::Excluded(h) => k < h.as_slice(),
        Bound::Unbounded => true,
    }
}

impl<'a> RunCursor<'a> {
    /// A cursor before the first entry: call `advance` to reach it.
    pub fn new(
        run: &'a Run,
        lo: Bound<Vec<u8>>,
        hi: Bound<Vec<u8>>,
        reverse: bool,
        fill_cache: bool,
    ) -> Self {
        let next = if run.index.is_empty() {
            None
        } else if reverse {
            match &hi {
                Bound::Included(h) | Bound::Excluded(h) => run.block_for(h),
                Bound::Unbounded => Some(run.index.len() - 1),
            }
        } else {
            match &lo {
                Bound::Included(l) | Bound::Excluded(l) => Some(run.block_for(l).unwrap_or(0)),
                Bound::Unbounded => Some(0),
            }
        };
        RunCursor {
            run,
            lo,
            hi,
            reverse,
            next,
            ahead: VecDeque::new(),
            readahead: 1,
            fill_cache,
            block: None,
            rest: 0..0,
            pos: None,
        }
    }

    /// Block `b`, which the cursor visits next. On a cache miss, read
    /// ahead past it in the same read, as far as the readahead and the
    /// bounds allow, and double the readahead for the next miss.
    fn load(&mut self, b: usize) -> Result<Arc<Block>> {
        if let Some((n, block)) = self.ahead.pop_front() {
            assert_eq!(n, b, "read-ahead blocks are visited in order");
            return Ok(block);
        }
        let run = self.run;
        if let Some(block) = run.cache.get(run.num, run.index[b].1) {
            return Ok(block);
        }
        // How many blocks the cursor would visit from `b` on, within the
        // bounds and the readahead.
        let mut n = 1;
        while n < self.readahead {
            let more = if self.reverse {
                b >= n && after_lo(&run.index[b + 1 - n].0, &self.lo)
            } else {
                b + n < run.index.len() && before_hi(&run.index[b + n].0, &self.hi)
            };
            if !more {
                break;
            }
            n += 1;
        }
        self.readahead = (self.readahead * 2).min(MAX_READAHEAD);
        let first = if self.reverse { b + 1 - n } else { b };
        let mut blocks = run.read_blocks(first, n, self.fill_cache)?;
        if self.reverse {
            blocks.reverse();
        }
        let mut it = blocks.into_iter();
        let block = it.next().expect("at least one block");
        for (i, x) in it.enumerate() {
            let num = if self.reverse { b - i - 1 } else { b + i + 1 };
            self.ahead.push_back((num, x));
        }
        Ok(block)
    }

    /// The current entry's key; `None` once past the end.
    pub fn key(&self) -> Option<&[u8]> {
        Some(self.block.as_ref()?.key(self.pos?))
    }

    /// The current entry's value; `None` for a tombstone (or past the end).
    pub fn value(&self) -> Option<&[u8]> {
        self.block.as_ref()?.value(self.pos?)
    }

    /// Move to the next entry.
    pub fn advance(&mut self) -> Result<()> {
        loop {
            let i = if self.reverse {
                self.rest.next_back()
            } else {
                self.rest.next()
            };
            if i.is_some() {
                self.pos = i;
                return Ok(());
            }
            self.pos = None;
            self.block = None;
            let Some(b) = self.next else {
                return Ok(());
            };
            // Stop once a whole block lies outside the bounds.
            let first = &self.run.index[b].0;
            if !self.reverse && !before_hi(first, &self.hi) {
                self.next = None;
                return Ok(());
            }
            self.next = if self.reverse {
                // Blocks before this one hold only smaller keys: stop below lo.
                b.checked_sub(1).filter(|_| after_lo(first, &self.lo))
            } else {
                Some(b + 1).filter(|n| *n < self.run.index.len())
            };
            let block = self.load(b)?;
            self.rest = block.range(&self.lo, &self.hi);
            self.block = Some(block);
        }
    }
}

/// A bloom filter over key hashes.
struct Bloom {
    k: u8,
    bits: Vec<u8>,
}

impl Bloom {
    fn build(hashes: &[u64]) -> Bloom {
        let nbits = (hashes.len() * BLOOM_BITS_PER_KEY).max(64);
        let mut bits = vec![0u8; nbits.div_ceil(8)];
        let m = (bits.len() * 8) as u64;
        for &h in hashes {
            for p in probes(h, BLOOM_K, m) {
                bits[(p / 8) as usize] |= 1 << (p % 8);
            }
        }
        Bloom { k: BLOOM_K, bits }
    }

    fn may_contain(&self, h: u64) -> bool {
        let m = (self.bits.len() * 8) as u64;
        probes(h, self.k, m).all(|p| self.bits[(p / 8) as usize] & (1 << (p % 8)) != 0)
    }
}

fn probes(h: u64, k: u8, m: u64) -> impl Iterator<Item = u64> {
    let h1 = h & 0xFFFF_FFFF;
    let h2 = (h >> 32) | 1;
    (0..k as u64).map(move |i| (h1.wrapping_add(i.wrapping_mul(h2))) % m)
}

/// A stable 64-bit hash (FNV-1a, then a splitmix finalizer). Stored in
/// files, so it must never change.
pub fn hash(key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(entries: &[(u8, &[u8], &[u8])]) -> Vec<u8> {
        let mut b = Vec::new();
        for (kind, k, v) in entries {
            b.push(*kind);
            b.extend_from_slice(&(k.len() as u32).to_le_bytes());
            b.extend_from_slice(&(v.len() as u32).to_le_bytes());
            b.extend_from_slice(&0u64.to_le_bytes());
            b.extend_from_slice(k);
            b.extend_from_slice(v);
        }
        let crc = crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        b
    }

    // spec: R-STOR-1, R-STOR-2
    #[test]
    fn entry_kinds() {
        let b = Block::parse(block(&[(PUT, b"a", b"1"), (DELETE, b"b", b"")]), 1).unwrap();
        assert_eq!((b.key(0), b.value(0)), (&b"a"[..], Some(&b"1"[..])));
        assert_eq!((b.key(1), b.value(1)), (&b"b"[..], None));
        // Reserved range deletes, unknown kinds and deletes with a value are
        // refused, even under a valid checksum.
        for bad in [
            block(&[(2, b"a", b"z")]),
            block(&[(9, b"a", b"")]),
            block(&[(DELETE, b"a", b"x")]),
        ] {
            assert!(matches!(Block::parse(bad, 1), Err(Error::Corruption(_))));
        }
    }
}
