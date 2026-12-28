//! Runs: immutable sorted files of key → value-or-tombstone.
//!
//! ```text
//! block*  index  bloom  footer
//!
//! block  := entry* crc32c(entries):u32 zeros
//!           zeros: up to the next multiple of 4096 bytes in the file
//!           (E-0176), so each block starts on a page
//! entry  := kind:u8 klen:u32 vlen:u32 ts:u64 key value
//!           kind: 0 put, 1 delete (no value), 2 range delete (value: the
//!           exclusive end key; reserved for range-scoped snapshot installs,
//!           E-0045, and rejected until implemented)
//!           3 blob: the value is in a blob file; value: a pointer,
//!           blob file number:u64 offset:u64 length:u32 crc32c:u32
//!           ts: the version's commit timestamp (MVCC, R-STOR-4).
//!           Entries are ordered by key, then by ts descending: a key's
//!           versions are next to each other, newest first, and may span
//!           blocks.
//! index  := (klen:u32 first_key offset:u64 len:u32)*
//! bloom  := line*, of 64 bytes each (see [`Bloom`])
//! footer := index_off:u64 index_len:u64 bloom_off:u64 bloom_len:u64
//!           entries:u64 crc32c(index ‖ bloom ‖ footer[..40]):u32
//!           format:u32 magic:u64
//! ```
//!
//! All integers are little-endian. Every block, and the index with the
//! bloom filter, is checksummed: corruption is detected, never returned
//! (SPEC R-STOR-1). The index and the bloom filter stay in memory.

use std::cmp::Ordering as Order;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use super::memtable::head;

use crate::crc::crc32c;
use crate::error::{Error, Result};
use crate::map::Map;
use crate::vfs::VfsFile;

const MAGIC: u64 = 0x7a65_7461_5255_4e31; // "zetaRUN1"
/// Format 2 added blob pointers (entry kind 3), format 3 the lines of the
/// bloom filter. Older ones are refused.
const FORMAT: u32 = 3;
const FOOTER: usize = 56;
const PUT: u8 = 0;
const DELETE: u8 = 1;
const BLOB: u8 = 3;
/// A blob pointer's length.
pub const BLOB_POINTER: usize = 24;
/// Values at least this long are written to a blob file at flush, and
/// compaction moves only their pointers.
pub const MIN_BLOB: usize = 512;
/// Bytes before an entry's key.
const ENTRY_HEADER: usize = 17;
/// Target block size. Small blocks keep point reads cheap.
const BLOCK: usize = 4096;
/// Blocks start at multiples of this, the page size of Linux and of most
/// SSDs, padded with zeros in between (E-0176).
const ALIGN: u64 = 4096;

/// Whether a run's blocks lie before its index, in order, within the file,
/// each after its predecessor or its padding. Runs written before E-0176
/// have no padding, and stay readable. The padding is in no CRC, and no
/// read parses it.
fn blocks_in_order(index: &[(Vec<u8>, u64, u32)], index_off: u64) -> bool {
    let padded = |end: u64, at: u64| at >= end && at - end < ALIGN;
    let mut end = 0;
    for (_, off, len) in index {
        if !padded(end, *off) || *len < 4 {
            return false;
        }
        end = off + u64::from(*len);
    }
    padded(end, index_off)
}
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
/// Bits set for each key, in one line.
const BLOOM_K: u32 = 7;
/// Bytes in a line of a bloom filter.
const LINE: usize = 64;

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
    /// The last key added, if any (reused, to check the order), and its
    /// version's timestamp.
    last: Vec<u8>,
    last_ts: u64,
    /// Bytes of values in each blob file the run points into.
    refs: BTreeMap<u64, u64>,
}

impl RunWriter {
    pub fn new(file: VfsFile, num: u64) -> Result<RunWriter> {
        // The run is read through this handle once finished.
        file.advise_random().map_err(se)?;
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
            last_ts: 0,
            refs: BTreeMap::new(),
        })
    }

    /// Bytes of the run so far, without its index and filter.
    pub fn bytes(&self) -> u64 {
        self.off + (self.out.len() - self.block_start) as u64
    }

    /// The last key added (empty if none).
    pub fn last_key(&self) -> &[u8] {
        &self.last
    }

    pub fn add(&mut self, key: &[u8], ts: u64, value: Option<&[u8]>) -> Result<()> {
        self.add_raw(key, ts, value.map_or(Raw::Delete, Raw::Put))
    }

    /// Add a version as stored: a blob pointer stays a pointer. Versions
    /// come by key, then newest first.
    pub fn add_raw(&mut self, key: &[u8], ts: u64, raw: Raw<'_>) -> Result<()> {
        let (kind, value) = match raw {
            Raw::Put(v) => (PUT, Some(v)),
            Raw::Delete => (DELETE, None),
            Raw::Blob(p) => {
                let (num, len) = blob_target(p);
                *self.refs.entry(num).or_default() += len;
                (BLOB, Some(p))
            }
        };
        assert!(
            self.hashes.is_empty()
                || self.last.as_slice() < key
                || (self.last.as_slice() == key && ts < self.last_ts),
            "run entries ascend by key, then descend by timestamp"
        );
        // An entry that would take the block past [`BLOCK`] starts the next
        // one, so blocks fit their 4 KiB pages; a larger entry gets a
        // block of its own.
        let need = ENTRY_HEADER + key.len() + value.map_or(0, <[u8]>::len) + 4;
        if self.block_first.is_some() && self.out.len() - self.block_start + need > BLOCK {
            self.finish_block()?;
        }
        self.last.clear();
        self.last.extend_from_slice(key);
        self.last_ts = ts;
        if self.block_first.is_none() {
            self.block_first = Some(key.to_vec());
        }
        let out = &mut self.out;
        out.push(kind);
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        let vlen = value.map_or(0, |v| v.len() as u32);
        out.extend_from_slice(&vlen.to_le_bytes());
        out.extend_from_slice(&ts.to_le_bytes());
        out.extend_from_slice(key);
        if let Some(v) = value {
            out.extend_from_slice(v);
        }
        self.hashes.push(hash(key));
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
        // Zeros to the next page, so every block starts on one and a
        // block read is one page read, never two (E-0176).
        let pad = (ALIGN - (self.off + len as u64) % ALIGN) % ALIGN;
        self.out.resize(self.out.len() + pad as usize, 0);
        self.off += len as u64 + pad;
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
        bloom.write(&mut meta);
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
            skip: index_skip(&self.index),
            heads: index_heads(&self.index),
            index: self.index,
            bloom,
            cache,
            size,
            entries: self.hashes.len() as u64,
            last: self.last,
            blobs: self
                .refs
                .into_iter()
                .map(|(num, bytes)| BlobRef {
                    num,
                    bytes,
                    file: None,
                })
                .collect(),
        })
    }
}

/// An open run.
pub struct Run {
    pub num: u64,
    file: VfsFile,
    /// (first key, offset, length) of each block.
    index: Vec<(Vec<u8>, u64, u32)>,
    /// The index's search keys, side by side: the length of the prefix
    /// all first keys share, and 16 bytes of each first key after it
    /// (E-0171).
    skip: usize,
    heads: Vec<u128>,
    bloom: Bloom,
    cache: Arc<BlockCache>,
    /// File size in bytes.
    pub size: u64,
    pub entries: u64,
    /// The smallest and largest key (empty if the run has no entries).
    first: Vec<u8>,
    last: Vec<u8>,
    /// The blob files the run points into. The engine attaches their
    /// files before it installs or opens the run.
    pub blobs: Vec<BlobRef>,
}

impl Run {
    /// The value of a blob pointer held by this run. A value the cache
    /// holds is served from it. Otherwise a point read reads the value
    /// alone, and caches it at once while there is room, and otherwise on its
    /// second miss, so that values read once do not evict others (E-0172). A
    /// scan reads [`SCAN_SPAN`] bytes from the value on, in its direction,
    /// uncached: values next to each other in key order sit next to each other
    /// in their file, and `near`, the spans a scan read last from each file,
    /// serves the next ones without even a cache lookup. A value is checked against its pointer's
    /// checksum when it is read from the file alone, and each time a span
    /// serves it, as a span has none of its own (E-0175).
    pub fn blob_value(&self, ptr: &[u8], near: &[BlobValue], read: BlobRead) -> Result<BlobValue> {
        let (num, len) = blob_target(ptr);
        let off = u64::from_le_bytes(ptr[8..16].try_into().expect("8 bytes"));
        let crc = u32::from_le_bytes(ptr[20..24].try_into().expect("4 bytes"));
        let checked = |v: BlobValue| {
            if crc32c(v.data()) != crc {
                return Err(Error::Corruption(format!(
                    "blob file {num:016x}: bad value at {off}"
                )));
            }
            Ok(v)
        };
        let at = |block: Arc<Block>, start: u64| BlobValue {
            block,
            num,
            start,
            at: (off - start) as usize,
            len: len as usize,
        };
        // A span a scan read already holds it: the value read
        // from the same file just before, most likely.
        if let Some(n) = near.iter().find(|n| {
            n.num == num && n.start <= off && off + len <= n.start + n.block.data.len() as u64
        }) {
            return checked(at(n.block.clone(), n.start));
        }
        let room = match self.cache.value(num, off, len as usize) {
            Ok(v) => return Ok(at(v, off)),
            Err(room) => room,
        };
        let b = self.blob_ref(num)?;
        let file = b.file.as_ref().expect("checked by blob_ref");
        if let BlobRead::Scan { reverse } = read {
            // The values this file holds for the scan's next keys lie
            // beside this one. Near the end of the file, the span stops
            // at its end: reading the value alone there would read each
            // of the file's last values on its own.
            let span = SCAN_SPAN.max(len);
            let from = if reverse {
                (off + len).saturating_sub(span)
            } else {
                off
            };
            let mut r = vec![0u8; span as usize];
            if file.read(from, &mut r).is_err() {
                let end = file.len().map_err(se)?;
                let to = end.min(from + span).max(off + len);
                r.truncate((to - from) as usize);
                file.read(from, &mut r).map_err(se)?;
            }
            let block = Arc::new(Block {
                data: r,
                offsets: Vec::new(),
                skip: 0,
                heads: Vec::new(),
            });
            return checked(at(block, from));
        }
        let mut v = Vec::new();
        read_blob(file, ptr, &mut v)?;
        let block = Arc::new(Block {
            data: v,
            offsets: Vec::new(),
            skip: 0,
            heads: Vec::new(),
        });
        if room || self.cache.second_miss(num, off) {
            self.cache.insert_value(num, off, block.clone());
        }
        Ok(at(block, off))
    }

    /// The blob file `num`, which this run points into, with its file.
    fn blob_ref(&self, num: u64) -> Result<&BlobRef> {
        self.blobs
            .iter()
            .find(|b| b.num == num && b.file.is_some())
            .ok_or_else(|| {
                corrupt(
                    &format!("points into blob file {num:016x}, not one of its own"),
                    self.num,
                )
            })
    }

    pub fn open(file: VfsFile, num: u64, cache: Arc<BlockCache>) -> Result<Run> {
        file.advise_random().map_err(se)?;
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
            || bloom_len == 0
            || !bloom_len.is_multiple_of(LINE as u64)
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
        let bloom = Bloom::read(&meta[index_len as usize..]);
        if !blocks_in_order(&index, index_off) {
            return Err(corrupt("bad block index", num));
        }
        let mut run = Run {
            num,
            file,
            first: index.first().map(|(k, _, _)| k.clone()).unwrap_or_default(),
            skip: index_skip(&index),
            heads: index_heads(&index),
            index,
            bloom,
            cache,
            size,
            entries,
            last: Vec::new(),
            blobs: Vec::new(),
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
        if let Some(b) = self.cache.get(self.num, *off, true) {
            return Ok(b);
        }
        let mut buf = vec![0u8; *len as usize];
        self.file.read(*off, &mut buf).map_err(se)?;
        let b = Arc::new(Block::parse(buf, self.num)?);
        self.cache.insert(self.num, *off, b.clone());
        Ok(b)
    }

    /// Blocks `first..first + n`, with a single read (padding between them
    /// included), verified. With `fill_cache`, they are cached as well.
    fn read_blocks(&self, first: usize, n: usize, fill_cache: bool) -> Result<Vec<Arc<Block>>> {
        assert!(n > 0 && first + n <= self.index.len(), "blocks in range");
        let (_, start, _) = self.index[first];
        let (_, last_off, last_len) = self.index[first + n - 1];
        let end = last_off + u64::from(last_len);
        let mut buf = vec![0u8; (end - start) as usize];
        self.file.read(start, &mut buf).map_err(se)?;
        if n == 1 {
            // A point read's block: parsed where it was read, uncopied.
            let b = Arc::new(Block::parse(buf, self.num)?);
            if fill_cache {
                self.cache.insert(self.num, start, b.clone());
            }
            return Ok(vec![b]);
        }
        let mut out = Vec::with_capacity(n);
        for (_, off, len) in &self.index[first..first + n] {
            let at = (off - start) as usize;
            let block = buf
                .get(at..at + *len as usize)
                .ok_or_else(|| corrupt("blocks out of order", self.num))?;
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
        self.index_partition(key, true).checked_sub(1)
    }

    /// The number of blocks whose first key is below `key` (or at or
    /// below it, with `or_equal`). Compares 16-byte heads after the
    /// shared prefix, which sit side by side in memory, and whole keys
    /// only when heads are equal.
    fn index_partition(&self, key: &[u8], or_equal: bool) -> usize {
        index_partition(&self.index, self.skip, &self.heads, key, or_equal)
    }

    /// The first block that may hold a version of `key`: a key's versions
    /// may start in the block before the first one that starts with it.
    fn first_block_for(&self, key: &[u8]) -> usize {
        self.index_partition(key, false).saturating_sub(1)
    }

    /// `f` of the run's newest version of `key` at or below `ts`, and of
    /// its timestamp, read in place (`None` for a tombstone); `None` if the
    /// run has no such version. `h` is `hash(key)`, computed once for all
    /// runs.
    pub fn get_with<R>(
        &self,
        key: &[u8],
        h: u64,
        ts: u64,
        f: &mut impl FnMut(u64, Option<&[u8]>) -> R,
    ) -> Result<Option<R>> {
        if !self.bloom.may_contain(h) || self.index.is_empty() {
            return Ok(None);
        }
        let mut b = self.first_block_for(key);
        let block = self.block(b)?;
        let mut i = block.seek(key, false);
        let mut block = block;
        // The key's versions, newest first, across blocks if need be.
        loop {
            if i == block.len() {
                b += 1;
                if b == self.index.len() {
                    return Ok(None);
                }
                block = self.block(b)?;
                i = 0;
                continue;
            }
            if block.key(i) != key {
                return Ok(None);
            }
            if block.ts(i) <= ts {
                break;
            }
            i += 1;
        }
        let t = block.ts(i);
        Ok(Some(match block.raw(i) {
            Raw::Put(v) => f(t, Some(v)),
            Raw::Delete => f(t, None),
            Raw::Blob(p) => f(t, Some(self.blob_value(p, &[], BlobRead::Point)?.data())),
        }))
    }
}

/// One block's entries, checksum-verified and indexed: entries are read in
/// place, without decoding the whole block.
pub struct Block {
    data: Vec<u8>,
    /// Offset of each entry in `data`.
    offsets: Vec<u32>,
    /// The length of the prefix every key in the block shares, and the
    /// 4 bytes after it of each key, big-endian and zero-padded: a search
    /// compares these integers and reads the keys' bytes only on a tie,
    /// as the index does (E-0171). Empty for blob values.
    skip: usize,
    heads: Vec<u32>,
}

/// The 4 bytes of `b` from `skip` on, big-endian, zero-padded: ordered as
/// the keys are where they differ (see [`index_heads`]).
fn block_head(b: &[u8], skip: usize) -> u32 {
    let b = b.get(skip..).unwrap_or(&[]);
    let mut a = [0u8; 4];
    let n = b.len().min(4);
    a[..n].copy_from_slice(&b[..n]);
    u32::from_be_bytes(a)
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
                BLOB if vl == BLOB_POINTER => {}
                BLOB => return Err(bad()),
                _ => return Err(corrupt(&format!("entry kind {kind} is not supported"), num)),
            }
            let end = pos + ENTRY_HEADER + kl + vl;
            if end > buf.len() {
                return Err(bad());
            }
            offsets.push(pos as u32);
            pos = end;
        }
        let mut block = Block {
            data: buf,
            offsets,
            skip: 0,
            heads: Vec::new(),
        };
        if block.len() > 1 {
            // Sorted, so the first and last keys share the least.
            let (a, b) = (block.key(0), block.key(block.len() - 1));
            block.skip = a.iter().zip(b).take_while(|(x, y)| x == y).count();
            block.heads = (0..block.len())
                .map(|i| block_head(block.key(i), block.skip))
                .collect();
        }
        Ok(block)
    }

    /// The first entry whose key is not below `key` (or, with `or_equal`,
    /// above it), by heads where `key` shares the block's prefix.
    fn seek(&self, key: &[u8], or_equal: bool) -> usize {
        let below = |o: Order| o == Order::Less || (or_equal && o == Order::Equal);
        if self.heads.is_empty() || self.key(0).get(..self.skip) != key.get(..self.skip) {
            return self.partition_point(|k| below(k.cmp(key)));
        }
        let h = block_head(key, self.skip);
        let rest = &key[self.skip..];
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            let o = self.heads[mid]
                .cmp(&h)
                .then_with(|| self.key(mid)[self.skip..].cmp(rest));
            if below(o) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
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

    /// The entry's commit timestamp.
    pub fn ts(&self, i: usize) -> u64 {
        let p = self.offsets[i] as usize;
        u64::from_le_bytes(self.data[p + 9..p + 17].try_into().expect("8 bytes"))
    }

    /// The entry as stored.
    pub fn raw(&self, i: usize) -> Raw<'_> {
        let (k, kl, vl, kind) = self.header(i);
        let v = &self.data[k + kl..k + kl + vl];
        match kind {
            PUT => Raw::Put(v),
            DELETE => Raw::Delete,
            _ => Raw::Blob(v),
        }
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
            Bound::Included(l) => self.seek(l, false),
            Bound::Excluded(l) => self.seek(l, true),
            Bound::Unbounded => 0,
        };
        let end = match hi {
            Bound::Included(h) => self.seek(h, true),
            Bound::Excluded(h) => self.seek(h, false),
            Bound::Unbounded => self.len(),
        };
        start..end.max(start)
    }

    fn bytes(&self) -> usize {
        // The struct and its Arc's counts.
        self.data.len() + 4 * self.offsets.capacity() + 4 * self.heads.capacity() + 96
    }
}

/// The cache is split into up to this many shards, each with its own
/// lock, and at least [`SHARD_MIN`] bytes each. With 16, threads serving
/// index scans (about 300 lookups each) spent most of their time waiting
/// for one another's shard locks (E-0168).
const CACHE_SHARDS: usize = 128;
const SHARD_MIN: usize = 4 << 20;

/// Verified blocks, shared by all runs of an engine, bounded in bytes.
/// Eviction is first-in, first-out: simple, and enough while the hot set
/// fits (SPEC §1.4: measure before building more).
pub struct BlockCache {
    shards: Vec<Mutex<CacheShard>>,
    shard_bytes: usize,
    /// Values missed once, a bit per hash (a doorkeeper, as in TinyLFU):
    /// in a full shard a value is cached on its second miss. It is
    /// cleared after as many misses as the values' share holds values, so
    /// it remembers only recent ones, and a value read twice in a while
    /// out of many more (uniform reads) is rarely admitted.
    seen: Box<[std::sync::atomic::AtomicU64]>,
    seen_set: std::sync::atomic::AtomicUsize,
    seen_max: usize,
}

type KeyMap<V> = Map<(u64, u64), V>;

#[derive(Default)]
struct CacheShard {
    map: KeyMap<Arc<Block>>,
    order: VecDeque<(u64, u64)>,
    bytes: usize,
    /// Blob values cached, apart from `order`, and their bytes, which
    /// `bytes` includes.
    values: VecDeque<(u64, u64)>,
    value_bytes: usize,
    hits: u64,
    misses: u64,
}

/// The share of a shard that blob values keep when it is full. They may
/// fill what room the run blocks leave, but every read needs the blocks, so
/// values beyond this share are evicted before any block.
const VALUE_SHARE: usize = 8;

impl BlockCache {
    pub fn new(bytes: usize) -> Arc<BlockCache> {
        Arc::new(BlockCache {
            shards: (0..(bytes / SHARD_MIN).clamp(1, CACHE_SHARDS))
                .map(|_| Mutex::default())
                .collect(),
            shard_bytes: bytes / (bytes / SHARD_MIN).clamp(1, CACHE_SHARDS),
            // Eight bits per value the share holds keep false positives
            // near 12% when it clears.
            seen: (0..(bytes / VALUE_SHARE / MIN_BLOB * 8 / 64).max(64))
                .map(|_| std::sync::atomic::AtomicU64::new(0))
                .collect(),
            seen_set: std::sync::atomic::AtomicUsize::new(0),
            seen_max: (bytes / VALUE_SHARE / MIN_BLOB).max(64),
        })
    }

    /// Whether the value at `off` of blob file `num` was missed before
    /// since the doorkeeper last cleared; marks it missed.
    fn second_miss(&self, num: u64, off: u64) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let h = (num ^ off.rotate_left(17)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let word = &self.seen[(h >> 32) as usize % self.seen.len()];
        let bit = 1u64 << (h >> 58);
        if word.fetch_or(bit, Relaxed) & bit != 0 {
            return true;
        }
        if self.seen_set.fetch_add(1, Relaxed) + 1 >= self.seen_max {
            self.seen_set.store(0, Relaxed);
            for w in self.seen.iter() {
                w.store(0, Relaxed);
            }
        }
        false
    }

    fn shard(&self, run: u64, off: u64) -> std::sync::MutexGuard<'_, CacheShard> {
        let h = (run ^ (off >> 12)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let i = (h >> 32) as usize % self.shards.len();
        // A panic while holding the lock is fatal to the node (R-IMPL-3).
        self.shards[i].lock().expect("cache lock poisoned")
    }

    /// The block or value at `off` of file `run`, if cached, counted as a
    /// hit or a miss with `count`.
    fn get(&self, run: u64, off: u64, count: bool) -> Option<Arc<Block>> {
        let mut s = self.shard(run, off);
        let found = s.map.get(&(run, off)).cloned();
        if count {
            // Under the lock already held: no atomics on the read path.
            match found {
                Some(_) => s.hits += 1,
                None => s.misses += 1,
            }
        }
        found
    }

    pub fn stats(&self) -> super::stats::CacheStats {
        let mut sum = super::stats::CacheStats::default();
        for s in &self.shards {
            // As in `shard`.
            let s = s.lock().expect("cache lock poisoned");
            sum.hits += s.hits;
            sum.misses += s.misses;
            sum.bytes += s.bytes as u64;
        }
        sum
    }

    fn insert(&self, run: u64, off: u64, block: Arc<Block>) {
        let size = block.bytes();
        if size > self.shard_bytes {
            // Too small to hold it.
            return;
        }
        let mut s = self.shard(run, off);
        if s.map.insert((run, off), block).is_some() {
            return;
        }
        s.order.push_back((run, off));
        s.bytes += size;
        self.evict(&mut s);
    }

    /// The blob value at `off` of file `num`, `len` bytes long, or whether
    /// caching it would evict nothing.
    fn value(&self, num: u64, off: u64, len: usize) -> std::result::Result<Arc<Block>, bool> {
        let mut s = self.shard(num, off);
        if let Some(v) = s.map.get(&(num, off)).cloned() {
            s.hits += 1;
            return Ok(v);
        }
        s.misses += 1;
        Err(s.bytes + len <= self.shard_bytes)
    }

    /// Cache a blob value.
    fn insert_value(&self, num: u64, off: u64, block: Arc<Block>) {
        let size = block.bytes();
        if size > self.shard_bytes / VALUE_SHARE {
            return;
        }
        let mut s = self.shard(num, off);
        if s.map.contains_key(&(num, off)) {
            return;
        }
        s.map.insert((num, off), block);
        s.values.push_back((num, off));
        s.value_bytes += size;
        s.bytes += size;
        self.evict(&mut s);
    }

    /// Make a shard fit its size again: the oldest values go while they
    /// take more than their share, then the oldest blocks.
    fn evict(&self, s: &mut CacheShard) {
        while s.bytes > self.shard_bytes {
            let value = s.value_bytes > self.shard_bytes / VALUE_SHARE;
            let queue = if value { &mut s.values } else { &mut s.order };
            // Invariant: a shard over its size holds more blocks than fit
            // beside the values' share, or more values than that share.
            let old = queue.pop_front().expect("something to evict");
            let b = s.map.remove(&old).expect("the queues and the map agree");
            s.bytes -= b.bytes();
            if value {
                s.value_bytes -= b.bytes();
            }
        }
    }
}

/// A cursor over a run's entries within bounds, a block at a time. Entries
/// are read in place: `key` and `value` borrow from the cached block. A
/// reader's cursor visits each key's newest version at its timestamp; a
/// merge's visits every version.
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
    /// The block being scanned and the entries of it still to scan.
    block: Option<Arc<Block>>,
    rest: std::ops::Range<usize>,
    /// The entry the cursor is on.
    cur: Option<(Arc<Block>, usize)>,
    /// A reader's timestamp; `None` for a merge, which visits every
    /// version.
    at: Option<u64>,
    /// Forward, a reader's last key visited (`seen`: there is one), whose
    /// older versions it skips. In reverse, an entry scanned past.
    last: Vec<u8>,
    seen: bool,
    peeked: Option<usize>,
    /// Whether `value` reads blobs (readers) or the caller takes pointers
    /// as they are with `raw` (compaction), and the current blob's value.
    resolve: bool,
    blob: Option<BlobValue>,
    /// The blob values read last, one per file at most ([`NEAR`]), whose
    /// spans likely hold the next values from those files.
    near: Vec<BlobValue>,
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
    /// A cursor before the first entry: call `advance` to reach it. A
    /// reader's (`at`: its timestamp) fills the cache and reads blob
    /// values; a merge's (`at` is `None`) takes blob pointers as they are,
    /// and leaves the cache to readers.
    pub fn new(
        run: &'a Run,
        lo: Bound<Vec<u8>>,
        hi: Bound<Vec<u8>>,
        reverse: bool,
        at: Option<u64>,
    ) -> Self {
        let fill_cache = at.is_some();
        let next = if run.index.is_empty() {
            None
        } else if reverse {
            match &hi {
                Bound::Included(h) | Bound::Excluded(h) => run.block_for(h),
                Bound::Unbounded => Some(run.index.len() - 1),
            }
        } else {
            match &lo {
                Bound::Included(l) | Bound::Excluded(l) => Some(run.first_block_for(l)),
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
            cur: None,
            at,
            last: Vec::new(),
            seen: false,
            peeked: None,
            resolve: fill_cache,
            blob: None,
            near: Vec::new(),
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
        if let Some(block) = run.cache.get(run.num, run.index[b].1, self.fill_cache) {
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
        let (b, i) = self.cur.as_ref()?;
        Some(b.key(*i))
    }

    /// The current entry's commit timestamp.
    pub fn ts(&self) -> Option<u64> {
        let (b, i) = self.cur.as_ref()?;
        Some(b.ts(*i))
    }

    /// The current entry's value; `None` for a tombstone (or past the end).
    pub fn value(&self) -> Option<&[u8]> {
        let (b, i) = self.cur.as_ref()?;
        match b.raw(*i) {
            Raw::Put(v) => Some(v),
            Raw::Delete => None,
            Raw::Blob(_) => {
                assert!(self.resolve, "a compaction cursor takes blobs raw");
                // Invariant: the merge resolves the entry it returns first.
                Some(self.blob.as_ref().expect("resolved before value").data())
            }
        }
    }

    /// Read the current entry's blob value, if it has one, for `value`.
    /// The merge calls this only for the entry it returns, so shadowed
    /// versions are never read.
    pub fn resolve(&mut self) -> Result<()> {
        if self.resolve
            && self.blob.is_none()
            && let Some((block, i)) = &self.cur
            && let Raw::Blob(p) = block.raw(*i)
        {
            let read = BlobRead::Scan {
                reverse: self.reverse,
            };
            self.blob = Some(self.run.blob_value(p, &self.near, read)?);
        }
        Ok(())
    }

    /// The current entry as stored.
    pub fn raw(&self) -> Option<Raw<'_>> {
        let (b, i) = self.cur.as_ref()?;
        Some(b.raw(*i))
    }

    /// Move to the next entry: for a reader, the next key's newest version
    /// at its timestamp.
    pub fn advance(&mut self) -> Result<()> {
        // Only blocks that hold more than the value read can serve another
        // value; with at most NEAR of them, of at most a span each, a
        // cursor holds at most 1 MiB.
        if let Some(b) = self.blob.take().filter(|b| b.block.data.len() > b.len) {
            if let Some(i) = self.near.iter().position(|n| n.num == b.num) {
                self.near[i] = b;
            } else {
                if self.near.len() == NEAR {
                    self.near.remove(0);
                }
                self.near.push(b);
            }
        }
        let Some(at) = self.at else {
            self.cur = self.step()?.map(|i| (self.scanned(), i));
            return Ok(());
        };
        if !self.reverse {
            // Each key's versions come newest first: the first at or
            // below `at` is the one, and the rest of the key is skipped.
            while let Some(i) = self.step()? {
                let b = self.block.as_ref().expect("a block is scanned");
                if b.ts(i) > at || (self.seen && b.key(i) == self.last.as_slice()) {
                    continue;
                }
                self.last.clear();
                self.last.extend_from_slice(b.key(i));
                self.seen = true;
                self.cur = Some((b.clone(), i));
                return Ok(());
            }
            self.cur = None;
            return Ok(());
        }
        // In reverse, each key's versions come oldest first: the one is the
        // last at or below `at` before the key changes.
        let mut found: Option<(Arc<Block>, usize)> = None;
        loop {
            let i = match self.peeked.take() {
                Some(i) => Some(i),
                None => self.step()?,
            };
            let Some(i) = i else {
                break;
            };
            let b = self.block.as_ref().expect("a block is scanned");
            if let Some((fb, fi)) = &found
                && fb.key(*fi) != b.key(i)
            {
                self.peeked = Some(i);
                break;
            }
            if b.ts(i) <= at {
                found = Some((b.clone(), i));
            }
        }
        self.cur = found;
        Ok(())
    }

    /// The block being scanned.
    fn scanned(&self) -> Arc<Block> {
        self.block.clone().expect("a block is scanned")
    }

    /// The next entry in visiting order, of the block being scanned.
    fn step(&mut self) -> Result<Option<usize>> {
        loop {
            let i = if self.reverse {
                self.rest.next_back()
            } else {
                self.rest.next()
            };
            if let Some(i) = i {
                return Ok(Some(i));
            }
            self.block = None;
            let Some(b) = self.next else {
                return Ok(None);
            };
            // Stop once a whole block lies outside the bounds.
            let first = &self.run.index[b].0;
            if !self.reverse && !before_hi(first, &self.hi) {
                self.next = None;
                return Ok(None);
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

/// An entry as stored in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Raw<'a> {
    Put(&'a [u8]),
    Delete,
    /// A pointer to the value in a blob file.
    Blob(&'a [u8]),
}

pub fn blob_name(prefix: &str, num: u64) -> String {
    format!("{prefix}-{num:016x}.blob")
}

// Invariant for the slicing of blob pointers below: `Block::parse` accepts
// a blob entry only with a value of exactly `BLOB_POINTER` bytes, and the
// engine builds pointers only with `BlobWriter::add`.

/// The blob file number a pointer refers to, and the value's length.
pub fn blob_target(ptr: &[u8]) -> (u64, u64) {
    let num = u64::from_le_bytes(ptr[0..8].try_into().expect("8 bytes"));
    let len = u32::from_le_bytes(ptr[16..20].try_into().expect("4 bytes"));
    (num, len as u64)
}

/// Read the value `ptr` points to in `file` into `out`, checking it.
pub fn read_blob(file: &VfsFile, ptr: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let (num, len) = blob_target(ptr);
    let off = u64::from_le_bytes(ptr[8..16].try_into().expect("8 bytes"));
    let crc = u32::from_le_bytes(ptr[20..24].try_into().expect("4 bytes"));
    out.clear();
    out.resize(len as usize, 0);
    file.read(off, out).map_err(se)?;
    if crc32c(out) != crc {
        return Err(Error::Corruption(format!(
            "blob file {num:016x}: bad value at {off}"
        )));
    }
    Ok(())
}

/// A blob file a run points into: how many of its bytes the run's values
/// take, and the file, held open so that readers of an older version can
/// still read it after it is removed.
#[derive(Clone)]
pub struct BlobRef {
    pub num: u64,
    pub bytes: u64,
    pub file: Option<VfsFile>,
}

/// Blob files a scan's cursor keeps the last value read from: after random
/// writes, a run's neighbouring keys have their values in about one file
/// per flush.
const NEAR: usize = 32;

/// Bytes a scan reads from a value on: about the values one file holds
/// for a short scan's keys (E-0172).
const SCAN_SPAN: u64 = 8 << 10;

/// A blob value, in the span or cached value that holds it.
/// How a blob value is read: for a point read, or for a scan in the
/// given direction.
#[derive(Clone, Copy, Debug)]
pub enum BlobRead {
    Point,
    Scan { reverse: bool },
}

pub struct BlobValue {
    block: Arc<Block>,
    num: u64,
    start: u64,
    at: usize,
    len: usize,
}

impl BlobValue {
    pub fn data(&self) -> &[u8] {
        &self.block.data[self.at..self.at + self.len]
    }
}

/// A blob file starts with this magic and its format; values follow,
/// each found only through a pointer, which carries its checksum.
const BLOB_MAGIC: u64 = 0x7a65_7461_424c_4f42; // "zetaBLOB"
const BLOB_FORMAT: u32 = 1;
const BLOB_HEADER: usize = 12;

/// Appends values to a new blob file, returning a pointer for each.
pub struct BlobWriter {
    file: VfsFile,
    num: u64,
    off: u64,
    buf: Vec<u8>,
    /// Bytes written since the last sync: synced every `SYNC_EVERY`, as
    /// runs are, so no burst of dirty pages builds up (E-0049).
    unsynced: u64,
}

impl BlobWriter {
    pub fn new(file: VfsFile, num: u64) -> Result<BlobWriter> {
        file.advise_random().map_err(se)?;
        file.set_len(0).map_err(se)?;
        let mut buf = Vec::with_capacity(WRITE_CHUNK + BLOCK);
        buf.extend_from_slice(&BLOB_MAGIC.to_le_bytes());
        buf.extend_from_slice(&BLOB_FORMAT.to_le_bytes());
        assert_eq!(buf.len(), BLOB_HEADER);
        Ok(BlobWriter {
            file,
            num,
            off: 0,
            buf,
            unsynced: 0,
        })
    }

    pub fn add(&mut self, value: &[u8]) -> Result<[u8; BLOB_POINTER]> {
        let at = self.off + self.buf.len() as u64;
        self.buf.extend_from_slice(value);
        let mut p = [0u8; BLOB_POINTER];
        p[0..8].copy_from_slice(&self.num.to_le_bytes());
        p[8..16].copy_from_slice(&at.to_le_bytes());
        p[16..20].copy_from_slice(&(value.len() as u32).to_le_bytes());
        p[20..24].copy_from_slice(&crc32c(value).to_le_bytes());
        if self.buf.len() >= WRITE_CHUNK {
            self.file.write(self.off, &self.buf).map_err(se)?;
            self.off += self.buf.len() as u64;
            self.unsynced += self.buf.len() as u64;
            self.buf.clear();
            if self.unsynced >= SYNC_EVERY {
                self.file.sync_data().map_err(se)?;
                self.unsynced = 0;
            }
        }
        Ok(p)
    }

    /// Write what is left and sync: the runs pointing here are installed
    /// only after this.
    pub fn finish(mut self) -> Result<u64> {
        if !self.buf.is_empty() {
            self.file.write(self.off, &self.buf).map_err(se)?;
            self.off += self.buf.len() as u64;
        }
        self.file.sync_data().map_err(se)?;
        Ok(self.off - BLOB_HEADER as u64)
    }
}

fn index_partition(
    index: &[(Vec<u8>, u64, u32)],
    skip: usize,
    heads: &[u128],
    key: &[u8],
    or_equal: bool,
) -> usize {
    let below = |o: Order| o == Order::Less || (or_equal && o == Order::Equal);
    let Some((first, _, _)) = index.first() else {
        return 0;
    };
    if key.get(..skip) != Some(&first[..skip]) {
        return index.partition_point(|(f, _, _)| below(f.as_slice().cmp(key)));
    }
    let rest = &key[skip..];
    let h = head(rest);
    let (mut lo, mut hi) = (0, index.len());
    while lo < hi {
        let mid = (lo + hi) / 2;
        let o = heads[mid]
            .cmp(&h)
            .then_with(|| index[mid].0[skip..].cmp(rest));
        if below(o) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// The length of the prefix every first key in the index shares.
fn index_skip(index: &[(Vec<u8>, u64, u32)]) -> usize {
    let (Some((a, _, _)), Some((b, _, _))) = (index.first(), index.last()) else {
        return 0;
    };
    // The keys are sorted, so the first and last share the least.
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// The 16 bytes after the shared prefix of each first key, big-endian
/// and padded with zeros. Heads that differ order their keys as the
/// bytes do: they differ at a byte both keys have, or where one key has
/// ended (a padding zero) and the other has a non-zero byte after an
/// equal prefix. Equal heads leave it to the whole keys.
fn index_heads(index: &[(Vec<u8>, u64, u32)]) -> Vec<u128> {
    let skip = index_skip(index);
    index.iter().map(|(k, _, _)| head(&k[skip..])).collect()
}

/// A bloom filter over key hashes. All bits of a key are in one line of the
/// CPU's caches, so to ask for a key waits for memory once.
struct Bloom(Vec<Line>);

#[derive(Clone, Copy)]
#[repr(align(64))]
struct Line([u64; LINE / 8]);

impl Line {
    /// Whether it has all bits of a key. It looks at all of them: to guess
    /// which one is missing costs more.
    fn has(&self, h: u64) -> bool {
        bits(h).fold(1, |all, (w, b)| all & (self.0[w] >> b)) == 1
    }
}

impl Bloom {
    fn build(hashes: &[u64]) -> Bloom {
        let lines = (hashes.len() * BLOOM_BITS_PER_KEY).div_ceil(8 * LINE);
        let mut all = Bloom(vec![Line([0; LINE / 8]); lines.max(1)]);
        for &h in hashes {
            let i = all.line(h);
            for (w, b) in bits(h) {
                all.0[i].0[w] |= 1 << b;
            }
        }
        all
    }

    fn read(from: &[u8]) -> Bloom {
        let line = |b: &[u8; LINE]| {
            let mut l = Line([0; LINE / 8]);
            for (w, b) in l.0.iter_mut().zip(b.as_chunks().0) {
                *w = u64::from_le_bytes(*b);
            }
            l
        };
        Bloom(from.as_chunks().0.iter().map(line).collect())
    }

    fn write(&self, to: &mut Vec<u8>) {
        let words = self.0.iter().flat_map(|l| l.0);
        to.extend(words.flat_map(u64::to_le_bytes));
    }

    fn line(&self, h: u64) -> usize {
        ((u128::from(h) * self.0.len() as u128) >> 64) as usize
    }

    fn may_contain(&self, h: u64) -> bool {
        self.0[self.line(h)].has(h)
    }
}

/// The bits of a key in its line, as the word and the bit in it. The line
/// comes from the high bits of the hash, so these are of another one.
fn bits(h: u64) -> impl Iterator<Item = (usize, u32)> {
    let h = h.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 1;
    (0..BLOOM_K).map(move |i| {
        let at = (h >> (9 * i)) as usize % (8 * LINE);
        (at / 64, at as u32 % 64)
    })
}

/// A key's hash, by an algorithm that is fixed for good (XXH3), as the filters
/// in files depend on it.
pub fn hash(key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cached(n: usize) -> Arc<Block> {
        Arc::new(Block::parse(block(&[(PUT, &[0; 8], &vec![0; n])]), 0).unwrap())
    }

    /// It has every key it was made of, also once it was written and read,
    /// and few others.
    #[test]
    fn a_filter_knows_its_keys_and_few_others() {
        let hashes = |from: u64, n: u64| -> Vec<u64> {
            (from..from + n).map(|i| hash(&i.to_be_bytes())).collect()
        };
        for n in [0, 1, 50, 100_000] {
            let mine = hashes(0, n);
            let mut stored = Vec::new();
            Bloom::build(&mine).write(&mut stored);
            assert!(stored.len().is_multiple_of(LINE) && !stored.is_empty());
            let filter = Bloom::read(&stored);
            assert!(mine.iter().all(|h| filter.may_contain(*h)));
            let others = hashes(1 << 40, 100_000);
            let wrong = others.iter().filter(|h| filter.may_contain(**h)).count();
            assert!(wrong < 2_000, "{wrong} of 100,000, with {n} keys");
        }
    }

    // spec: R-DATA-5, R-DATA-6 (keys order as their bytes); E-0171: the
    // head search finds what a search of whole keys finds.
    #[test]
    fn index_heads_search_as_whole_keys() {
        let mut rng = 7u64;
        let mut next = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for case in 0..200 {
            let prefix: Vec<u8> = (0..case % 5).map(|_| next() as u8 % 3).collect();
            let key = |next: &mut dyn FnMut() -> u64| {
                let mut k = prefix.clone();
                k.extend((0..next() % 24).map(|_| next() as u8 % 4));
                k
            };
            let mut firsts: Vec<Vec<u8>> = (0..1 + next() % 40).map(|_| key(&mut next)).collect();
            firsts.sort();
            firsts.dedup();
            let index: Vec<_> = firsts.into_iter().map(|k| (k, 0u64, 0u32)).collect();
            let (skip, heads) = (index_skip(&index), index_heads(&index));
            for _ in 0..50 {
                let mut probe = key(&mut next);
                if next() % 4 == 0 {
                    probe = (0..next() % 6).map(|_| next() as u8 % 3).collect();
                }
                for or_equal in [false, true] {
                    let want = index.partition_point(|(f, _, _)| {
                        f.as_slice() < probe.as_slice() || (or_equal && f == &probe)
                    });
                    let got = index_partition(&index, skip, &heads, &probe, or_equal);
                    assert_eq!(got, want, "case {case}: {probe:?} or_equal {or_equal}");
                }
            }
        }
    }

    // spec: R-DATA-5, R-DATA-6 (keys order as their bytes); E-0173: a
    // block's head search finds what a search of whole keys finds, with
    // duplicate keys (a key's versions) and keys outside the prefix.
    #[test]
    fn block_heads_search_as_whole_keys() {
        let mut rng = 11u64;
        let mut next = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for case in 0..300 {
            let prefix: Vec<u8> = (0..case % 6).map(|_| next() as u8 % 3).collect();
            let key = |next: &mut dyn FnMut() -> u64| {
                let mut k = prefix.clone();
                k.extend((0..next() % 14).map(|_| next() as u8 % 4));
                k
            };
            let mut keys: Vec<Vec<u8>> = (0..1 + next() % 40).map(|_| key(&mut next)).collect();
            keys.sort();
            let entries: Vec<(u8, &[u8], &[u8])> = keys
                .iter()
                .map(|k| (PUT, k.as_slice(), &[1u8][..]))
                .collect();
            let b = Block::parse(block(&entries), 0).unwrap();
            for _ in 0..50 {
                let mut probe = key(&mut next);
                if next() % 4 == 0 {
                    probe = (0..next() % 7).map(|_| next() as u8 % 3).collect();
                }
                for or_equal in [false, true] {
                    let want = keys.partition_point(|k| {
                        k.as_slice() < probe.as_slice() || (or_equal && k == &probe)
                    });
                    assert_eq!(
                        b.seek(&probe, or_equal),
                        want,
                        "case {case}: {probe:?} or_equal {or_equal}"
                    );
                }
            }
        }
    }

    // spec: R-STOR-1, R-STOR-2; E-0176: every block starts on a page, the
    // padding between blocks is skipped, and every entry reads back, with
    // entries larger than a block and runs reopened from their file.
    #[test]
    fn blocks_start_on_pages() {
        use crate::vfs::Vfs;
        let vfs = crate::vfs::SimVfs::new();
        let file = vfs.open("r").unwrap();
        let mut w = RunWriter::new(file.clone(), 1).unwrap();
        let mut rng = 3u64;
        let mut entries = Vec::new();
        for i in 0..3000u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let len = if rng.is_multiple_of(50) {
                5000 + rng as usize % 4000
            } else {
                rng as usize % 300
            };
            let (k, v) = (i.to_be_bytes().to_vec(), vec![i as u8; len]);
            w.add(&k, 1, Some(&v)).unwrap();
            entries.push((k, v));
        }
        let cache = BlockCache::new(1 << 20);
        let written = w.finish(cache.clone()).unwrap();
        let run = Run::open(file.clone(), 1, BlockCache::new(1 << 20)).unwrap();
        assert_eq!(run.index.len(), written.index.len());
        assert!(run.index.len() > 100);
        for (_, off, len) in &run.index {
            assert!(off.is_multiple_of(ALIGN), "block at {off}");
            assert!(*len as usize <= BLOCK || *len as usize > 5000);
        }
        for (k, v) in &entries {
            let got = run
                .get_with(k, hash(k), u64::MAX, &mut |_, v| v.map(<[u8]>::to_vec))
                .unwrap();
            assert_eq!(got, Some(Some(v.clone())), "key {k:?}");
        }
        let mut c = RunCursor::new(&run, Bound::Unbounded, Bound::Unbounded, false, None);
        c.advance().unwrap();
        let mut n = 0;
        while let Some(k) = c.key() {
            assert_eq!(k, entries[n].0.as_slice());
            n += 1;
            c.advance().unwrap();
        }
        assert_eq!(n, entries.len());
        let mut c = RunCursor::new(&run, Bound::Unbounded, Bound::Unbounded, true, None);
        c.advance().unwrap();
        while let Some(k) = c.key() {
            n -= 1;
            assert_eq!(k, entries[n].0.as_slice());
            c.advance().unwrap();
        }
        assert_eq!(n, 0);
        // A byte of padding changed goes unread; a byte of a block is
        // caught by its CRC.
        let (_, off, len) = run.index[0];
        let pad = off + u64::from(len);
        assert!(run.index[1].1 > pad, "the first block is padded");
        file.write(pad, &[7]).unwrap();
        let reopened = Run::open(file.clone(), 1, BlockCache::new(1 << 20)).unwrap();
        let k = &entries[0].0;
        let read = |r: &Run| r.get_with(k, hash(k), u64::MAX, &mut |_, v| v.map(<[u8]>::to_vec));
        assert!(read(&reopened).is_ok());
        file.write(off + 5, &[7]).unwrap();
        let reopened = Run::open(file, 1, BlockCache::new(1 << 20)).unwrap();
        assert!(matches!(read(&reopened), Err(Error::Corruption(_))));
    }

    // spec: R-STOR-1, R-STOR-2; E-0176: the index check accepts blocks
    // laid end to end (runs written before E-0176) and padded to pages,
    // and rejects overlaps, gaps of a page or more, and short blocks.
    #[test]
    fn block_index_checks_order_and_padding() {
        let ix = |b: &[(u64, u32)]| {
            b.iter()
                .map(|&(o, l)| (Vec::new(), o, l))
                .collect::<Vec<_>>()
        };
        assert!(blocks_in_order(&ix(&[(0, 4000), (4000, 3000)]), 7000));
        assert!(blocks_in_order(&ix(&[(0, 4000), (4096, 3000)]), 8192));
        assert!(blocks_in_order(&ix(&[(0, 9000), (12288, 100)]), 16384));
        assert!(blocks_in_order(&ix(&[]), 0));
        assert!(
            !blocks_in_order(&ix(&[(0, 4000), (3999, 3000)]), 8192),
            "overlap"
        );
        assert!(
            !blocks_in_order(&ix(&[(0, 4000), (8096, 3000)]), 12288),
            "gap"
        );
        assert!(
            !blocks_in_order(&ix(&[(0, 4000), (4096, 3000)]), 7095),
            "index inside"
        );
        assert!(
            !blocks_in_order(&ix(&[(0, 4000), (4096, 3000)]), 11192),
            "index far"
        );
        assert!(!blocks_in_order(&ix(&[(0, 3)]), 4096), "short");
        assert!(
            !blocks_in_order(&ix(&[(4096, 100)]), 8192),
            "first not at 0"
        );
    }

    // spec: R-STOR-1 (only verified blocks are cached); E-0168, E-0175
    #[test]
    fn block_cache_shards_and_limits() {
        for (bytes, shards) in [
            (0, 1),
            (1 << 20, 1),
            (4 << 20, 1),
            (64 << 20, 16),
            (1 << 30, 128),
        ] {
            let c = BlockCache::new(bytes);
            assert_eq!(c.shards.len(), shards, "{bytes} bytes");
            assert!(c.shard_bytes * c.shards.len() <= bytes);
        }
        // A block too large for the cache is not cached, and what it holds
        // stays.
        let c = BlockCache::new(8 << 10);
        c.insert(1, 0, cached(100));
        c.insert(1, 4096, cached(9000));
        assert!(c.get(1, 0, true).is_some() && c.get(1, 4096, true).is_none());
        // Past its size it evicts the oldest blocks first.
        let c = BlockCache::new(64 << 10);
        for off in 0..40 {
            c.insert(1, off << 12, cached(4000));
        }
        assert!(c.get(1, 0, true).is_none() && c.get(1, 39 << 12, true).is_some());
        // In a full cache values take at most their share, and blocks keep
        // the rest.
        let held = |c: &BlockCache| {
            let s = c.shard(0, 0);
            assert!(s.bytes <= c.shard_bytes);
            assert_eq!(s.map.len(), s.order.len() + s.values.len());
            (s.order.len(), s.values.len())
        };
        for off in 0..40 {
            c.insert_value(2, off << 12, cached(1000));
        }
        let (blocks, values) = held(&c);
        assert!(blocks * 4000 >= c.shard_bytes * 3 / 4);
        // Beyond their share only in what the last block evicted left free.
        assert!(values > 0 && values * 1000 <= c.shard_bytes / VALUE_SHARE + 4096);
        assert!(c.value(2, 39 << 12, 1000).is_ok());
        assert!(matches!(c.value(2, 0, 4096), Err(false)));
        // While there is room they may fill it. The
        // blocks that come later take it back, down to the values' share.
        let c = BlockCache::new(64 << 10);
        for off in 0..50 {
            assert!(matches!(c.value(2, off << 12, 1000), Err(true)));
            c.insert_value(2, off << 12, cached(1000));
        }
        assert_eq!(held(&c), (0, 50));
        for off in 0..40 {
            c.insert(1, off << 12, cached(4000));
        }
        let (blocks, values) = held(&c);
        assert!(blocks * 4000 >= c.shard_bytes * 3 / 4);
        assert!(values > 0 && values * 1000 <= c.shard_bytes / VALUE_SHARE);
        assert!(c.get(2, 49 << 12, true).is_some() && c.get(2, 0, true).is_none());
        // A value is admitted on its second miss, not its first.
        assert!(!c.second_miss(3, 512));
        assert!(c.second_miss(3, 512));
        assert!(!c.second_miss(3, 1024));
    }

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
        assert_eq!((b.key(0), b.raw(0)), (&b"a"[..], Raw::Put(b"1")));
        assert_eq!((b.key(1), b.raw(1)), (&b"b"[..], Raw::Delete));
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
