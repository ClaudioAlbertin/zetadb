//! Runs: immutable sorted files of key → value-or-tombstone.
//!
//! ```text
//! block*  index  bloom  footer
//!
//! block  := entries:u16 prefix_len:u16 width:u8 wide:u8 0:u16 base:u64
//!           head:u32*      of each key, the 4 bytes after the prefix
//!           end:u16*       where each entry's body ends, from the first on
//!           rest_len:u16*  of each key, with the entry's kind in the top 2
//!                          bits
//!           ts*            width bytes each: the version's commit timestamp
//!                          (MVCC, R-STOR-4) from base on
//!           prefix         what all keys of the block begin with
//!           body*          the rest of the key, then the value
//!           crc32c(all before):u32 zeros
//!           A search uses the arrays as they lie in the file. `end` and
//!           `rest_len` are u32 if `wide`: if keys and values are too large for u16.
//!           zeros: up to the next multiple of 4096 bytes in the file
//!           (E-0176), so each block starts on a page
//! kind   := 0 put, 1 delete (no value), 3 blob: the value, or all but its
//!           start, is in a blob file; value: that start, then a pointer, blob
//!           file number:u64 offset:u64 length:u32 crc32c:u32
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

use std::borrow::Cow;
use std::cmp::Ordering as Order;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use super::memtable::head;

use crate::crc::crc32c;
use crate::error::{Error, Result};
use crate::map::Map;
use crate::vfs::VfsFile;

const MAGIC: u64 = 0x7a65_7461_5255_4e31; // "zetaRUN1"
/// Format 3 has the lines of the bloom filter, format 4 blocks that are used as
/// they lie in the file, format 5 the start of a value beside its pointer. Older
/// ones are refused.
const FORMAT: u32 = 5;
const FOOTER: usize = 56;
const PUT: u8 = 0;
const DELETE: u8 = 1;
const BLOB: u8 = 3;
/// A blob pointer's length.
pub const BLOB_POINTER: usize = 24;
/// About how long the shortest values cached are, to size what remembers those
/// missed.
const SHORT_VALUE: usize = 512;
/// Bytes of a block before its arrays.
const BLOCK_HEADER: usize = 16;
/// Target block size. Small blocks keep point reads cheap.
const BLOCK: usize = 4096;
/// Blocks start at multiples of this, the page size of Linux and of most
/// SSDs, padded with zeros in between (E-0176).
const ALIGN: u64 = 4096;

/// Whether a run's blocks lie before its index, in order, within the file,
/// each after its predecessor or its padding. The padding is in no CRC, and no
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
/// Most blocks a cursor reads ahead in one read, and most bytes, as a large value
/// has a block of its own.
/// It starts at one block and doubles while the cursor keeps going, as
/// RocksDB's iterators do: short scans read little, long ones read in
/// large sequential chunks (E-0054).
const MAX_READAHEAD: usize = 64;
const MAX_READAHEAD_BYTES: u64 = 256 << 10;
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
    block: OpenBlock,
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
            block: OpenBlock::default(),
            index: Vec::new(),
            hashes: Vec::new(),
            last: Vec::new(),
            last_ts: 0,
            refs: BTreeMap::new(),
        })
    }

    /// Bytes of the run so far, without its index and filter.
    pub fn bytes(&self) -> u64 {
        self.off + self.block.size() as u64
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
            Raw::Blob(v) => {
                let (num, len) = blob_target(split_blob(v).1);
                *self.refs.entry(num).or_default() += len;
                (BLOB, Some(v))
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
        let value = value.unwrap_or_default();
        if !self.block.takes(key, ts, value) {
            self.finish_block()?;
        }
        self.last.clear();
        self.last.extend_from_slice(key);
        self.last_ts = ts;
        self.block.add(kind, key, ts, value);
        self.hashes.push(hash(key));
        Ok(())
    }

    fn finish_block(&mut self) -> Result<()> {
        if self.block.entries.is_empty() {
            return Ok(());
        }
        let start = self.out.len();
        self.block.write(&mut self.out);
        let crc = crc32c(&self.out[start..]);
        self.out.extend_from_slice(&crc.to_le_bytes());
        let len = self.out.len() - start;
        self.index
            .push((self.block.first.clone(), self.off, len as u32));
        assert_eq!(len, self.block.size(), "blocks have the size foreseen");
        self.block.clear();
        // Zeros to the next page, so every block starts on one and a
        // block read is one page read, never two (E-0176).
        let pad = (ALIGN - (self.off + len as u64) % ALIGN) % ALIGN;
        self.out.resize(self.out.len() + pad as usize, 0);
        self.off += len as u64 + pad;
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
            open: OpenFile::new(self.num, self.file, cache),
            first: self
                .index
                .first()
                .map(|(k, _, _)| k.clone())
                .unwrap_or_default(),
            skip: index_skip(&self.index),
            heads: index_heads(&self.index),
            index: self.index,
            bloom,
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

/// A file of the engine, a run or a blob file, held open so that readers of an
/// older version can still read it after it is removed. What the cache holds of
/// it goes with the last of them, as nothing can ask for it any more, and it
/// would keep out what is read or take memory for nothing (E-0342).
pub(super) struct OpenFile {
    num: u64,
    pub(super) file: VfsFile,
    cache: Arc<BlockCache>,
}

impl OpenFile {
    pub(super) fn new(num: u64, file: VfsFile, cache: Arc<BlockCache>) -> OpenFile {
        OpenFile { num, file, cache }
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        self.cache.forget(self.num);
    }
}

/// An open run.
pub struct Run {
    pub num: u64,
    open: OpenFile,
    /// (first key, offset, length) of each block.
    index: Vec<(Vec<u8>, u64, u32)>,
    /// The index's search keys, side by side: the length of the prefix
    /// all first keys share, and 16 bytes of each first key after it
    /// (E-0171).
    skip: usize,
    heads: Vec<u128>,
    bloom: Bloom,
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
        let room = match self.open.cache.value(num, off, len as usize) {
            Ok(v) => return Ok(at(v, off)),
            Err(room) => room,
        };
        let b = self.blob_ref(num)?;
        let file = &b.file.as_ref().expect("checked by blob_ref").file;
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
            let block = Arc::new(Block::of_values(r));
            return checked(at(block, from));
        }
        let mut v = Vec::new();
        read_blob(file, ptr, &mut v)?;
        let block = Arc::new(Block::of_values(v));
        if room || self.open.cache.second_miss(num, off) {
            self.open.cache.insert_value(num, off, block.clone());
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
            open: OpenFile::new(num, file, cache),
            first: index.first().map(|(k, _, _)| k.clone()).unwrap_or_default(),
            skip: index_skip(&index),
            heads: index_heads(&index),
            index,
            bloom,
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
            b.key_to(n, &mut run.last);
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
        if let Some(b) = self.open.cache.get(self.num, *off, true) {
            return Ok(b);
        }
        let mut buf = vec![0u8; *len as usize];
        self.open.file.read(*off, &mut buf).map_err(se)?;
        let b = Arc::new(Block::parse(buf, self.num)?);
        self.open.cache.insert(self.num, *off, b.clone());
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
        self.open.file.read(start, &mut buf).map_err(se)?;
        if n == 1 {
            // A point read's block: parsed where it was read, uncopied.
            let b = Arc::new(Block::parse(buf, self.num)?);
            if fill_cache {
                self.open.cache.insert(self.num, start, b.clone());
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
                self.open.cache.insert(self.num, *off, b.clone());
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
        f: &mut impl FnMut(u64, Option<Found<'_>>) -> R,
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
            if !block.key_is(i, key) {
                return Ok(None);
            }
            if block.ts(i) <= ts {
                break;
            }
            i += 1;
        }
        let t = block.ts(i);
        Ok(Some(match block.raw(i) {
            Raw::Put(v) => f(t, Some(Found::Whole(v))),
            Raw::Delete => f(t, None),
            Raw::Blob(v) => {
                let (start, ptr) = split_blob(v);
                f(t, Some(Found::Split(start, ptr, self)))
            }
        }))
    }
}

/// The entries of the block being written.
#[derive(Default)]
struct OpenBlock {
    first: Vec<u8>,
    /// Kind, key length, value length and timestamp of each.
    entries: Vec<(u8, usize, usize, u64)>,
    /// Their keys and values, one after another.
    bytes: Vec<u8>,
    shape: Shape,
}

/// What the size of a block follows from.
#[derive(Clone, Copy, Default)]
struct Shape {
    n: usize,
    /// The length of what all keys begin with.
    prefix: usize,
    /// Bytes of all keys and values.
    bytes: usize,
    longest_key: usize,
    ts: (u64, u64),
}

impl Shape {
    /// Whether two bytes are too few for an entry's place and key length.
    fn wide(&self) -> bool {
        self.bytes > usize::from(u16::MAX) || self.longest_key >= 1 << 14
    }

    /// Bytes of each timestamp.
    fn width(&self) -> usize {
        let most = self.ts.1 - self.ts.0;
        (u64::BITS - most.leading_zeros()).div_ceil(8) as usize
    }

    fn size(&self) -> usize {
        let place = if self.wide() { 8 } else { 4 };
        let shared = self.prefix * (self.n - 1);
        BLOCK_HEADER + self.n * (4 + place + self.width()) + self.bytes - shared + 4
    }
}

impl OpenBlock {
    fn with(&self, key: &[u8], ts: u64, value: &[u8]) -> Shape {
        let s = self.shape;
        let bytes = s.bytes + key.len() + value.len();
        if s.n == 0 {
            return Shape {
                n: 1,
                prefix: key.len().min(usize::from(u16::MAX)),
                bytes,
                longest_key: key.len(),
                ts: (ts, ts),
            };
        }
        Shape {
            n: s.n + 1,
            prefix: common(&self.first[..s.prefix], key),
            bytes,
            longest_key: s.longest_key.max(key.len()),
            ts: (s.ts.0.min(ts), s.ts.1.max(ts)),
        }
    }

    /// Whether this one still fits, or there is none yet.
    fn takes(&self, key: &[u8], ts: u64, value: &[u8]) -> bool {
        self.entries.is_empty() || self.with(key, ts, value).size() <= BLOCK
    }

    fn add(&mut self, kind: u8, key: &[u8], ts: u64, value: &[u8]) {
        self.shape = self.with(key, ts, value);
        if self.entries.is_empty() {
            self.first.clear();
            self.first.extend_from_slice(key);
        }
        self.entries.push((kind, key.len(), value.len(), ts));
        self.bytes.extend_from_slice(key);
        self.bytes.extend_from_slice(value);
    }

    /// Bytes it takes in the file.
    fn size(&self) -> usize {
        match self.entries.is_empty() {
            true => 0,
            false => self.shape.size(),
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes.clear();
        self.shape = Shape::default();
    }

    /// All but the checksum.
    fn write(&self, out: &mut Vec<u8>) {
        let s = self.shape;
        let (wide, width, base) = (s.wide(), s.width(), s.ts.0);
        // Invariant: a block of several entries fits [`BLOCK`], and so does
        // their number. `with` bounds the prefix.
        let short = |n: usize| u16::try_from(n).expect("a small block").to_le_bytes();
        out.extend_from_slice(&short(s.n));
        out.extend_from_slice(&short(s.prefix));
        out.extend_from_slice(&[width as u8, u8::from(wide), 0, 0]);
        out.extend_from_slice(&base.to_le_bytes());
        let mut at = 0;
        for (_, kl, vl, _) in &self.entries {
            let head = block_head(&self.bytes[at..at + kl], s.prefix);
            out.extend_from_slice(&head.to_le_bytes());
            at += kl + vl;
        }
        let mut place = |n: usize, kind: u8| match wide {
            true => out.extend_from_slice(&(n as u32 | u32::from(kind) << 30).to_le_bytes()),
            false => out.extend_from_slice(&(n as u16 | u16::from(kind) << 14).to_le_bytes()),
        };
        let mut end = 0;
        for (_, kl, vl, _) in &self.entries {
            end += kl - s.prefix + vl;
            place(end, 0);
        }
        for (kind, kl, _, _) in &self.entries {
            place(kl - s.prefix, *kind);
        }
        for (.., ts) in &self.entries {
            out.extend_from_slice(&(ts - base).to_le_bytes()[..width]);
        }
        out.extend_from_slice(&self.first[..s.prefix]);
        let mut at = 0;
        for (_, kl, vl, _) in &self.entries {
            out.extend_from_slice(&self.bytes[at + s.prefix..at + kl + vl]);
            at += kl + vl;
        }
    }
}

/// How many bytes both begin with.
fn common(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// One block's entries, checksum-verified, used as they lie in the file.
///
/// A search compares the heads, integers side by side, and reads the keys'
/// bytes only on a tie, as in the index (E-0171).
pub struct Block {
    data: Vec<u8>,
    /// Entries; 0 for blob values.
    n: usize,
    /// Where the arrays after the heads, the prefix and the bodies start.
    ends: usize,
    lens: usize,
    times: usize,
    prefix: usize,
    bodies: usize,
    wide: bool,
    width: usize,
    base: u64,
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
    /// One that holds values of a blob file and no entries.
    fn of_values(data: Vec<u8>) -> Block {
        Block {
            data,
            n: 0,
            ends: 0,
            lens: 0,
            times: 0,
            prefix: 0,
            bodies: 0,
            wide: false,
            width: 0,
            base: 0,
        }
    }

    fn parse(mut buf: Vec<u8>, num: u64) -> Result<Block> {
        let bad = || corrupt("bad block", num);
        let body_len = buf.len().checked_sub(4).ok_or_else(bad)?;
        let crc = u32::from_le_bytes(buf[body_len..].try_into().expect("4 bytes"));
        buf.truncate(body_len);
        if crc32c(&buf) != crc || body_len < BLOCK_HEADER {
            return Err(bad());
        }
        let short = |at: usize| usize::from(u16::from_le_bytes([buf[at], buf[at + 1]]));
        let (n, prefix_len) = (short(0), short(2));
        let (width, wide) = (usize::from(buf[4]), buf[5] != 0);
        let base = u64::from_le_bytes(buf[8..16].try_into().expect("8 bytes"));
        let place = if wide { 4 } else { 2 };
        let ends = BLOCK_HEADER + 4 * n;
        let lens = ends + place * n;
        let times = lens + place * n;
        let prefix = times + width * n;
        let bodies = prefix + prefix_len;
        if n == 0 || width > 8 || bodies > buf.len() {
            return Err(bad());
        }
        let block = Block {
            data: buf,
            n,
            ends,
            lens,
            times,
            prefix,
            bodies,
            wide,
            width,
            base,
        };
        // Validate the layout once, so the accessors can index freely.
        let mut start = 0;
        for i in 0..n {
            let end = block.end(i);
            let (rest, kind) = block.rest_len(i);
            let len = end.checked_sub(start).and_then(|l| l.checked_sub(rest));
            match (kind, len) {
                (PUT, Some(_)) | (DELETE, Some(0)) | (BLOB, Some(BLOB_POINTER..)) => {}
                _ => return Err(bad()),
            }
            start = end;
        }
        if start != block.data.len() - bodies {
            return Err(bad());
        }
        Ok(block)
    }

    fn head(&self, i: usize) -> u32 {
        let at = BLOCK_HEADER + 4 * i;
        u32::from_le_bytes(self.data[at..at + 4].try_into().expect("4 bytes"))
    }

    /// Entry `i` of the array of places at `at`.
    fn place(&self, at: usize, i: usize) -> u32 {
        if self.wide {
            let at = at + 4 * i;
            u32::from_le_bytes(self.data[at..at + 4].try_into().expect("4 bytes"))
        } else {
            let at = at + 2 * i;
            u16::from_le_bytes(self.data[at..at + 2].try_into().expect("2 bytes")).into()
        }
    }

    fn end(&self, i: usize) -> usize {
        self.place(self.ends, i) as usize
    }

    /// The length of the key after the prefix, and the entry's kind.
    fn rest_len(&self, i: usize) -> (usize, u8) {
        let bits = if self.wide { 30 } else { 14 };
        let x = self.place(self.lens, i);
        ((x & ((1 << bits) - 1)) as usize, (x >> bits) as u8)
    }

    /// The key after the prefix, the value and the kind. `parse` validated
    /// every entry, so the slicing cannot fail.
    fn body(&self, i: usize) -> (&[u8], &[u8], u8) {
        let start = i.checked_sub(1).map_or(0, |b| self.end(b));
        let (rest, kind) = self.rest_len(i);
        let body = &self.data[self.bodies + start..self.bodies + self.end(i)];
        let (k, v) = body.split_at(rest);
        (k, v, kind)
    }

    /// The key after the prefix.
    fn rest(&self, i: usize) -> &[u8] {
        let start = i.checked_sub(1).map_or(0, |b| self.end(b));
        let at = self.bodies + start;
        &self.data[at..at + self.rest_len(i).0]
    }

    fn prefix(&self) -> &[u8] {
        &self.data[self.prefix..self.bodies]
    }

    /// The first entry whose key is not below `key` (or, with `or_equal`,
    /// above it).
    fn seek(&self, key: &[u8], or_equal: bool) -> usize {
        let prefix = self.prefix();
        match prefix.cmp(key.get(..prefix.len()).unwrap_or(key)) {
            Order::Less => return self.n,
            Order::Greater => return 0,
            Order::Equal => {}
        }
        let below = |o: Order| o == Order::Less || (or_equal && o == Order::Equal);
        let rest = &key[prefix.len()..];
        let h = block_head(rest, 0);
        let (mut lo, mut hi) = (0, self.n);
        while lo < hi {
            let mid = (lo + hi) / 2;
            let o = self.head(mid).cmp(&h);
            if below(o.then_with(|| self.rest(mid).cmp(rest))) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    pub fn len(&self) -> usize {
        self.n
    }

    /// Put the key of an entry into `to`, in place of what is there.
    pub fn key_to(&self, i: usize, to: &mut Vec<u8>) {
        to.clear();
        to.extend_from_slice(self.prefix());
        to.extend_from_slice(self.rest(i));
    }

    /// Whether this is the key of an entry.
    pub fn key_is(&self, i: usize, key: &[u8]) -> bool {
        key.strip_prefix(self.prefix()) == Some(self.rest(i))
    }

    /// The entry's commit timestamp.
    pub fn ts(&self, i: usize) -> u64 {
        let at = self.times + self.width * i;
        let mut b = [0; 8];
        b[..self.width].copy_from_slice(&self.data[at..at + self.width]);
        self.base.wrapping_add(u64::from_le_bytes(b))
    }

    /// The entry as stored.
    pub fn raw(&self, i: usize) -> Raw<'_> {
        match self.body(i) {
            (_, v, PUT) => Raw::Put(v),
            (_, _, DELETE) => Raw::Delete,
            (_, v, _) => Raw::Blob(v),
        }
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
        // With its Arc's counts.
        self.data.len() + size_of::<Block>() + 16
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

/// About what a cached entry takes beside its block: its places in the map
/// and in the queue.
const CACHE_ENTRY_BYTES: usize = 64;

#[derive(Default)]
struct CacheShard {
    /// By file, then by offset, so that a file goes at once
    /// ([`BlockCache::forget`]).
    files: Map<u64, CachedFile>,
    /// Entries of all files.
    entries: usize,
    /// Run blocks, oldest first. May name some of files that are gone.
    order: VecDeque<(u64, u64)>,
    bytes: usize,
    /// Blob values, as `order`, and their bytes, which `bytes` includes.
    values: VecDeque<(u64, u64)>,
    value_bytes: usize,
    hits: u64,
    misses: u64,
}

/// What a shard holds of one file: a run's blocks or a blob file's values.
#[derive(Default)]
struct CachedFile {
    blocks: Map<u64, Arc<Block>>,
    bytes: usize,
    values: bool,
}

impl CacheShard {
    fn find(&self, file: u64, off: u64) -> Option<&Arc<Block>> {
        self.files.get(&file)?.blocks.get(&off)
    }

    /// Add what is not there yet; false if it is.
    fn add(&mut self, file: u64, off: u64, block: Arc<Block>, value: bool) -> bool {
        let size = block.bytes() + CACHE_ENTRY_BYTES;
        let f = self.files.entry(file).or_default();
        f.values = value;
        match f.blocks.entry(off) {
            Entry::Occupied(_) => return false,
            Entry::Vacant(e) => e.insert(block),
        };
        f.bytes += size;
        self.entries += 1;
        self.bytes += size;
        if value {
            self.value_bytes += size;
            self.values.push_back((file, off));
        } else {
            self.order.push_back((file, off));
        }
        true
    }

    /// Remove an entry named by a queue, if its file is still there.
    fn remove(&mut self, file: u64, off: u64) {
        let Some(f) = self.files.get_mut(&file) else {
            return;
        };
        let Some(b) = f.blocks.remove(&off) else {
            return;
        };
        let size = b.bytes() + CACHE_ENTRY_BYTES;
        f.bytes -= size;
        self.entries -= 1;
        self.bytes -= size;
        if f.values {
            self.value_bytes -= size;
        }
        if f.blocks.is_empty() {
            self.files.remove(&file);
        }
    }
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
            seen: (0..(bytes / VALUE_SHARE / SHORT_VALUE * 8 / 64).max(64))
                .map(|_| std::sync::atomic::AtomicU64::new(0))
                .collect(),
            seen_set: std::sync::atomic::AtomicUsize::new(0),
            seen_max: (bytes / VALUE_SHARE / SHORT_VALUE).max(64),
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
        let found = s.find(run, off).cloned();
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
        if block.bytes() + CACHE_ENTRY_BYTES > self.shard_bytes {
            // Too small to hold it.
            return;
        }
        let mut s = self.shard(run, off);
        if s.add(run, off, block, false) {
            self.evict(&mut s);
        }
    }

    /// The blob value at `off` of file `num`, `len` bytes long, or whether
    /// caching it would evict nothing.
    fn value(&self, num: u64, off: u64, len: usize) -> std::result::Result<Arc<Block>, bool> {
        let mut s = self.shard(num, off);
        if let Some(v) = s.find(num, off).cloned() {
            s.hits += 1;
            return Ok(v);
        }
        s.misses += 1;
        Err(s.bytes + len <= self.shard_bytes)
    }

    /// Cache a blob value.
    fn insert_value(&self, num: u64, off: u64, block: Arc<Block>) {
        if block.bytes() + CACHE_ENTRY_BYTES > self.shard_bytes / VALUE_SHARE {
            return;
        }
        let mut s = self.shard(num, off);
        if s.add(num, off, block, true) {
            self.evict(&mut s);
        }
    }

    /// Drop everything of a file that nothing reads any more. Each shard is
    /// locked only to take the file out, whatever it holds of it.
    fn forget(&self, file: u64) {
        for shard in &self.shards {
            // As in `shard`.
            let mut s = shard.lock().expect("cache lock poisoned");
            let Some(f) = s.files.remove(&file) else {
                continue;
            };
            s.entries -= f.blocks.len();
            s.bytes -= f.bytes;
            if f.values {
                s.value_bytes -= f.bytes;
            }
            // A queue still names the entries. While the shard is not full,
            // nothing takes them out, so do it once they are the most of it.
            if s.order.len() + s.values.len() > 2 * s.entries + 64 {
                let CacheShard {
                    files,
                    order,
                    values,
                    ..
                } = &mut *s;
                order.retain(|(n, _)| files.contains_key(n));
                values.retain(|(n, _)| files.contains_key(n));
            }
            drop(s);
            drop(f);
        }
    }

    /// Make a shard fit its size again: the oldest values go while they
    /// take more than their share, then the oldest blocks.
    fn evict(&self, s: &mut CacheShard) {
        while s.bytes > self.shard_bytes {
            let value = s.value_bytes > self.shard_bytes / VALUE_SHARE;
            let queue = if value { &mut s.values } else { &mut s.order };
            // Invariant: a shard over its size holds more blocks than fit
            // beside the values' share, or more values than that share.
            let (file, off) = queue.pop_front().expect("something to evict");
            s.remove(file, off);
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
    /// The key of the entry the cursor is on or was on last (`seen`: there is
    /// one). A reader skips its older versions.
    last: Vec<u8>,
    seen: bool,
    /// In reverse, an entry scanned past.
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
        if let Some(block) = run.open.cache.get(run.num, run.index[b].1, self.fill_cache) {
            return Ok(block);
        }
        // How many blocks the cursor would visit from `b` on, within the
        // bounds and the readahead.
        let mut n = 1;
        let mut bytes = u64::from(run.index[b].2);
        while n < self.readahead {
            let next = if self.reverse {
                (b >= n && after_lo(&run.index[b + 1 - n].0, &self.lo)).then(|| b - n)
            } else {
                let i = b + n;
                (i < run.index.len() && before_hi(&run.index[i].0, &self.hi)).then_some(i)
            };
            bytes += next.map_or(0, |i| u64::from(run.index[i].2));
            if next.is_none() || bytes > MAX_READAHEAD_BYTES {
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
        self.cur.as_ref().map(|_| self.last.as_slice())
    }

    /// The current entry's commit timestamp.
    pub fn ts(&self) -> Option<u64> {
        let (b, i) = self.cur.as_ref()?;
        Some(b.ts(*i))
    }

    /// The current entry's value; `None` for a tombstone (or past the end).
    pub fn value(&self) -> Option<Parts<'_>> {
        let (b, i) = self.cur.as_ref()?;
        match b.raw(*i) {
            Raw::Put(v) => Some((v, &[])),
            Raw::Delete => None,
            Raw::Blob(v) => {
                assert!(self.resolve, "a compaction cursor takes blobs raw");
                // Invariant: the merge resolves the entry it returns first.
                let rest = self.blob.as_ref().expect("resolved before value");
                Some((split_blob(v).0, rest.data()))
            }
        }
    }

    /// As much of the current entry's value as lies in the run itself.
    pub fn start(&self) -> Option<&[u8]> {
        let (b, i) = self.cur.as_ref()?;
        match b.raw(*i) {
            Raw::Put(v) => Some(v),
            Raw::Delete => None,
            Raw::Blob(v) => Some(split_blob(v).0),
        }
    }

    /// Read the current entry's blob value, if it has one, for `value`.
    /// The merge calls this only for the entry it returns, so shadowed
    /// versions are never read.
    pub fn resolve(&mut self) -> Result<()> {
        if self.resolve
            && self.blob.is_none()
            && let Some((block, i)) = &self.cur
            && let Raw::Blob(v) = block.raw(*i)
        {
            let p = split_blob(v).1;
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
            if let Some((b, i)) = &self.cur {
                b.key_to(*i, &mut self.last);
            }
            return Ok(());
        };
        if !self.reverse {
            // Each key's versions come newest first: the first at or
            // below `at` is the one, and the rest of the key is skipped.
            while let Some(i) = self.step()? {
                let b = self.block.as_ref().expect("a block is scanned");
                if b.ts(i) > at || (self.seen && b.key_is(i, &self.last)) {
                    continue;
                }
                b.key_to(i, &mut self.last);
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
            if found.is_some() && !b.key_is(i, &self.last) {
                self.peeked = Some(i);
                break;
            }
            if b.ts(i) <= at {
                if found.is_none() {
                    b.key_to(i, &mut self.last);
                }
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
    /// What stays of the value, and a pointer to the rest in a blob file
    /// ([`split_blob`]).
    Blob(&'a [u8]),
}

/// A value: its start as it lies in a run, and the rest from a blob file. One in a
/// single piece has no rest.
pub type Parts<'a> = (&'a [u8], &'a [u8]);

/// A value in one piece, copied only if it is in two.
pub fn whole((start, rest): Parts<'_>) -> Cow<'_, [u8]> {
    match (start, rest) {
        (v, []) | ([], v) => Cow::Borrowed(v),
        _ => Cow::Owned([start, rest].concat()),
    }
}

/// A value that a point read found.
pub enum Found<'a> {
    Whole(&'a [u8]),
    /// Its start, and a pointer to the rest in a blob file of the run.
    Split(&'a [u8], &'a [u8], &'a Run),
}

impl Found<'_> {
    /// How long all of it is.
    pub fn len(&self) -> usize {
        match self {
            Found::Whole(v) => v.len(),
            Found::Split(start, ptr, _) => start.len() + blob_target(ptr).1 as usize,
        }
    }

    /// As much as is there without reading a blob file.
    pub fn start(&self) -> &[u8] {
        match self {
            Found::Whole(v) | Found::Split(v, ..) => v,
        }
    }

    /// `f` of all of it.
    pub fn read<R>(&self, f: impl FnOnce(Parts<'_>) -> R) -> Result<R> {
        match self {
            Found::Whole(v) => Ok(f((v, &[]))),
            Found::Split(start, ptr, run) => {
                let rest = run.blob_value(ptr, &[], BlobRead::Point)?;
                Ok(f((start, rest.data())))
            }
        }
    }
}

/// A value found, kept to be read later: its start in a buffer of the caller's, and
/// what lies in a blob file.
pub struct Kept {
    start: std::ops::Range<usize>,
    rest: Option<BlobValue>,
}

impl Found<'_> {
    pub fn keep(&self, buf: &mut Vec<u8>) -> Result<Kept> {
        let from = buf.len();
        buf.extend_from_slice(self.start());
        let rest = match self {
            Found::Whole(_) => None,
            Found::Split(_, ptr, run) => Some(run.blob_value(ptr, &[], BlobRead::Point)?),
        };
        let start = from..buf.len();
        Ok(Kept { start, rest })
    }
}

impl Kept {
    pub fn parts<'a>(&'a self, buf: &'a [u8]) -> Parts<'a> {
        (
            &buf[self.start.clone()],
            self.rest.as_ref().map_or(&[], BlobValue::data),
        )
    }
}

/// Have the processor load all of `values`. They lie anywhere in memory, so it would
/// wait for each in turn if they were used one after another; here it loads many
/// at once, as none depends on another.
pub fn load<'a>(values: impl Iterator<Item = &'a Kept>) {
    const CACHE_LINE: usize = 64;
    let rest = values.filter_map(|v| v.rest.as_ref());
    let sum = rest
        .flat_map(|v| v.data().iter().step_by(CACHE_LINE))
        .fold(0u8, |sum, b| sum ^ b);
    std::hint::black_box(sum);
}

pub fn blob_name(prefix: &str, num: u64) -> String {
    format!("{prefix}-{num:016x}.blob")
}

// Invariant for the slicing of blob pointers below: `Block::parse` accepts
// a blob entry only with a value of at least `BLOB_POINTER` bytes, and the
// engine builds pointers only with `BlobWriter::add`.

/// What a blob entry keeps of the value, and the pointer to the rest.
pub fn split_blob(v: &[u8]) -> (&[u8], &[u8]) {
    v.split_at(v.len() - BLOB_POINTER)
}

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
/// take, and the file.
#[derive(Clone)]
pub struct BlobRef {
    pub num: u64,
    pub bytes: u64,
    pub(super) file: Option<Arc<OpenFile>>,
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
                .get_with(k, hash(k), u64::MAX, &mut |_, v| {
                    v.map(|v| v.start().to_vec())
                })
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
        let read = |r: &Run| {
            r.get_with(k, hash(k), u64::MAX, &mut |_, v| {
                v.map(|v| v.start().to_vec())
            })
        };
        assert!(read(&reopened).is_ok());
        file.write(off + 5, &[7]).unwrap();
        let reopened = Run::open(file, 1, BlockCache::new(1 << 20)).unwrap();
        assert!(matches!(read(&reopened), Err(Error::Corruption(_))));
    }

    // spec: R-STOR-1, R-STOR-2; E-0176: the index check accepts blocks
    // laid end to end and padded to pages,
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

    /// A cursor reads ahead at most so many bytes, however large the values are, in
    /// either direction.
    // spec: R-LAT-3, R-K8S-4
    #[test]
    fn reading_ahead_is_bounded_in_bytes() {
        use crate::vfs::Vfs;
        let file = crate::vfs::SimVfs::new().open("run").unwrap();
        let mut w = RunWriter::new(file, 1).unwrap();
        for i in 0..40u8 {
            w.add(&[i], 1, Some(&vec![i; 60_000])).unwrap();
        }
        let run = w.finish(BlockCache::new(0)).unwrap();
        for reverse in [false, true] {
            let all = Bound::Unbounded;
            let mut c = RunCursor::new(&run, all.clone(), all, reverse, None);
            let (mut n, mut most) = (0, 0);
            c.advance().unwrap();
            while c.key().is_some() {
                n += 1;
                most = most.max(c.ahead.iter().map(|(_, b)| b.data.len()).sum());
                c.advance().unwrap();
            }
            assert_eq!(n, 40);
            assert!(
                most > 60_000 && most as u64 <= MAX_READAHEAD_BYTES,
                "{most}"
            );
        }
    }

    /// What the cache holds of a file that is gone goes with it, and so do, in
    /// time, the names in its queues, also while the cache is never full.
    // spec: R-LAT-3; E-0342
    #[test]
    fn the_cache_forgets_a_file() {
        let c = BlockCache::new(1 << 20);
        for file in 0..200 {
            for off in 0..10 {
                c.insert(2 * file, off << 12, cached(1000));
                c.insert_value(2 * file + 1, off << 12, cached(500));
            }
            if file >= 2 {
                c.forget(2 * (file - 2));
                c.forget(2 * (file - 2) + 1);
            }
            let s = c.shard(0, 0);
            assert!(s.entries <= 40, "{} entries", s.entries);
            assert!(s.order.len() + s.values.len() <= 2 * 40 + 64 + 20);
        }
        assert!(c.get(2 * 197, 0, true).is_none() && c.get(2 * 199, 0, true).is_some());
        for file in 2 * 198..2 * 200 {
            c.forget(file);
        }
        let s = c.shard(0, 0);
        assert_eq!((s.entries, s.bytes, s.value_bytes), (0, 0, 0));
        drop(s);
        // Names of what is gone do no harm, even should a file come back.
        let c = BlockCache::new(64 << 10);
        for round in 0..5 {
            for off in 0..30 {
                c.insert(1, off << 12, cached(4000));
                c.insert_value(2, off << 12, cached(1000));
            }
            c.forget(1 + round % 2);
        }
        let s = c.shard(0, 0);
        assert!(s.bytes <= c.shard_bytes && s.value_bytes <= s.bytes);
        let sum = |v: bool| {
            s.files
                .values()
                .filter(move |f| f.values == v)
                .map(|f| f.bytes)
        };
        assert_eq!(sum(true).sum::<usize>(), s.value_bytes);
        assert_eq!(sum(false).chain(sum(true)).sum::<usize>(), s.bytes);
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
            assert_eq!(s.entries, s.order.len() + s.values.len());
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
        let all: Vec<_> = entries.iter().map(|(k, a, v)| (*k, *a, 0, *v)).collect();
        block_at(&all)
    }

    fn block_at(entries: &[(u8, &[u8], u64, &[u8])]) -> Vec<u8> {
        let mut open = OpenBlock::default();
        for (kind, k, ts, v) in entries {
            open.add(*kind, k, *ts, v);
        }
        let mut b = Vec::new();
        open.write(&mut b);
        let crc = crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(b.len(), open.size());
        b
    }

    /// Whatever the sizes and timestamps are.
    // spec: R-STOR-1, R-STOR-4
    #[test]
    fn a_block_holds_what_was_added() {
        let sizes = [0, 1, 200, (1 << 14) - 1, 1 << 14, 70_000];
        for (key, value) in sizes.iter().flat_map(|k| sizes.map(|v| (*k, v))) {
            for spread in [0, 1, 255, 256, 1 << 40, u64::MAX] {
                let keys = [vec![7; key], [vec![7; key], vec![8; 3]].concat()];
                let v = vec![5; value];
                let all = [
                    (PUT, &keys[0][..], spread, &v[..]),
                    (DELETE, &keys[0][..], 0, &[][..]),
                    (BLOB, &keys[1][..], spread / 2, &[1; BLOB_POINTER][..]),
                ];
                for all in [&all[..], &all[..1], &all[2..]] {
                    let b = Block::parse(block_at(all), 1).unwrap();
                    assert_eq!(b.len(), all.len());
                    let mut found = Vec::new();
                    for (i, (kind, k, ts, v)) in all.iter().enumerate() {
                        b.key_to(i, &mut found);
                        assert!(found == *k && b.key_is(i, k) && b.ts(i) == *ts);
                        let raw = match *kind {
                            PUT => Raw::Put(v),
                            DELETE => Raw::Delete,
                            _ => Raw::Blob(v),
                        };
                        assert!(b.raw(i) == raw);
                    }
                }
            }
        }
    }

    // spec: R-STOR-1, R-STOR-2
    #[test]
    fn entry_kinds() {
        let b = Block::parse(block(&[(PUT, b"a", b"1"), (DELETE, b"b", b"")]), 1).unwrap();
        assert!(b.key_is(0, b"a") && b.raw(0) == Raw::Put(b"1"));
        assert!(b.key_is(1, b"b") && b.raw(1) == Raw::Delete);
        // Unknown kinds, deletes with a value and pointers of another length
        // are refused, even under a valid checksum.
        for bad in [
            block(&[(2, b"a", b"z")]),
            block(&[(BLOB, b"a", b"z")]),
            block(&[(DELETE, b"a", b"x")]),
        ] {
            assert!(matches!(Block::parse(bad, 1), Err(Error::Corruption(_))));
        }
    }

    /// Nothing is read outside a block, whatever it says under a valid checksum.
    // spec: R-STOR-2, R-IMPL-3
    #[test]
    fn a_block_with_wrong_places_is_refused_or_read_within() {
        let keys: Vec<Vec<u8>> = (0..9).map(|i| vec![b'k', b'0' + i, i]).collect();
        let all: Vec<_> = keys
            .iter()
            .map(|k| (PUT, &k[..], b"value".as_slice()))
            .collect();
        let good = block(&all);
        let mut refused = 0;
        for at in 0..good.len() - 4 {
            for to in [0, 1, 9, 0x7f, 0x80, 0xff] {
                let mut bad = good.clone();
                bad[at] = to;
                let end = bad.len() - 4;
                let crc = crc32c::crc32c(&bad[..end]);
                bad[end..].copy_from_slice(&crc.to_le_bytes());
                let Ok(b) = Block::parse(bad, 1) else {
                    refused += 1;
                    continue;
                };
                let mut key = Vec::new();
                for i in 0..b.len() {
                    b.key_to(i, &mut key);
                    b.raw(i);
                    b.ts(i);
                }
                b.seek(b"k5", false);
            }
        }
        assert!(refused > 100, "{refused}");
    }
}
