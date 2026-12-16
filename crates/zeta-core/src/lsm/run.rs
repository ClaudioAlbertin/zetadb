//! Runs: immutable sorted files of key → value-or-tombstone.
//!
//! ```text
//! block*  index  bloom  footer
//!
//! block  := entry* crc32c(entries):u32
//! entry  := klen:u32 vlen:u32 key value      (vlen = u32::MAX: tombstone)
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

use std::ops::Bound;

use redb::StorageBackend;

use super::memtable::{Entry, Slot};
use crate::crc::crc32c;
use crate::error::{Error, Result};
use crate::vfs::VfsFile;

const MAGIC: u64 = 0x7a65_7461_5255_4e31; // "zetaRUN1"
const FORMAT: u32 = 1;
const FOOTER: usize = 56;
const TOMBSTONE: u32 = u32::MAX;
/// Target block size. Small blocks keep point reads cheap.
const BLOCK: usize = 4096;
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
    off: u64,
    block: Vec<u8>,
    block_first: Option<Vec<u8>>,
    index: Vec<(Vec<u8>, u64, u32)>,
    hashes: Vec<u64>,
    last: Option<Vec<u8>>,
}

impl RunWriter {
    pub fn new(file: VfsFile, num: u64) -> Result<RunWriter> {
        file.set_len(0).map_err(se)?;
        Ok(RunWriter {
            file,
            num,
            off: 0,
            block: Vec::with_capacity(BLOCK * 2),
            block_first: None,
            index: Vec::new(),
            hashes: Vec::new(),
            last: None,
        })
    }

    pub fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        assert!(
            self.last.as_deref().is_none_or(|l| l < key),
            "run keys must be strictly ascending"
        );
        self.last = Some(key.to_vec());
        if self.block_first.is_none() {
            self.block_first = Some(key.to_vec());
        }
        self.block
            .extend_from_slice(&(key.len() as u32).to_le_bytes());
        let vlen = value.map_or(TOMBSTONE, |v| v.len() as u32);
        self.block.extend_from_slice(&vlen.to_le_bytes());
        self.block.extend_from_slice(key);
        if let Some(v) = value {
            self.block.extend_from_slice(v);
        }
        self.hashes.push(hash(key));
        if self.block.len() >= BLOCK {
            self.finish_block()?;
        }
        Ok(())
    }

    fn finish_block(&mut self) -> Result<()> {
        let Some(first) = self.block_first.take() else {
            return Ok(());
        };
        let crc = crc32c(&self.block);
        self.block.extend_from_slice(&crc.to_le_bytes());
        self.file.write(self.off, &self.block).map_err(se)?;
        self.index.push((first, self.off, self.block.len() as u32));
        self.off += self.block.len() as u64;
        self.block.clear();
        Ok(())
    }

    /// Write the index, bloom filter and footer, and sync. Returns the run,
    /// ready to read.
    pub fn finish(mut self) -> Result<Run> {
        self.finish_block()?;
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
            index: self.index,
            bloom,
            size,
            entries: self.hashes.len() as u64,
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
    /// File size in bytes.
    pub size: u64,
    pub entries: u64,
}

impl Run {
    pub fn open(file: VfsFile, num: u64) -> Result<Run> {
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
        Ok(Run {
            num,
            file,
            index,
            bloom,
            size,
            entries,
        })
    }

    fn read_block(&self, i: usize) -> Result<Vec<Entry>> {
        let (_, off, len) = &self.index[i];
        let mut buf = vec![0u8; *len as usize];
        self.file.read(*off, &mut buf).map_err(se)?;
        let bad = || corrupt("bad block", self.num);
        let (body, crc) = buf
            .split_at_checked(buf.len().saturating_sub(4))
            .ok_or_else(bad)?;
        if crc.len() != 4 || crc32c(body) != u32::from_le_bytes(crc.try_into().expect("4 bytes")) {
            return Err(bad());
        }
        let mut out = Vec::new();
        let mut rest = body;
        while !rest.is_empty() {
            let (h, r) = rest.split_at_checked(8).ok_or_else(bad)?;
            let kl = u32::from_le_bytes(h[..4].try_into().expect("4 bytes")) as usize;
            let vl = u32::from_le_bytes(h[4..].try_into().expect("4 bytes"));
            let (k, r) = r.split_at_checked(kl).ok_or_else(bad)?;
            let (v, r) = if vl == TOMBSTONE {
                (None, r)
            } else {
                let (v, r) = r.split_at_checked(vl as usize).ok_or_else(bad)?;
                (Some(v.to_vec()), r)
            };
            out.push((k.to_vec(), v));
            rest = r;
        }
        Ok(out)
    }

    /// The block that would hold `key`, if any.
    fn block_for(&self, key: &[u8]) -> Option<usize> {
        self.index
            .partition_point(|(first, _, _)| first.as_slice() <= key)
            .checked_sub(1)
    }

    /// `None` if the run has no entry for `key`; `Some(None)` for a
    /// tombstone.
    pub fn get(&self, key: &[u8]) -> Result<Option<Slot>> {
        if !self.bloom.may_contain(hash(key)) {
            return Ok(None);
        }
        let Some(b) = self.block_for(key) else {
            return Ok(None);
        };
        Ok(self
            .read_block(b)?
            .into_iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v))
    }
}

/// Iterates a run's entries within bounds, a block at a time.
pub struct RunCursor<'a> {
    run: &'a Run,
    lo: Bound<Vec<u8>>,
    hi: Bound<Vec<u8>>,
    reverse: bool,
    /// The next block to load, if any.
    next: Option<usize>,
    buf: std::collections::VecDeque<Entry>,
}

fn after_lo(k: &[u8], lo: &Bound<Vec<u8>>) -> bool {
    match lo {
        Bound::Included(l) => k >= l.as_slice(),
        Bound::Excluded(l) => k > l.as_slice(),
        Bound::Unbounded => true,
    }
}

fn before_hi(k: &[u8], hi: &Bound<Vec<u8>>) -> bool {
    match hi {
        Bound::Included(h) => k <= h.as_slice(),
        Bound::Excluded(h) => k < h.as_slice(),
        Bound::Unbounded => true,
    }
}

impl<'a> RunCursor<'a> {
    pub fn new(run: &'a Run, lo: Bound<Vec<u8>>, hi: Bound<Vec<u8>>, reverse: bool) -> Self {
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
            buf: Default::default(),
        }
    }

    pub fn next(&mut self) -> Result<Option<Entry>> {
        loop {
            if let Some(e) = self.buf.pop_front() {
                return Ok(Some(e));
            }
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
                b.checked_sub(1)
            } else {
                Some(b + 1).filter(|n| *n < self.run.index.len())
            };
            let mut entries: Vec<Entry> = self
                .run
                .read_block(b)?
                .into_iter()
                .filter(|(k, _)| after_lo(k, &self.lo) && before_hi(k, &self.hi))
                .collect();
            if self.reverse {
                // Blocks before this one hold only smaller keys: stop below lo.
                if !after_lo(first, &self.lo) {
                    self.next = None;
                }
                entries.reverse();
            }
            self.buf.extend(entries);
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
fn hash(key: &[u8]) -> u64 {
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
