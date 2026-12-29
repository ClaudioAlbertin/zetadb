//! The manifest: which runs make up the engine's durable state.

use crate::crc::crc32c;
use crate::error::{Error, Result};
use crate::vfs::Vfs;

use super::se;

/// The list of live runs and the durable tag.
#[derive(Default)]
pub(super) struct Manifest {
    pub(super) durable_tag: u64,
    pub(super) next_file: u64,
    /// Each run with its level: level 0 newest first, then each level in
    /// key order.
    pub(super) runs: Vec<(u64, u8)>,
    /// For each run, the blob files it points into, with their bytes.
    pub(super) refs: Vec<Vec<(u64, u64)>>,
    /// The live blob files, with the bytes written to each.
    pub(super) blobs: Vec<(u64, u64)>,
    /// The history horizon when written: none of the runs dropped a
    /// version that a read at it or later needs.
    pub(super) horizon: u64,
}

const MANIFEST_MAGIC: u64 = 0x7a65_7461_4d41_4e31; // "zetaMAN1"

/// Format 2 records each run's level (E-0057). Format 1, from before
/// levels, listed runs newest first; they read as level 0. Format 3 adds
/// each run's blob references and the list of blob files. Format 4 adds
/// the history horizon (R-STOR-4).
const MANIFEST_FORMAT: u32 = 4;

impl Manifest {
    pub(super) fn write(&self, vfs: &dyn Vfs, name: &str) -> Result<()> {
        let mut b = Vec::new();
        b.extend_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        b.extend_from_slice(&MANIFEST_FORMAT.to_le_bytes());
        b.extend_from_slice(&self.durable_tag.to_le_bytes());
        b.extend_from_slice(&self.next_file.to_le_bytes());
        b.extend_from_slice(&(self.runs.len() as u32).to_le_bytes());
        for (i, (r, level)) in self.runs.iter().enumerate() {
            b.extend_from_slice(&r.to_le_bytes());
            b.push(*level);
            let refs = &self.refs[i];
            b.extend_from_slice(&(refs.len() as u32).to_le_bytes());
            for (n, bytes) in refs {
                b.extend_from_slice(&n.to_le_bytes());
                b.extend_from_slice(&bytes.to_le_bytes());
            }
        }
        b.extend_from_slice(&(self.blobs.len() as u32).to_le_bytes());
        for (n, total) in &self.blobs {
            b.extend_from_slice(&n.to_le_bytes());
            b.extend_from_slice(&total.to_le_bytes());
        }
        b.extend_from_slice(&self.horizon.to_le_bytes());
        let crc = crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        let f = vfs.open(name).map_err(se)?;
        f.set_len(0).map_err(se)?;
        f.write(0, &b).map_err(se)?;
        f.sync_data().map_err(se)?;
        Ok(())
    }

    /// Make a manifest durable that a crash may have left unsynced, by writing
    /// what it holds once more: a system that failed to sync a file may take it
    /// for clean.
    pub(super) fn settle(vfs: &dyn Vfs, name: &str) -> Result<()> {
        let f = vfs.open(name).map_err(se)?;
        let mut b = vec![0u8; f.len().map_err(se)? as usize];
        f.read(0, &mut b).map_err(se)?;
        f.write(0, &b).map_err(se)?;
        f.sync_data().map_err(se)?;
        vfs.sync_dir().map_err(se)
    }

    /// `None` if the file is torn or not a manifest.
    pub(super) fn read(vfs: &dyn Vfs, name: &str) -> Result<Option<Manifest>> {
        let f = vfs.open(name).map_err(se)?;
        let len = f.len().map_err(se)? as usize;
        if len < 36 {
            return Ok(None);
        }
        let mut b = vec![0u8; len];
        f.read(0, &mut b).map_err(se)?;
        let (body, crc) = b.split_at(len - 4);
        if crc32c(body) != u32::from_le_bytes(crc.try_into().expect("4 bytes")) {
            return Ok(None);
        }
        let u64_at = |i: usize| u64::from_le_bytes(body[i..i + 8].try_into().expect("8 bytes"));
        let u32_at = |i: usize| u32::from_le_bytes(body[i..i + 4].try_into().expect("4 bytes"));
        let format = u32_at(8);
        if u64_at(0) != MANIFEST_MAGIC || !(1..=MANIFEST_FORMAT).contains(&format) {
            return Err(Error::Corruption(format!("{name}: not a manifest")));
        }
        let n = u32_at(28) as usize;
        let bad = || Error::Corruption(format!("{name}: bad length"));
        if format < 3 {
            let each = if format == 1 { 8 } else { 9 };
            if body.len() != 32 + each * n {
                return Err(bad());
            }
            return Ok(Some(Manifest {
                durable_tag: u64_at(12),
                next_file: u64_at(20),
                runs: (0..n)
                    .map(|i| {
                        let at = 32 + each * i;
                        (u64_at(at), if format == 1 { 0 } else { body[at + 8] })
                    })
                    .collect(),
                refs: vec![Vec::new(); n],
                blobs: Vec::new(),
                horizon: 0,
            }));
        }
        let mut at: usize = 32;
        let mut take = |len: usize| -> Result<usize> {
            let start = at;
            at = at
                .checked_add(len)
                .filter(|e| *e <= body.len())
                .ok_or_else(bad)?;
            Ok(start)
        };
        let mut runs = Vec::with_capacity(n.min(1 << 16));
        let mut refs = Vec::with_capacity(n.min(1 << 16));
        for _ in 0..n {
            let p = take(13)?;
            runs.push((u64_at(p), body[p + 8]));
            let k = u32_at(p + 9) as usize;
            let mut r = Vec::with_capacity(k.min(1 << 16));
            for _ in 0..k {
                let q = take(16)?;
                r.push((u64_at(q), u64_at(q + 8)));
            }
            refs.push(r);
        }
        let p = take(4)?;
        let k = u32_at(p) as usize;
        let mut blobs = Vec::with_capacity(k.min(1 << 16));
        for _ in 0..k {
            let q = take(16)?;
            blobs.push((u64_at(q), u64_at(q + 8)));
        }
        let horizon = if format >= 4 {
            let p = take(8)?;
            u64_at(p)
        } else {
            0
        };
        if at != body.len() {
            return Err(bad());
        }
        Ok(Some(Manifest {
            durable_tag: u64_at(12),
            next_file: u64_at(20),
            runs,
            refs,
            blobs,
            horizon,
        }))
    }
}
