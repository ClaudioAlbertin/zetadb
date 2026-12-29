//! A simulated disk for deterministic crash testing (SPEC R-VER-5).
//!
//! Writes land in a volatile image and are only durable after `sync_data`.
//! A crash keeps the durable image plus an arbitrary subset of the writes
//! issued since the last sync, possibly torn at sector granularity. Writes
//! within one 512-byte sector are assumed atomic.
//!
//! Failure injection: `arm_failure(n)` makes every I/O operation after the
//! next `n` fail, which lets a test stop the engine in the middle of a commit.
//! [`FailOnce`] makes a single one fail, after which what cleans up succeeds.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use std::io;

use crate::vfs::File;

use crate::rng::SimRng;

const SECTOR: usize = 512;

/// A countdown shared by the files of a directory: one operation fails when it
/// runs out, and those after it succeed.
#[derive(Clone, Default)]
pub(crate) struct FailOnce(Arc<Mutex<Option<u64>>>);

impl FailOnce {
    /// Fail the operation after the next `ops`, or none.
    pub(crate) fn arm(&self, ops: Option<u64>) {
        *self.0.lock().expect("countdown mutex poisoned") = ops;
    }

    pub(crate) fn is_armed(&self) -> bool {
        self.0.lock().expect("countdown mutex poisoned").is_some()
    }

    /// Count an operation.
    pub(crate) fn tick(&self) -> io::Result<()> {
        let mut left = self.0.lock().expect("countdown mutex poisoned");
        match &mut *left {
            Some(0) => {
                *left = None;
                Err(io_err("simulated single I/O failure"))
            }
            Some(n) => {
                *n -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }
}

#[derive(Clone, Default)]
pub struct SimDisk {
    inner: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    durable: Vec<u8>,
    current: Vec<u8>,
    pending: Vec<Pending>,
    fail_after: Option<u64>,
    ops: u64,
    failed: bool,
    once: FailOnce,
    syncs: u64,
}

enum Pending {
    Write { offset: u64, data: Vec<u8> },
    SetLen(u64),
}

impl fmt::Debug for SimDisk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SimDisk")
    }
}

impl SimDisk {
    pub fn new() -> Self {
        Self::default()
    }

    /// A disk whose durable and current contents are `image`.
    pub fn from_image(image: Vec<u8>) -> Self {
        let st = State {
            durable: image.clone(),
            current: image,
            ..State::default()
        };
        SimDisk {
            inner: Arc::new(Mutex::new(st)),
        }
    }

    fn st(&self) -> MutexGuard<'_, State> {
        self.inner.lock().expect("simdisk mutex poisoned")
    }

    /// Count this disk's operations towards a failure shared with others.
    pub(crate) fn fail_once(&self, once: &FailOnce) {
        self.st().once = once.clone();
    }

    /// Fail every I/O operation after the next `ops` operations.
    pub fn arm_failure(&self, ops: u64) {
        let mut st = self.st();
        st.fail_after = Some(st.ops + ops);
    }

    pub fn syncs(&self) -> u64 {
        self.st().syncs
    }

    /// Stop failing I/O (a restarted process), keeping the contents,
    /// synced or not.
    pub fn clear_failure(&self) {
        let mut st = self.st();
        st.fail_after = None;
        st.failed = false;
    }

    /// The image a crash right now would leave behind.
    pub fn crash_image(&self, rng: &mut SimRng) -> Vec<u8> {
        let st = self.st();
        let mut img = st.durable.clone();
        for p in &st.pending {
            if !rng.chance(1, 2) {
                continue;
            }
            match p {
                Pending::SetLen(len) => img.resize(*len as usize, 0),
                Pending::Write { offset, data } => {
                    let torn = rng.chance(1, 4);
                    let off = *offset as usize;
                    if img.len() < off + data.len() {
                        img.resize(off + data.len(), 0);
                    }
                    for (i, chunk) in data.chunks(SECTOR).enumerate() {
                        if torn && rng.chance(1, 2) {
                            continue;
                        }
                        let at = off + i * SECTOR;
                        img[at..at + chunk.len()].copy_from_slice(chunk);
                    }
                }
            }
        }
        img
    }
}

fn io_err(msg: &str) -> io::Error {
    io::Error::other(msg.to_string())
}

impl State {
    fn tick(&mut self) -> io::Result<()> {
        self.ops += 1;
        self.once.tick()?;
        if let Some(n) = self.fail_after
            && self.ops > n
        {
            self.failed = true;
        }
        if self.failed {
            Err(io_err("simulated I/O failure"))
        } else {
            Ok(())
        }
    }
}

impl File for SimDisk {
    fn len(&self) -> io::Result<u64> {
        Ok(self.st().current.len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        let mut st = self.st();
        st.tick()?;
        let off = offset as usize;
        let src = st
            .current
            .get(off..off + out.len())
            .ok_or_else(|| io_err("read past end"))?;
        out.copy_from_slice(src);
        Ok(())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut st = self.st();
        st.tick()?;
        st.current.resize(len as usize, 0);
        st.pending.push(Pending::SetLen(len));
        Ok(())
    }

    fn sync_data(&self) -> io::Result<()> {
        let mut st = self.st();
        st.tick()?;
        let pending = std::mem::take(&mut st.pending);
        for p in pending {
            match p {
                Pending::SetLen(len) => st.durable.resize(len as usize, 0),
                Pending::Write { offset, data } => {
                    let off = offset as usize;
                    if st.durable.len() < off + data.len() {
                        st.durable.resize(off + data.len(), 0);
                    }
                    st.durable[off..off + data.len()].copy_from_slice(&data);
                }
            }
        }
        st.syncs += 1;
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut st = self.st();
        st.tick()?;
        let off = offset as usize;
        if st.current.len() < off + data.len() {
            st.current.resize(off + data.len(), 0);
        }
        st.current[off..off + data.len()].copy_from_slice(data);
        st.pending.push(Pending::Write {
            offset,
            data: data.to_vec(),
        });
        Ok(())
    }
}
