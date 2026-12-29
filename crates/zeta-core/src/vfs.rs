//! The file system as an injected interface (SPEC R-EXEC-3).
//!
//! A node keeps its files (the state machine's database, the Raft log
//! segments) in one directory, reached only through [`Vfs`]. Production uses
//! a real directory; tests use [`SimVfs`], whose crashes lose unsynced data
//! (including directory changes) like a real disk can.
//!
//! Files are reached through [`File`]: positional reads and writes, length,
//! and `sync_data`.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::rng::SimRng;
use crate::simdisk::{FailOnce, SimDisk};

/// An open file: positional I/O. Writes are durable only after
/// `sync_data`.
pub trait File: Send + Sync + 'static {
    fn len(&self) -> io::Result<u64>;
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()>;
    /// A hint that this file is read at random places, so the operating
    /// system should not read ahead of each read (E-0177). Run and blob
    /// files take it: their readers read ahead themselves, by as much as
    /// they need. A hint only: by default, and in the simulator, nothing.
    fn advise_random(&self) -> io::Result<()> {
        Ok(())
    }
}

/// A shareable handle to an open file.
#[derive(Clone)]
pub struct VfsFile(pub Arc<dyn File>);

impl fmt::Debug for VfsFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "VfsFile")
    }
}

impl VfsFile {
    pub fn len(&self) -> io::Result<u64> {
        self.0.len()
    }
    pub fn is_empty(&self) -> io::Result<bool> {
        self.0.is_empty()
    }
    pub fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.0.read(offset, out)
    }
    pub fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
    pub fn sync_data(&self) -> io::Result<()> {
        self.0.sync_data()
    }
    pub fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.0.write(offset, data)
    }
    pub fn advise_random(&self) -> io::Result<()> {
        self.0.advise_random()
    }
}

/// A directory of files.
pub trait Vfs: Send + Sync + 'static {
    /// Open `name`, creating it empty if it does not exist. A new file's
    /// name is durable only after [`Vfs::sync_dir`].
    fn open(&self, name: &str) -> io::Result<VfsFile>;
    /// Remove `name`. Durable only after [`Vfs::sync_dir`].
    fn remove(&self, name: &str) -> io::Result<()>;
    /// The names of all files, sorted.
    fn list(&self) -> io::Result<Vec<String>>;
    /// Make creations and removals durable.
    fn sync_dir(&self) -> io::Result<()>;
}

/// An in-memory directory of [`SimDisk`]s.
#[derive(Clone, Default)]
pub struct SimVfs {
    inner: Arc<Mutex<SimDir>>,
}

#[derive(Default)]
struct SimDir {
    current: BTreeMap<String, SimDisk>,
    /// The directory as of the last `sync_dir`.
    durable: BTreeMap<String, SimDisk>,
    /// Set by `arm_failure_all`: files created from now on fail after this
    /// many operations, and directory operations after `dir_ops_left`.
    armed: Option<u64>,
    dir_ops_left: Option<u64>,
    /// Set by `arm_one_failure`, and counted by the files too.
    once: FailOnce,
}

impl SimDir {
    fn dir_op(&mut self) -> io::Result<()> {
        self.once.tick()?;
        match &mut self.dir_ops_left {
            Some(0) => Err(io::Error::other("simulated I/O failure")),
            Some(n) => {
                *n -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }
}

impl SimVfs {
    /// Whether `other` is this same disk (a clone), not another one.
    pub fn same(&self, other: &SimVfs) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub fn new() -> Self {
        Self::default()
    }

    fn dir(&self) -> MutexGuard<'_, SimDir> {
        self.inner.lock().expect("simvfs mutex poisoned")
    }

    /// The directory a crash right now would leave behind: the durable
    /// directory entries, each file holding its own crash image.
    pub fn crash(&self, rng: &mut SimRng) -> SimVfs {
        let dir = self.dir();
        let once = FailOnce::default();
        let mut durable = BTreeMap::new();
        for (name, disk) in &dir.durable {
            let after = SimDisk::from_image(disk.crash_image(rng));
            after.fail_once(&once);
            durable.insert(name.clone(), after);
        }
        SimVfs {
            inner: Arc::new(Mutex::new(SimDir {
                current: durable.clone(),
                durable,
                armed: None,
                dir_ops_left: None,
                once,
            })),
        }
    }

    /// Fail every I/O operation on every file after the next `ops`
    /// operations on each of them.
    pub fn arm_failure(&self, ops: u64) {
        for disk in self.dir().current.values() {
            disk.arm_failure(ops);
        }
    }

    /// Like [`SimVfs::arm_failure`], but files created later fail too, and
    /// so do directory changes after `ops` of them: a crash can then cut
    /// any multi-file operation at any point.
    pub fn arm_failure_all(&self, ops: u64) {
        self.arm_failure(ops);
        let mut dir = self.dir();
        dir.armed = Some(ops);
        dir.dir_ops_left = Some(ops);
    }

    /// Fail one operation, on any file or on the directory, after the next
    /// `ops` of all of them. What follows succeeds, such as the clean-up after
    /// the failure.
    pub fn arm_one_failure(&self, ops: u64) {
        self.dir().once.arm(Some(ops));
    }

    /// Whether that failure is still to come.
    pub fn one_failure_is_armed(&self) -> bool {
        self.dir().once.is_armed()
    }

    /// A crash of the process alone: the operating system keeps every file
    /// as written, synced or not; injected failures stop.
    pub fn clear_failures(&self) {
        let mut dir = self.dir();
        for disk in dir.current.values() {
            disk.clear_failure();
        }
        dir.armed = None;
        dir.dir_ops_left = None;
        dir.once.arm(None);
    }

    /// Total `sync_data` calls on the files currently present.
    pub fn syncs(&self) -> u64 {
        self.dir().current.values().map(|d| d.syncs()).sum()
    }
}

impl Vfs for SimVfs {
    fn open(&self, name: &str) -> io::Result<VfsFile> {
        let mut dir = self.dir();
        if !dir.current.contains_key(name) {
            dir.dir_op()?;
            let disk = SimDisk::default();
            disk.fail_once(&dir.once);
            if let Some(ops) = dir.armed {
                disk.arm_failure(ops);
            }
            dir.current.insert(name.to_string(), disk);
        }
        let disk = dir.current[name].clone();
        Ok(VfsFile(Arc::new(disk)))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut dir = self.dir();
        dir.dir_op()?;
        dir.current.remove(name);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.dir().current.keys().cloned().collect())
    }

    fn sync_dir(&self) -> io::Result<()> {
        let mut dir = self.dir();
        dir.dir_op()?;
        dir.durable = dir.current.clone();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsynced_directory_changes_are_lost_in_a_crash() {
        let vfs = SimVfs::new();
        let a = vfs.open("a").unwrap();
        a.write(0, b"hello").unwrap();
        a.sync_data().unwrap();
        vfs.sync_dir().unwrap();
        vfs.open("b").unwrap();
        vfs.remove("a").unwrap();
        let mut rng = SimRng::new(1);
        let after = vfs.crash(&mut rng);
        assert_eq!(after.list().unwrap(), vec!["a".to_string()]);
        let mut buf = [0u8; 5];
        after.open("a").unwrap().read(0, &mut buf).unwrap();
        assert_eq!(&buf, b"hello");
    }
}
