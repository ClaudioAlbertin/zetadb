//! The production [`Vfs`]: a real directory. This is the only place the
//! node touches the file system (SPEC R-EXEC-3).

use std::fs::OpenOptions;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use zeta_core::vfs::{File, Vfs, VfsFile};

use crate::metrics::{Histogram, Sharded};

pub struct DirVfs {
    dir: PathBuf,
    disk: Arc<Disk>,
}

/// A directory and what was done to the files opened in it (R-OBS-1).
#[derive(Debug, Default)]
pub(crate) struct Disk {
    dir: PathBuf,
    /// How long each took, as whoever asked for it waited.
    pub reads: Sharded<Histogram>,
    pub writes: Sharded<Histogram>,
    pub syncs: Sharded<Histogram>,
    pub read_bytes: AtomicU64,
    pub written_bytes: AtomicU64,
}

impl Disk {
    /// Bytes its file system can still take, and its size.
    pub fn space(&self) -> io::Result<(u64, u64)> {
        let s = rustix::fs::statvfs(&self.dir)?;
        Ok((s.f_bavail * s.f_frsize, s.f_blocks * s.f_frsize))
    }
}

/// Run `f`, and record how long it took.
fn timed<T>(took: &Sharded<Histogram>, f: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let r = f();
    took.here().observe(start.elapsed());
    r
}

impl DirVfs {
    pub fn open(dir: &Path) -> io::Result<DirVfs> {
        if !dir.exists() {
            std::fs::create_dir_all(dir)?;
            // A new directory's own entry must be durable too, before
            // anything acknowledged lives in it.
            if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::File::open(parent)?.sync_all()?;
            }
        }
        Ok(DirVfs {
            dir: dir.to_path_buf(),
            disk: Arc::new(Disk {
                dir: dir.to_path_buf(),
                ..Disk::default()
            }),
        })
    }

    pub(crate) fn disk(&self) -> &Arc<Disk> {
        &self.disk
    }
}

#[derive(Debug)]
struct DiskFile(std::fs::File, Arc<Disk>);

impl File for DiskFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.1.read_bytes.fetch_add(out.len() as u64, Relaxed);
        timed(&self.1.reads, || self.0.read_exact_at(out, offset))
    }

    /// Linux reads ahead of reads it takes for sequential, which a
    /// cursor's reads of neighbouring blocks look like: it read two to
    /// four times the bytes asked for (E-0177). macOS's readahead is
    /// turned off per file with F_RDAHEAD. Elsewhere, nothing.
    fn advise_random(&self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        rustix::fs::fadvise(&self.0, 0, None, rustix::fs::Advice::Random)?;
        #[cfg(target_os = "macos")]
        nix::fcntl::fcntl(&self.0, nix::fcntl::FcntlArg::F_RDAHEAD(false))
            .map_err(io::Error::from)?;
        Ok(())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)?;
        Ok(())
    }

    fn sync_data(&self) -> io::Result<()> {
        timed(&self.1.syncs, || self.0.sync_data())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.1.written_bytes.fetch_add(data.len() as u64, Relaxed);
        timed(&self.1.writes, || self.0.write_all_at(data, offset))
    }
}

impl Vfs for DirVfs {
    fn open(&self, name: &str) -> io::Result<VfsFile> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join(name))?;
        Ok(VfsFile(Arc::new(DiskFile(f, self.disk.clone()))))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        match std::fs::remove_file(self.dir.join(name)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            r => r,
        }
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for e in std::fs::read_dir(&self.dir)? {
            if let Some(n) = e?.file_name().to_str() {
                names.push(n.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    fn sync_dir(&self) -> io::Result<()> {
        let dir = std::fs::File::open(&self.dir)?;
        timed(&self.disk.syncs, || dir.sync_all())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // E-0177: the random-access hint is accepted by the platform for a
    // real file, which stays readable and writable after it.
    #[test]
    fn random_access_hint_is_accepted() {
        let dir = std::env::temp_dir().join(format!("zeta-vfs-hint-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let vfs = DirVfs::open(&dir).unwrap();
        let f = vfs.open("run").unwrap();
        f.advise_random().unwrap();
        f.write(0, &[7; 8192]).unwrap();
        let mut out = [0u8; 4096];
        f.read(4096, &mut out).unwrap();
        assert_eq!(out, [7; 4096]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // spec: R-OBS-1
    #[test]
    fn counts_and_times_what_it_does() {
        let dir = std::env::temp_dir().join(format!("zeta-vfs-disk-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (vfs, other) = (DirVfs::open(&dir).unwrap(), DirVfs::open(&dir).unwrap());
        let f = vfs.open("run").unwrap();
        vfs.sync_dir().unwrap();
        f.write(0, &[7; 8192]).unwrap();
        f.sync_data().unwrap();
        f.read(4096, &mut [0; 1024]).unwrap();
        let d = vfs.disk();
        let counts = [&d.reads, &d.writes, &d.syncs].map(|h| h.totals().count());
        assert_eq!(counts, [1, 1, 2]);
        assert_eq!(d.read_bytes.load(Relaxed), 1024);
        assert_eq!(d.written_bytes.load(Relaxed), 8192);
        assert_eq!(other.disk().writes.totals().count(), 0, "each its own");
        let (free, size) = d.space().unwrap();
        assert!(0 < free && free <= size, "{free} of {size}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
