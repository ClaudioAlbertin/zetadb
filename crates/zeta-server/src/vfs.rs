//! The production [`Vfs`]: a real directory. This is the only place the
//! node touches the file system (SPEC R-EXEC-3).

use std::fs::OpenOptions;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use zeta_core::vfs::{File, Vfs, VfsFile};

pub struct DirVfs {
    dir: PathBuf,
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
        })
    }
}

#[derive(Debug)]
struct DiskFile(std::fs::File);

impl File for DiskFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(out, offset)?;
        Ok(())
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
        self.0.sync_data()?;
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.0.write_all_at(data, offset)?;
        Ok(())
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
        Ok(VfsFile(Arc::new(DiskFile(f))))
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
        std::fs::File::open(&self.dir)?.sync_all()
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
}
