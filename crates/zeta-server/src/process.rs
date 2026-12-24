//! What the server's process uses, for the metrics page (R-OBS-1), under
//! the names Prometheus's own client libraries give it. Memory and files
//! are read from Linux's `/proc`; elsewhere they are left out.

use std::time::Duration;

/// Processor time the process has used, on all its threads.
pub fn cpu_time() -> Duration {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    // Never negative, and nanoseconds are below a second.
    Duration::new(
        u64::try_from(t.tv_sec).unwrap_or(0),
        u32::try_from(t.tv_nsec).unwrap_or(0),
    )
}

/// Memory the process holds in RAM.
pub fn resident_bytes() -> Option<u64> {
    resident_in(&std::fs::read_to_string("/proc/self/status").ok()?)
}

/// `VmRSS` of `/proc/<pid>/status`, which is in KiB.
fn resident_in(status: &str) -> Option<u64> {
    let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kib * 1024)
}

/// Files and connections the process has open.
pub fn open_files() -> Option<usize> {
    // Less the one that lists them.
    Some(std::fs::read_dir("/proc/self/fd").ok()?.count() - 1)
}

/// How many it may have open; `None` if as many as it likes.
pub fn max_open_files() -> Option<u64> {
    rustix::process::getrlimit(rustix::process::Resource::Nofile).current
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-OBS-1
    #[test]
    fn reads_what_the_process_uses() {
        let status = "Name:\tzeta\nVmHWM:\t  204800 kB\nVmRSS:\t  102400 kB\nThreads:\t9\n";
        assert_eq!(resident_in(status), Some(100 << 20));
        assert_eq!(resident_in("Name:\tzeta\n"), None);
        assert!(cpu_time() > Duration::ZERO);
        assert!(max_open_files().is_none_or(|n| n > 0));
        if cfg!(target_os = "linux") {
            assert!(resident_bytes().unwrap() > 1 << 20);
            assert!(open_files().unwrap() > 2);
        }
    }
}
