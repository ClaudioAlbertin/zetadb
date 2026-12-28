//! The TCP connections the load generator has open, counted while a run is
//! under way: a client library may open more or fewer than it was asked
//! for, and results compare only at about as many (R-PERF-5).

use std::collections::{BTreeMap, HashSet};

use crate::cli::Config;

/// Wait until the middle of the measured window, then count the
/// connections to each address, most first. `None` where the system does
/// not tell (`/proc` is Linux only).
pub async fn midway(cfg: &Config) -> Option<Vec<usize>> {
    tokio::time::sleep(cfg.warmup + cfg.duration / 2).await;
    count()
}

fn count() -> Option<Vec<usize>> {
    let own: HashSet<String> = std::fs::read_dir("/proc/self/fd")
        .ok()?
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter_map(|to| {
            let inode = to.to_str()?.strip_prefix("socket:[")?.strip_suffix(']')?;
            Some(inode.to_string())
        })
        .collect();
    let mut table = std::fs::read_to_string("/proc/self/net/tcp").ok()?;
    // Absent where IPv6 is off.
    table += &std::fs::read_to_string("/proc/self/net/tcp6").unwrap_or_default();
    Some(per_address(&table, &own))
}

/// The established connections in `table`, in the form of
/// `/proc/net/tcp`, whose inode is one of `own`: how many go to each
/// remote address, most first.
fn per_address(table: &str, own: &HashSet<String>) -> Vec<usize> {
    let mut to: BTreeMap<&str, usize> = BTreeMap::new();
    for line in table.lines() {
        // Slot, local address, remote address, state, ..., the inode tenth.
        let f: Vec<&str> = line.split_whitespace().collect();
        if let (Some(&remote), Some(&"01"), Some(&inode)) = (f.get(2), f.get(3), f.get(9))
            && own.contains(inode)
        {
            *to.entry(remote).or_default() += 1;
        }
    }
    let mut counts: Vec<usize> = to.into_values().collect();
    counts.sort_unstable_by(|a, b| b.cmp(a));
    counts
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-PERF-5
    #[test]
    fn counts_its_own_established_connections_by_address() {
        let table = "\
  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:9C40 0200000A:1CE8 01 00000000:00000000 00:00000000 00000000     0        0 11 1 0
   1: 0100007F:9C41 0300000A:1CE8 01 00000000:00000000 00:00000000 00000000     0        0 12 1 0
   2: 0100007F:9C42 0300000A:1CE8 01 00000000:00000000 00:00000000 00000000     0        0 13 1 0
   3: 0100007F:9C43 0300000A:1CE8 06 00000000:00000000 00:00000000 00000000     0        0 14 1 0
   4: 0100007F:9C44 0300000A:1CE8 01 00000000:00000000 00:00000000 00000000     0        0 99 1 0
";
        let own = ["11", "12", "13", "14"].map(String::from).into();
        assert_eq!(per_address(table, &own), [2, 1]);
    }

    // spec: R-PERF-5
    #[cfg(target_os = "linux")]
    #[test]
    fn counts_real_connections() {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let to = server.local_addr().unwrap();
        let before = count().unwrap().iter().sum::<usize>();
        let _open: Vec<_> = (0..40)
            .map(|_| std::net::TcpStream::connect(to).unwrap())
            .collect();
        // Those of other tests may come and go meanwhile, but not 40 to one
        // address.
        assert_eq!(count().unwrap()[0], 40);
        assert!(before < 40);
    }
}
