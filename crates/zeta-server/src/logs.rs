//! What keeps log lines from repeating (R-OBS-2): a line that load or a
//! lasting fault would repeat is written once in a while, with a count of
//! those left out, and an outage once when it starts and once when it ends.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Limits a line to one every so many seconds.
#[derive(Debug)]
pub(crate) struct Limiter {
    every: u64,
    /// The second it last allowed one.
    last: AtomicU64,
    skipped: AtomicU64,
}

impl Limiter {
    pub(crate) const fn every(seconds: u64) -> Limiter {
        Limiter {
            every: seconds,
            last: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
        }
    }

    /// Whether to log now, and then how many lines were left out since the
    /// last.
    pub(crate) fn allow(&self) -> Option<u64> {
        self.allow_at(seconds())
    }

    fn allow_at(&self, now: u64) -> Option<u64> {
        let last = self.last.load(Ordering::Relaxed);
        // A clock that was set back must not silence it for long.
        let due = now.abs_diff(last) >= self.every;
        // Of several threads at once, one logs.
        let mine = due
            && self
                .last
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok();
        if mine {
            return Some(self.skipped.swap(0, Ordering::Relaxed));
        }
        self.skipped.fetch_add(1, Ordering::Relaxed);
        None
    }
}

/// The time, in seconds.
fn seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Something that is tried again and again: whether to say that it fails, and
/// that it works again. Once for each outage, and seldom if it keeps coming
/// and going.
#[derive(Debug)]
pub(crate) struct Outage {
    said: AtomicBool,
    limit: Limiter,
}

impl Outage {
    pub(crate) const fn every(seconds: u64) -> Outage {
        Outage {
            said: AtomicBool::new(false),
            limit: Limiter::every(seconds),
        }
    }

    /// It failed. Whether to log that, and then how many failures were not
    /// logged since the last.
    pub(crate) fn failed(&self) -> Option<u64> {
        self.failed_at(seconds())
    }

    fn failed_at(&self, now: u64) -> Option<u64> {
        if self.said.load(Ordering::Relaxed) {
            return None;
        }
        let skipped = self.limit.allow_at(now)?;
        self.said.store(true, Ordering::Relaxed);
        Some(skipped)
    }

    /// It worked. Whether to log that: only if the log says that it fails.
    pub(crate) fn worked(&self) -> bool {
        self.said.swap(false, Ordering::Relaxed)
    }
}

/// Says when the link to another node comes and goes: once for each outage,
/// however often it is dialed meanwhile. A lost link is routine when a node
/// restarts, so it is a warning only once it lasts.
pub(crate) struct LinkLog {
    node: u64,
    addr: String,
    /// Whether it said that the link is up, and since then not that it is lost.
    up: bool,
    /// Whether it warned of this outage.
    warned: bool,
    down_since: Instant,
}

impl LinkLog {
    /// A node that cannot be reached for this long is worth a warning: longer
    /// than nodes started together take to find each other.
    const UNREACHABLE: Duration = Duration::from_secs(5);
    /// A connection that stands for this long has not been turned away.
    pub(crate) const SETTLED: Duration = Duration::from_secs(1);

    pub(crate) fn new(node: u64, addr: &str) -> LinkLog {
        LinkLog {
            node,
            addr: addr.to_string(),
            up: false,
            warned: false,
            down_since: Instant::now(),
        }
    }

    /// Whether it still has to say that the link is up.
    pub(crate) fn unsettled(&self) -> bool {
        !self.up
    }

    /// The connection has stood for [`LinkLog::SETTLED`].
    pub(crate) fn settled(&mut self) {
        self.up = true;
        self.warned = false;
        tracing::info!(node = self.node, addr = self.addr, "connected to a node");
    }

    /// The connection ended.
    pub(crate) fn lost(&mut self) {
        if self.up {
            self.up = false;
            self.down_since = Instant::now();
            tracing::info!(
                node = self.node,
                addr = self.addr,
                "lost the connection to a node: trying again"
            );
        }
    }

    /// It could not be dialed.
    pub(crate) fn failed(&mut self, e: &std::io::Error) {
        if !self.up && !self.warned && self.down_since.elapsed() >= Self::UNREACHABLE {
            self.warned = true;
            tracing::warn!(
                node = self.node,
                addr = self.addr,
                error = %e,
                "cannot connect to a node: still trying"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-OBS-2
    #[test]
    fn a_limited_line_says_how_many_it_left_out() {
        let l = Limiter::every(10);
        assert_eq!(l.allow_at(1000), Some(0));
        assert_eq!(l.allow_at(1000), None);
        assert_eq!(l.allow_at(1009), None);
        assert_eq!(l.allow_at(1010), Some(2));
        assert_eq!(l.allow_at(1011), None);
        // The clock was set back.
        assert_eq!(l.allow_at(500), Some(1));
    }

    // spec: R-OBS-2
    #[test]
    fn an_outage_is_said_once_and_seldom_if_it_comes_and_goes() {
        let o = Outage::every(10);
        assert!(!o.worked());
        assert_eq!(o.failed_at(1000), Some(0));
        assert_eq!(o.failed_at(1020), None);
        assert!(o.worked());
        assert!(!o.worked());
        // It fails again, soon after a line that said so.
        assert_eq!(o.failed_at(1021), Some(0));
        assert!(o.worked());
        assert_eq!(o.failed_at(1025), None);
        // The log did not say that it failed, so not that it works either.
        assert!(!o.worked());
        assert_eq!(o.failed_at(1031), Some(1));
    }
}
