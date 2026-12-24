//! What keeps log lines from repeating (R-OBS-2): a line that load or a
//! lasting fault would repeat is written once in a while, with a count of
//! those left out, and an outage once when it starts and once when it ends.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Limits a line to one every so many seconds.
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
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        self.allow_at(now)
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

/// Says when the link to another node comes and goes: once for each outage,
/// however often it is dialed meanwhile.
pub(crate) struct LinkLog {
    node: u64,
    addr: String,
    /// What it said last, if anything.
    said: Option<bool>,
    down_since: Instant,
}

impl LinkLog {
    /// A node that cannot be reached for this long is worth a line: longer
    /// than nodes started together take to find each other.
    const UNREACHABLE: Duration = Duration::from_secs(5);
    /// A connection that stands for this long has not been turned away.
    pub(crate) const SETTLED: Duration = Duration::from_secs(1);

    pub(crate) fn new(node: u64, addr: &str) -> LinkLog {
        LinkLog {
            node,
            addr: addr.to_string(),
            said: None,
            down_since: Instant::now(),
        }
    }

    /// Whether it still has to say that the link is up.
    pub(crate) fn unsettled(&self) -> bool {
        self.said != Some(true)
    }

    /// The connection has stood for [`LinkLog::SETTLED`].
    pub(crate) fn settled(&mut self) {
        self.said = Some(true);
        tracing::info!(node = self.node, addr = self.addr, "connected to a node");
    }

    /// The connection ended.
    pub(crate) fn lost(&mut self) {
        if self.said == Some(true) {
            self.said = Some(false);
            tracing::warn!(
                node = self.node,
                addr = self.addr,
                "lost the connection to a node: trying again"
            );
        }
    }

    /// It could not be dialed.
    pub(crate) fn failed(&mut self, e: &std::io::Error) {
        if self.said.is_none() && self.down_since.elapsed() >= Self::UNREACHABLE {
            self.said = Some(false);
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
}
