//! What the engine counts of its own work, for the node's metrics
//! (R-OBS-1). It counts and never times, as it has no clock (R-EXEC-3):
//! whoever runs the background work times it.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Counted since the engine was opened.
#[derive(Default)]
pub(super) struct Stats {
    pub flushed_bytes: AtomicU64,
    pub compacted_bytes: AtomicU64,
    pub write_stalls: AtomicU64,
}

/// [`Stats`] as they were when read, and the block cache's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EngineStats {
    /// Bytes flushes wrote, large values included: each write once.
    pub flushed_bytes: u64,
    /// Bytes compactions wrote again.
    pub compacted_bytes: u64,
    /// Writes that waited for a flush or a compaction ([`super::Lsm::make_room`]).
    pub write_stalls: u64,
    pub cache: CacheStats,
}

/// How the block cache does. Compactions are not counted: they read every
/// block once, whatever is cached.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    /// Bytes it holds now.
    pub bytes: u64,
}

impl Stats {
    pub fn read(&self, cache: CacheStats) -> EngineStats {
        EngineStats {
            flushed_bytes: self.flushed_bytes.load(Relaxed),
            compacted_bytes: self.compacted_bytes.load(Relaxed),
            write_stalls: self.write_stalls.load(Relaxed),
            cache,
        }
    }
}

/// A kind of background work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Work {
    Flush,
    Compaction,
}
