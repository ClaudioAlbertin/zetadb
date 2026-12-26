//! The durable Raft log: the node's only write-ahead log (E-0034), shared
//! by every Raft group on the node (R-STOR-5, E-0078).
//!
//! A sequence of segment files `raft-<id>.log`, each an append-only series
//! of checksummed records, each for one group:
//!
//! ```text
//! record  := len:u32le  crc32c:u32le  kind:u8  group:u64le  body
//!                                     (len = 9 + |body|; kind = 10 + k)
//! ENTRIES := count:u32le  (n:u32le  eraftpb.Entry[n])*    entries i, i+1, ...
//! HARD    := term:u64le  vote:u64le  commit:u64le
//! COMPACT := index:u64le  term:u64le                     entries <= index gone
//! RESET   := index:u64le  term:u64le      all entries gone: a snapshot at index,
//!                                         or nothing left after it to carry
//! STATE   := index:u64le  term:u64le  last:u64le   COMPACT, and entries > last
//!                                                  gone (they were truncated)
//! CONF    := eraftpb.ConfState                      the group's members
//! CONF_AT := index:u64le  placed:u64le  eraftpb.ConfState    the members
//!                                  as of the configuration change at
//!                                  `index`, and the version of the table of
//!                                  placements they follow
//! REPLICA := id:u64le  gone:u64le  the group's replica on this node, and
//!                                  whether it was deleted; what other
//!                                  replicas of the group wrote is void
//! ```
//!
//! Records from before the log was shared have the plain kind (1 to 4) and
//! no group id; they belong to group 1.
//!
//! Recovery replays every segment in order. An ENTRIES record starting at
//! index `i` replaces every entry at or after `i`, so a follower's
//! conflicting suffix is truncated without rewriting files. The last
//! segment may end in a torn record (a crash during a write); recovery cuts
//! the file back to its last valid record. A bad record anywhere else is
//! corruption.
//!
//! Each group's entries above its compaction point are kept in memory, which
//! bounds the log by the compaction policy (see `replica.rs`). A segment is
//! deleted once it holds no entry above any group's compaction point. Every
//! segment starts by restating each group's hard state, compaction point
//! and last index (STATE), and its configuration (CONF), so nothing else
//! in an older segment is needed:
//! not even the record that truncated or reset a group's entries, whose
//! effect STATE repeats. Older segments may then be deleted in any order. One flush makes every group's
//! appends durable together.
//!
//! A group with few entries need not give them up for an old segment to go:
//! they are written again, at the log's end ([`RaftLog::carry`], E-0296). All
//! of them go into one ENTRIES record, which replaces every entry of the
//! group before it. Split over two, a crash between them would leave only
//! the first one's. A COMPACT record after it repeats the compaction point,
//! for a replay that finds some of the older segments gone already. A group
//! with none left, of which old segments hold only a stale tail, writes RESET.
//!
//! A group's configuration, its voters and learners, is data in the log
//! (E-0110): it is given when the group is created and read back from the
//! log on every later start, so the arguments a node is restarted with can
//! never change who votes. A log from before CONF records adopts the
//! configuration it is next opened with, once. CONF_AT also names the
//! index of the change that produced it (0 for none, and for CONF), so
//! replay after a restart does not apply that change, or any before it,
//! a second time (E-0113).
//!
//! The log holds at most one replica of a group, and REPLICA says which
//! (E-0251). Its id is never used again once it is deleted: the record
//! stays, restated in every segment, and only a replica with a higher id can
//! take its place. So a replica that deleted its votes can never vote again,
//! whatever a node is asked to open. Replaying a REPLICA record that names
//! another replica than the one before drops all that came before it, so
//! deleting a replica, and starting another, is one record.
//!
//! A group created with voters starts after an empty snapshot at index 1,
//! term 1 ([`INIT_INDEX`]): a replica that joins it later, with an empty
//! log and no configuration, can then only catch up from a snapshot, which
//! carries the configuration, and never from the first entries alone.
//!
//! Appends become durable asynchronously (E-0048): [`RaftLog::flush`] hands
//! the encoded records to a [`LogWriter`] as a numbered [`LogJob`], and the
//! caller learns from [`LogWriter::completed`] when they are on disk. Jobs
//! complete in order. Everything else (rotation, compaction, snapshot
//! resets) first waits for every job in flight, so it runs as before.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::ops::{Deref, DerefMut, Range};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message as _;
use raft::prelude::{ConfState, Entry, EntryType, HardState};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use zeta_core::vfs::{Vfs, VfsFile};

use zeta_core::crc::crc32c;

/// A segment is closed and a new one started once it reaches this size.
pub const SEGMENT_BYTES: u64 = 64 << 20;
/// Records larger than this are corruption, not data. No larger one is ever
/// written: recovery would take it, and all that follows, for a torn tail.
const MAX_RECORD: usize = i32::MAX as usize;
const HEADER: usize = 8;

const KIND_ENTRIES: u8 = 1;
const KIND_HARD: u8 = 2;
const KIND_COMPACT: u8 = 3;
const KIND_RESET: u8 = 4;
/// A group's compaction point and last index, restated at the start of
/// every segment: replay drops the group's entries outside them.
const KIND_STATE: u8 = 5;
/// A group's configuration; the latest one holds, and every segment
/// restates it.
const KIND_CONF: u8 = 6;
/// A group's configuration and the index of the change that produced it.
const KIND_CONF_AT: u8 = 7;
/// Which replica of the group this node holds, and whether it was deleted:
/// the first of a group's records that every segment restates.
const KIND_REPLICA: u8 = 8;
/// Added to a kind for the same record with a group id after the kind
/// byte. The log writes only these; the plain kinds, from before the log
/// was shared, read as group 1.
const GROUP_KINDS: u8 = 10;

/// Most bytes of entries a group writes again to free old segments
/// ([`RaftLog::carry`]), and that may be on their way to the disk before
/// another group starts to: about a millisecond's work under the log's lock.
const CARRY_BYTES: u64 = 1 << 20;
/// What an entry takes in the log besides its data, about.
const ENTRY_OVERHEAD: u64 = 32;

/// Where a group created with voters starts: after an empty snapshot at
/// this index, in this term (see the module documentation).
pub const INIT_INDEX: u64 = 1;
pub const INIT_TERM: u64 = 1;

/// Produces a snapshot of the state machine as of an index at or after the
/// one given: (that index, the data the Raft snapshot carries).
pub type Snapshotter = Arc<dyn Fn(u64) -> io::Result<(u64, Vec<u8>)> + Send + Sync>;

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn corrupt(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn segment_name(id: u64) -> String {
    format!("raft-{id:016x}.log")
}

fn segment_id(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("raft-")?.strip_suffix(".log")?;
    u64::from_str_radix(hex, 16).ok()
}

/// Encoded records to write at `offset` in `file`, then make durable.
pub struct LogJob {
    pub number: u64,
    pub file: VfsFile,
    pub offset: u64,
    pub data: Vec<u8>,
    /// Where to write zeros, somewhere after `data`: more of the segment's
    /// runway (E-0116).
    pub zeros: Range<u64>,
}

/// How far ahead of the records a segment is zero-filled (E-0116). An
/// fdatasync that must also record a larger file, or newly allocated
/// blocks, costs two to three times one into space already written:
/// 1.7 ms against 0.7 ms for 16 KiB on ext4 and btrfs alike. The runway
/// is extended to this length once less than half of it is left, so one
/// sync in about every half MiB of records pays for the metadata.
pub const RUNWAY: u64 = 1 << 20;

static ZEROS: [u8; 64 << 10] = [0; 64 << 10];

impl LogJob {
    /// Write the records, and the zeros after them, without making them
    /// durable.
    pub fn write(&self) -> io::Result<()> {
        self.file.write(self.offset, &self.data)?;
        self.write_zeros()
    }

    /// Write only the zeros.
    pub fn write_zeros(&self) -> io::Result<()> {
        let mut at = self.zeros.start;
        while at < self.zeros.end {
            let n = (self.zeros.end - at).min(ZEROS.len() as u64);
            self.file.write(at, &ZEROS[..n as usize])?;
            at += n;
        }
        Ok(())
    }
}

/// Runs [`LogJob`]s in the order they are submitted.
pub trait LogWriter: Send + Sync {
    fn submit(&self, job: LogJob) -> io::Result<()>;
    /// Return once every submitted job is durable.
    fn wait_all(&self) -> io::Result<()>;
    /// Return once job `job`, and so every one before it, is durable. A
    /// writer whose jobs come from other threads must not also wait for
    /// those submitted meanwhile, which may never end.
    fn wait_for(&self, job: u64) -> io::Result<()>;
    /// The number of the last durable job (all before it are durable too).
    /// An error means a job failed: the log is unusable.
    fn completed(&self) -> io::Result<u64>;
    /// The number of the last job that counts as held for acknowledgements:
    /// with `Ack::Memory` (E-0189), the last submitted, still only in this
    /// process's memory. At least [`LogWriter::completed`]. Writers that
    /// count only durable jobs report the same number.
    fn written(&self) -> io::Result<u64> {
        self.completed()
    }

    /// Jobs written but not yet durable, and the most the writer lets
    /// that reach before it waits for the disk: debt for write pacing
    /// (R-LAT-4, E-0188). Writers that make each job durable as they
    /// write it have none.
    fn lag(&self) -> (u64, u64) {
        (0, 0)
    }
}

/// Runs each job at once, on the caller's thread: the log is durable when
/// [`RaftLog::flush`] returns.
#[derive(Default)]
pub struct InlineWriter {
    done: std::sync::atomic::AtomicU64,
}

impl LogWriter for InlineWriter {
    fn submit(&self, job: LogJob) -> io::Result<()> {
        job.write()?;
        job.file.sync_data()?;
        self.done
            .store(job.number, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    fn wait_all(&self) -> io::Result<()> {
        Ok(())
    }

    fn wait_for(&self, _: u64) -> io::Result<()> {
        Ok(())
    }

    fn completed(&self) -> io::Result<u64> {
        Ok(self.done.load(std::sync::atomic::Ordering::Acquire))
    }
}

/// A closed segment, and the highest entry index it holds for each group.
struct Closed {
    id: u64,
    max_index: BTreeMap<u64, u64>,
}

/// A group whose entries were written again and are not yet known to be
/// durable there.
struct Carried {
    group: u64,
    job: u64,
    /// The segment that holds them now: older ones need not.
    segment: u64,
    bytes: u64,
}

/// What a group is to do about the shared log's size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pin {
    /// Nothing: the log is within its limit, or other groups keep it long.
    None,
    /// Write its few entries again, at the log's end ([`RaftLog::carry`]).
    Carry,
    /// Compact: it has too many entries for that.
    Compact,
}

/// One Raft group's part of the log.
#[derive(Default)]
struct Group {
    /// The replica this node holds, or held if `gone`; 0 for none yet, and
    /// in a log from before REPLICA records.
    replica: u64,
    gone: bool,
    hard: HardState,
    /// The compaction point: entries up to here are gone.
    snap_index: u64,
    snap_term: u64,
    /// Entries `snap_index + 1 ..= last()`.
    entries: VecDeque<Entry>,
    entry_bytes: u64,
    /// The group's members. `None` only while a log from before CONF
    /// records is opened, until [`RaftLog::group`] adopts one.
    conf: Option<ConfState>,
    /// The index of the configuration change `conf` reflects, 0 if none.
    conf_index: u64,
    /// The version of the range's entry in the table of placements that
    /// `conf` follows (R-PART-7), 0 if none.
    conf_placed: u64,
}

impl Group {
    fn last(&self) -> u64 {
        self.snap_index + self.entries.len() as u64
    }

    /// About what the group's entries take in the log.
    fn log_bytes(&self) -> u64 {
        self.entry_bytes + ENTRY_OVERHEAD * self.entries.len() as u64
    }

    fn last_term(&self) -> u64 {
        self.entries.back().map_or(self.snap_term, |e| e.term)
    }

    fn is_joint(&self) -> bool {
        let conf = self.conf.as_ref();
        conf.is_some_and(|c| !c.voters_outgoing.is_empty())
    }

    fn entry(&self, index: u64) -> &Entry {
        &self.entries[(index - self.snap_index - 1) as usize]
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        if idx == self.snap_index {
            return Ok(self.snap_term);
        }
        if idx < self.snap_index {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if idx > self.last() {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        Ok(self.entry(idx).term)
    }
}

/// What a group's log holds, to be read without the lock of the node's log:
/// a replica asks on every pass, and with many ranges their threads would
/// spend most of an idle node's time on that lock (E-0279). Only the replica
/// that owns the group changes it, so it always reads what it last wrote.
#[derive(Default)]
struct Summary {
    snap_index: AtomicU64,
    last: AtomicU64,
    /// The term of the entry at `last`.
    last_term: AtomicU64,
    entry_bytes: AtomicU64,
    replica: AtomicU64,
    gone: AtomicBool,
    joint: AtomicBool,
    conf_index: AtomicU64,
    conf_placed: AtomicU64,
}

impl Summary {
    fn publish(&self, g: &Group) {
        self.snap_index.store(g.snap_index, Ordering::Release);
        self.last.store(g.last(), Ordering::Release);
        self.last_term.store(g.last_term(), Ordering::Release);
        self.entry_bytes.store(g.entry_bytes, Ordering::Release);
        self.replica.store(g.replica, Ordering::Release);
        self.gone.store(g.gone, Ordering::Release);
        self.joint.store(g.is_joint(), Ordering::Release);
        self.conf_index.store(g.conf_index, Ordering::Release);
        self.conf_placed.store(g.conf_placed, Ordering::Release);
    }
}

/// A group being changed: its [`Summary`] follows when this is dropped.
struct GroupMut<'a> {
    group: &'a mut Group,
    summary: &'a Summary,
}

impl Deref for GroupMut<'_> {
    type Target = Group;
    fn deref(&self) -> &Group {
        self.group
    }
}

impl DerefMut for GroupMut<'_> {
    fn deref_mut(&mut self) -> &mut Group {
        self.group
    }
}

impl Drop for GroupMut<'_> {
    fn drop(&mut self) {
        self.summary.publish(self.group);
    }
}

/// The node's log, shared by every Raft group on it (R-STOR-5): one series
/// of segments, so one fsync makes every group's appends durable. Each
/// group reads and writes its part through a [`RaftLog`].
pub struct LogStore {
    vfs: Arc<dyn Vfs>,
    file: VfsFile,
    file_id: u64,
    file_len: u64,
    /// How far the current segment is zero-filled.
    zeroed_to: u64,
    /// Highest entry index written to the current segment, per group.
    file_max_index: BTreeMap<u64, u64>,
    segment_bytes: u64,
    closed: Vec<Closed>,
    /// The length of `closed`, to be read without the lock.
    closed_count: Arc<AtomicU64>,
    /// Encoded records not yet written.
    pending: Vec<u8>,
    groups: BTreeMap<u64, Group>,
    /// Of the groups that have a [`RaftLog`].
    summaries: BTreeMap<u64, Arc<Summary>>,
    writer: Arc<dyn LogWriter>,
    /// The number of the last job submitted.
    submitted: u64,
    /// While a flush would do nothing, the number it returns, `submitted`,
    /// and otherwise [`UNSETTLED`]: a replica flushes after every message,
    /// also those that wrote nothing, and need not lock the log for that. A
    /// compaction or carried entries not yet durable, or a full segment, leave
    /// a flush work.
    settled: Arc<AtomicU64>,
    /// The job holding the latest compaction record, if segments may be
    /// dead once it is durable: a segment is deleted only after the record
    /// that makes its entries unneeded is on disk.
    compacted_in: Option<u64>,
    /// Groups whose entries are being written again, in the order of their
    /// jobs: at most one of each.
    carried: VecDeque<Carried>,
}

/// See [`LogStore::settled`]. No job gets this number.
const UNSETTLED: u64 = u64::MAX;

/// A [`LogStore`] shared by the groups of one node.
pub type SharedLog = Arc<Mutex<LogStore>>;

impl LogStore {
    /// Open the log in `vfs`, recovering every group it holds.
    pub fn open(
        vfs: Arc<dyn Vfs>,
        segment_bytes: u64,
        writer: Arc<dyn LogWriter>,
    ) -> io::Result<SharedLog> {
        let mut ids: Vec<u64> = vfs.list()?.iter().filter_map(|n| segment_id(n)).collect();
        ids.sort_unstable();
        let mut st: BTreeMap<u64, Replay> = BTreeMap::new();
        let mut closed = Vec::with_capacity(ids.len());
        for (i, &id) in ids.iter().enumerate() {
            let last = i + 1 == ids.len();
            let max_index = replay_segment(&mut st, &*vfs, id, last)?;
            closed.push(Closed { id, max_index });
        }
        for c in &mut closed {
            // Entries of a replica that was replaced since.
            c.max_index
                .retain(|g, _| st.get(g).is_none_or(|r| r.since <= c.id));
        }
        let mut groups = BTreeMap::new();
        for (g, r) in st {
            if let Some(gap) = r.gap {
                return Err(corrupt(format!(
                    "group {g}: the log has a gap before index {}",
                    gap + 1
                )));
            }
            groups.insert(
                g,
                Group {
                    replica: r.replica,
                    gone: r.gone,
                    hard: r.hard,
                    snap_index: r.snap_index,
                    snap_term: r.snap_term,
                    entry_bytes: r.entries.iter().map(|e| e.data.len() as u64).sum(),
                    entries: r.entries,
                    conf: r.conf,
                    conf_index: r.conf_index,
                    conf_placed: r.conf_placed,
                },
            );
        }
        let file_id = ids.last().map_or(1, |l| l + 1);
        let file = vfs.open(&segment_name(file_id))?;
        let mut log = LogStore {
            vfs,
            file,
            file_id,
            file_len: 0,
            zeroed_to: 0,
            file_max_index: BTreeMap::new(),
            segment_bytes,
            closed_count: Arc::new(AtomicU64::new(closed.len() as u64)),
            closed,
            pending: Vec::with_capacity(1 << 20),
            groups,
            summaries: BTreeMap::new(),
            submitted: writer.completed()?,
            settled: Arc::new(AtomicU64::new(UNSETTLED)),
            compacted_in: None,
            carried: VecDeque::new(),
            writer,
        };
        // Start every run in a fresh segment that restates the state, so
        // older segments are never written again.
        log.restate();
        log.sync()?;
        log.vfs.sync_dir()?;
        Ok(Arc::new(Mutex::new(log)))
    }

    /// The groups the log holds.
    pub fn groups(&self) -> Vec<u64> {
        self.groups.keys().copied().collect()
    }

    fn group(&self, g: u64) -> &Group {
        // Invariant: a RaftLog exists only for a group it created.
        self.groups.get(&g).expect("the group exists")
    }

    fn group_mut(&mut self, g: u64) -> GroupMut<'_> {
        // Invariant: a RaftLog exists only for a group it created, and with
        // it the group's summary.
        GroupMut {
            group: self.groups.get_mut(&g).expect("the group exists"),
            summary: self.summaries.get(&g).expect("the group has a summary"),
        }
    }

    /// The number of the last job submitted.
    pub fn last_job(&self) -> u64 {
        self.submitted
    }

    /// Start making everything appended so far, by any group, durable.
    /// Returns the number of the job that covers it ([`LogWriter::completed`]
    /// reaches it once it is durable); with nothing to write, the last job
    /// submitted.
    pub fn flush(&mut self) -> io::Result<u64> {
        self.remove_compacted()?;
        let job = self.submit()?;
        if self.file_len >= self.segment_bytes {
            // The next segment is created only once this one is wholly
            // durable, so only the last segment can end in a torn record.
            self.writer.wait_all()?;
            // Every compaction record is durable now: delete what they
            // freed, even if newer compactions kept `compacted_in` from
            // ever being durable when checked.
            self.compacted_in = None;
            self.settle_carried(self.submitted);
            self.remove_dead_segments()?;
            self.rotate()?;
        }
        if self.pending.is_empty()
            && self.compacted_in.is_none()
            && self.carried.is_empty()
            && self.file_len < self.segment_bytes
        {
            self.settled.store(self.submitted, Ordering::Release);
        }
        Ok(job)
    }

    /// Hand what is pending to the writer, in the current segment.
    fn submit(&mut self) -> io::Result<u64> {
        if self.pending.is_empty() {
            return Ok(self.submitted);
        }
        self.submitted += 1;
        let data = std::mem::replace(&mut self.pending, Vec::with_capacity(64 << 10));
        let len = data.len() as u64;
        let end = self.file_len + len;
        // Small segments (the simulator's) get a runway to scale.
        let runway = RUNWAY.min(self.segment_bytes / 4).max(1);
        let zeros = if end + runway / 2 > self.zeroed_to {
            // Only what is not zero yet.
            let from = end.max(self.zeroed_to);
            self.zeroed_to = end + runway;
            from..self.zeroed_to
        } else {
            end..end
        };
        self.writer.submit(LogJob {
            number: self.submitted,
            file: self.file.clone(),
            offset: self.file_len,
            data,
            zeros,
        })?;
        self.file_len = end;
        Ok(self.submitted)
    }

    /// Write everything appended so far and make it durable.
    pub fn sync(&mut self) -> io::Result<()> {
        self.flush()?;
        self.writer.wait_all()
    }

    fn count_closed(&self) {
        let n = self.closed.len() as u64;
        self.closed_count.store(n, Ordering::Release);
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.closed.push(Closed {
            id: self.file_id,
            max_index: std::mem::take(&mut self.file_max_index),
        });
        self.count_closed();
        self.file_id += 1;
        self.file = self.vfs.open(&segment_name(self.file_id))?;
        self.file_len = 0;
        self.zeroed_to = 0;
        self.restate();
        // Not `sync`: a restatement larger than a segment must not rotate
        // again (and again).
        self.submit()?;
        self.writer.wait_all()?;
        self.vfs.sync_dir()
    }

    /// Record every group's hard state and compaction point.
    fn restate(&mut self) {
        let ids = self.groups();
        for g in ids {
            self.push_replica(g);
            self.push_hard(g);
            self.push_conf(g);
            let (index, term, last) = {
                let gr = self.group(g);
                (gr.snap_index, gr.snap_term, gr.last())
            };
            let start = self.begin_record(KIND_STATE, g);
            for v in [index, term, last] {
                self.pending.extend_from_slice(&v.to_le_bytes());
            }
            self.end_record(start);
        }
    }

    /// Whether group `g` has an entry in the oldest closed segment while
    /// the closed segments hold more than `limit` bytes: that segment, and
    /// so every later one, stays on disk for its sake (E-0085).
    fn pins_oldest(&self, g: u64, limit: u64) -> bool {
        let Some(oldest) = self.closed.first() else {
            return false;
        };
        if self.closed.len() as u64 <= limit / self.segment_bytes {
            return false;
        }
        let snap = self.groups.get(&g).map_or(u64::MAX, |gr| gr.snap_index);
        oldest.max_index.get(&g).is_some_and(|m| *m > snap)
    }

    /// Whether group `g`'s entries are few enough to write them again. All
    /// groups' together then stay within half of `limit`, so they never keep
    /// the log above it, and at most half of what the log writes is this.
    fn carries(&self, g: u64, limit: u64) -> bool {
        // Never 0: `g` is a group.
        let share = limit / 2 / self.groups.len().max(1) as u64;
        self.group(g).log_bytes() <= share.min(CARRY_BYTES).min(self.segment_bytes)
    }

    /// Entries written again up to job `done` are durable: the segments
    /// before need not keep them. Returns whether there were any.
    fn settle_carried(&mut self, done: u64) -> bool {
        let mut any = false;
        while let Some(c) = self.carried.pop_front_if(|c| c.job <= done) {
            for old in self.closed.iter_mut().filter(|s| s.id < c.segment) {
                old.max_index.remove(&c.group);
            }
            any = true;
        }
        any
    }

    /// Once the records that make entries in old segments unneeded are
    /// durable (the latest compaction, entries written again), delete the
    /// segments left with nothing anyone needs.
    fn remove_compacted(&mut self) -> io::Result<()> {
        if self.compacted_in.is_none() && self.carried.is_empty() {
            return Ok(());
        }
        let done = self.writer.completed()?;
        let mut freed = self.settle_carried(done);
        if self.compacted_in.is_some_and(|job| done >= job) {
            self.compacted_in = None;
            freed = true;
        }
        // While a compaction is not durable, groups' compaction points are
        // ahead of the disk, and tell nothing of what it still needs.
        if freed && self.compacted_in.is_none() {
            self.remove_dead_segments()?;
        }
        Ok(())
    }

    /// Delete closed segments that hold nothing any group still needs: no
    /// entry above its compaction point. Every segment restates each
    /// group's hard state, so only entries keep a segment alive.
    fn remove_dead_segments(&mut self) -> io::Result<()> {
        let before = self.closed.len();
        let mut i = 0;
        while i < self.closed.len() {
            let live = self.closed[i]
                .max_index
                .iter()
                .any(|(g, max)| self.groups.get(g).is_some_and(|gr| *max > gr.snap_index));
            if live {
                i += 1;
            } else {
                let c = self.closed.remove(i);
                self.vfs.remove(&segment_name(c.id))?;
            }
        }
        if self.closed.len() != before {
            self.count_closed();
            self.vfs.sync_dir()?;
        }
        Ok(())
    }

    fn begin_record(&mut self, kind: u8, group: u64) -> usize {
        self.settled.store(UNSETTLED, Ordering::Release);
        let start = self.pending.len();
        self.pending.extend_from_slice(&[0; HEADER]);
        self.pending.push(kind + GROUP_KINDS);
        self.pending.extend_from_slice(&group.to_le_bytes());
        start
    }

    fn end_record(&mut self, start: usize) {
        let body = &self.pending[start + HEADER..];
        // Invariant: the server keeps an entry, a batch and one request, to
        // less than this (`zeta_proto::max_request_bytes`), and a record of
        // several entries is about a segment.
        assert!(body.len() <= MAX_RECORD, "a log record of {}", body.len());
        let len = body.len() as u32;
        let crc = crc32c(body);
        self.pending[start..start + 4].copy_from_slice(&len.to_le_bytes());
        self.pending[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
    }

    fn push_replica(&mut self, g: u64) {
        let (id, gone) = {
            let gr = self.group(g);
            (gr.replica, gr.gone)
        };
        if id == 0 {
            return;
        }
        let start = self.begin_record(KIND_REPLICA, g);
        for v in [id, u64::from(gone)] {
            self.pending.extend_from_slice(&v.to_le_bytes());
        }
        self.end_record(start);
    }

    fn push_hard(&mut self, g: u64) {
        let hard = self.group(g).hard;
        let start = self.begin_record(KIND_HARD, g);
        for v in [hard.term, hard.vote, hard.commit] {
            self.pending.extend_from_slice(&v.to_le_bytes());
        }
        self.end_record(start);
    }

    fn push_conf(&mut self, g: u64) {
        let (conf, index, placed) = {
            let gr = self.group(g);
            (gr.conf.clone(), gr.conf_index, gr.conf_placed)
        };
        let Some(conf) = conf else {
            return;
        };
        let start = self.begin_record(KIND_CONF_AT, g);
        self.pending.extend_from_slice(&index.to_le_bytes());
        self.pending.extend_from_slice(&placed.to_le_bytes());
        // Invariant: encoding a message into a Vec cannot fail.
        conf.encode(&mut self.pending).expect("ConfState encodes");
        self.end_record(start);
    }

    /// One record of `entries`, which are contiguous.
    fn push_entries<'a>(
        &mut self,
        g: u64,
        entries: impl ExactSizeIterator<Item = &'a Entry>,
    ) -> io::Result<()> {
        let start = self.begin_record(KIND_ENTRIES, g);
        self.pending
            .extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for e in entries {
            let len_at = self.pending.len();
            self.pending.extend_from_slice(&[0; 4]);
            e.encode(&mut self.pending).map_err(io_err)?;
            let n = (self.pending.len() - len_at - 4) as u32;
            self.pending[len_at..len_at + 4].copy_from_slice(&n.to_le_bytes());
        }
        self.end_record(start);
        Ok(())
    }

    fn push_compact(&mut self, g: u64) {
        self.push_point(KIND_COMPACT, g);
    }

    fn push_reset(&mut self, g: u64) {
        self.push_point(KIND_RESET, g);
    }

    /// A record of the group's compaction point.
    fn push_point(&mut self, kind: u8, g: u64) {
        let (index, term) = {
            let gr = self.group(g);
            (gr.snap_index, gr.snap_term)
        };
        let start = self.begin_record(kind, g);
        for v in [index, term] {
            self.pending.extend_from_slice(&v.to_le_bytes());
        }
        self.end_record(start);
    }
}

/// One Raft group's view of the node's shared log: what raft-rs reads as
/// its [`Storage`], and where the replica appends.
pub struct RaftLog {
    log: SharedLog,
    group: u64,
    summary: Arc<Summary>,
    writer: Arc<dyn LogWriter>,
    /// See [`LogStore::settled`].
    settled: Arc<AtomicU64>,
    /// Of the node's log: its closed segments, and the size of one.
    closed_count: Arc<AtomicU64>,
    segment_bytes: u64,
    snapshotter: Option<Snapshotter>,
}

impl RaftLog {
    /// Open the log in `vfs` for a single group (group 1). `conf` is the
    /// group's configuration if the log does not hold one yet.
    pub fn open(vfs: Arc<dyn Vfs>, conf: ConfState) -> io::Result<RaftLog> {
        Self::open_with(vfs, conf, SEGMENT_BYTES, Arc::new(InlineWriter::default()))
    }

    /// [`RaftLog::open`] with a different segment size (tests use small
    /// segments to exercise rotation) and writer.
    pub fn open_with(
        vfs: Arc<dyn Vfs>,
        conf: ConfState,
        segment_bytes: u64,
        writer: Arc<dyn LogWriter>,
    ) -> io::Result<RaftLog> {
        let log = LogStore::open(vfs, segment_bytes, writer)?;
        Self::group(log, 1, conf)
    }

    /// Another handle on the same group.
    pub fn handle(&self) -> RaftLog {
        RaftLog {
            log: self.log.clone(),
            group: self.group,
            summary: self.summary.clone(),
            writer: self.writer.clone(),
            settled: self.settled.clone(),
            closed_count: self.closed_count.clone(),
            segment_bytes: self.segment_bytes,
            snapshotter: self.snapshotter.clone(),
        }
    }

    /// Group `group`'s part of `log`, created empty (and durably) if the
    /// log does not hold it yet. `bootstrap` is its configuration if the log
    /// holds none: when it is created, or from before CONF records. Once
    /// the log holds one, `bootstrap` is ignored (E-0110). A new group
    /// starts at index 0.
    pub fn group(log: SharedLog, group: u64, bootstrap: ConfState) -> io::Result<RaftLog> {
        Self::open_group(log, group, 0, bootstrap, false)
    }

    /// [`RaftLog::group`] for replica `id`, 0 if the node holds none of the
    /// group: a group it creates with voters (founding it) starts after
    /// [`INIT_INDEX`]; one it creates without (to join an existing group)
    /// starts at 0, so that it can only catch up from a snapshot (E-0113).
    /// Once the log holds a replica of the group, or did, `id` is ignored
    /// like `bootstrap`: see [`RaftLog::replica`].
    pub fn found(log: SharedLog, group: u64, id: u64, bootstrap: ConfState) -> io::Result<RaftLog> {
        Self::open_group(log, group, id, bootstrap, true)
    }

    fn open_group(
        log: SharedLog,
        group: u64,
        id: u64,
        bootstrap: ConfState,
        found: bool,
    ) -> io::Result<RaftLog> {
        let opened = {
            // Invariant (every lock of the log): a panic while holding it
            // stops the replica thread, which owns every handle.
            let mut l = log.lock().expect("log lock poisoned");
            match l.groups.entry(group) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    let founding = found && !bootstrap.voters.is_empty();
                    let mut gr = Group {
                        replica: id,
                        conf: Some(bootstrap),
                        ..Group::default()
                    };
                    if founding {
                        gr.snap_index = INIT_INDEX;
                        gr.snap_term = INIT_TERM;
                        gr.hard.term = INIT_TERM;
                        gr.hard.commit = INIT_INDEX;
                    }
                    v.insert(gr);
                    l.push_replica(group);
                    l.push_hard(group);
                    l.push_conf(group);
                    l.push_compact(group);
                    l.sync()?;
                }
                std::collections::btree_map::Entry::Occupied(mut o) => {
                    let gr = o.get_mut();
                    let (named, conf) = (gr.replica != 0 || id == 0, gr.conf.is_some());
                    if !named {
                        gr.replica = id;
                    }
                    if !conf {
                        gr.conf = Some(bootstrap);
                    }
                    if !named {
                        l.push_replica(group);
                    }
                    if !conf {
                        l.push_conf(group);
                    }
                    if !(named && conf) {
                        l.sync()?;
                    }
                }
            }
            let summary = l.summaries.entry(group).or_default().clone();
            summary.publish(l.group(group));
            RaftLog {
                log: log.clone(),
                group,
                summary,
                writer: l.writer.clone(),
                settled: l.settled.clone(),
                closed_count: l.closed_count.clone(),
                segment_bytes: l.segment_bytes,
                snapshotter: None,
            }
        };
        Ok(opened)
    }

    /// The replica of the group this node holds, and whether it was deleted:
    /// then it is the newest one the node held. 0 if there was none yet.
    pub fn replica(&self) -> (u64, bool) {
        let s = &self.summary;
        (
            s.replica.load(Ordering::Acquire),
            s.gone.load(Ordering::Acquire),
        )
    }

    /// Delete this node's replica of the group, durably: its entries, its
    /// members, and its term and vote. Its id is never taken up again.
    pub fn retire(&mut self) -> io::Result<()> {
        let id = self.replica().0;
        self.replace(id, true)
    }

    /// Take up a new replica of the group, durably: empty, and to join the
    /// group with a snapshot. Its id must be higher than that of any
    /// replica the node held.
    pub fn assign(&mut self, id: u64) -> io::Result<()> {
        let (held, gone) = self.replica();
        // Invariant: the caller checked both; a node with two replicas of a
        // group, or one that forgot its votes, could elect two leaders.
        assert!(
            id > held && (gone || held == 0),
            "replica {id} cannot follow {held} (gone: {gone})"
        );
        self.replace(id, false)
    }

    fn replace(&mut self, replica: u64, gone: bool) -> io::Result<()> {
        let g = self.group;
        let mut l = self.lock();
        *l.group_mut(g) = Group {
            replica,
            gone,
            conf: Some(ConfState::default()),
            ..Group::default()
        };
        // Replay starts the group afresh at this record: nothing else needs
        // writing with it.
        l.push_replica(g);
        l.sync()?;
        // Older segments hold only what the record voids.
        for c in &mut l.closed {
            c.max_index.remove(&g);
        }
        l.file_max_index.remove(&g);
        l.remove_dead_segments()
    }

    /// The group's configuration: its voters and learners.
    pub fn conf_state(&self) -> ConfState {
        // Invariant: `group` gave the group a configuration.
        self.lock()
            .group(self.group)
            .conf
            .clone()
            .expect("the group has a configuration")
    }

    /// Whether the configuration is a joint one, between two sets of voters.
    pub fn is_joint(&self) -> bool {
        self.summary.joint.load(Ordering::Acquire)
    }

    /// The index of the configuration change the configuration reflects,
    /// 0 if none: replay must not apply that change, or one before it,
    /// again.
    pub fn conf_index(&self) -> u64 {
        self.summary.conf_index.load(Ordering::Acquire)
    }

    /// The version of the range's entry in the table of placements that the
    /// configuration follows, 0 if none.
    pub fn conf_placed(&self) -> u64 {
        self.summary.conf_placed.load(Ordering::Acquire)
    }

    /// Record a new configuration, as of the configuration change at
    /// `index` (or a snapshot's), that follows version `placed` of the
    /// range's placement. Not durable until a flush. The index may
    /// be lower than before: a snapshot's configuration can be older than
    /// one this replica was given early (E-0252), and the changes between
    /// the two are then applied again.
    pub fn set_conf_state(&mut self, conf: ConfState, index: u64, placed: u64) {
        let mut l = self.lock();
        let mut gr = l.group_mut(self.group);
        gr.conf = Some(conf);
        gr.conf_index = index;
        gr.conf_placed = placed;
        drop(gr);
        l.push_conf(self.group);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LogStore> {
        self.log.lock().expect("log lock poisoned")
    }

    pub fn set_snapshotter(&mut self, s: Snapshotter) {
        self.snapshotter = Some(s);
    }

    /// Replace this group's log with a snapshot point: every entry is gone
    /// and the log continues after `index`. The state machine must already
    /// hold the snapshot durably.
    pub fn apply_snapshot(&mut self, index: u64, term: u64) -> io::Result<()> {
        let g = self.group;
        let mut l = self.lock();
        let mut gr = l.group_mut(g);
        gr.entries.clear();
        gr.entry_bytes = 0;
        gr.snap_index = index;
        gr.snap_term = term;
        gr.hard.commit = gr.hard.commit.max(index);
        drop(gr);
        l.push_reset(g);
        l.push_hard(g);
        l.sync()?;
        // Older segments hold nothing of this group's that replay would
        // keep: the reset record, now durable, supersedes them.
        for c in &mut l.closed {
            c.max_index.remove(&g);
        }
        l.file_max_index.remove(&g);
        l.remove_dead_segments()
    }

    pub fn hard_state(&self) -> HardState {
        self.lock().group(self.group).hard
    }

    pub fn first(&self) -> u64 {
        self.snap_index() + 1
    }

    pub fn last(&self) -> u64 {
        self.summary.last.load(Ordering::Acquire)
    }

    /// The last change of the members that another one follows, 0 if none. It
    /// is committed, whatever the commit index says: a leader proposes a change
    /// only once it has applied the one before (E-0269).
    pub fn followed_conf_change(&self) -> u64 {
        let l = self.lock();
        let changes = l.group(self.group).entries.iter().rev();
        let mut changes = changes.filter(|e| e.get_entry_type() != EntryType::EntryNormal);
        changes.nth(1).map_or(0, |e| e.index)
    }

    /// Whether an entry after `applied`, up to `to`, changes the members.
    pub fn changes_members(&self, applied: u64, to: u64) -> bool {
        let l = self.lock();
        let gr = l.group(self.group);
        let (from, to) = (applied.max(gr.snap_index) + 1, to.min(gr.last()));
        (from..=to).any(|i| gr.entry(i).get_entry_type() != EntryType::EntryNormal)
    }

    pub fn snap_index(&self) -> u64 {
        self.summary.snap_index.load(Ordering::Acquire)
    }

    /// Bytes of entry payload this group holds (in memory and in live
    /// segments).
    pub fn entry_bytes(&self) -> u64 {
        self.summary.entry_bytes.load(Ordering::Acquire)
    }

    /// Append `ents`, replacing any existing entries at or after the first
    /// one's index. Not durable until a flush.
    pub fn append(&mut self, ents: &[Entry]) -> io::Result<()> {
        let Some(first) = ents.first() else {
            return Ok(());
        };
        let g = self.group;
        let at = first.index;
        let mut l = self.lock();
        let mut gr = l.group_mut(g);
        // Invariant: Raft never rewrites committed entries, and we compact
        // only applied (so committed) entries.
        assert!(
            at > gr.snap_index && at <= gr.last() + 1,
            "append at {at} outside ({}, {}]",
            gr.snap_index,
            gr.last() + 1
        );
        while gr.last() >= at {
            let e = gr.entries.pop_back().expect("last() >= at > snap_index");
            gr.entry_bytes -= e.data.len() as u64;
        }
        drop(gr);
        for (i, e) in ents.iter().enumerate() {
            assert_eq!(e.index, at + i as u64, "entries must be contiguous");
        }
        // Records of at most about a segment, or of one entry.
        let most = l.segment_bytes as usize;
        let mut rest = ents;
        while !rest.is_empty() {
            let mut bytes = 0;
            let fits = rest.iter().take_while(|e| {
                bytes += e.data.len();
                bytes <= most
            });
            let (record, later) = rest.split_at(fits.count().max(1));
            rest = later;
            l.push_entries(g, record.iter())?;
        }
        let mut gr = l.group_mut(g);
        for e in ents {
            gr.entry_bytes += e.data.len() as u64;
            gr.entries.push_back(e.clone());
        }
        let last = gr.last();
        drop(gr);
        let m = l.file_max_index.entry(g).or_default();
        *m = (*m).max(last);
        Ok(())
    }

    /// Record the term and vote (and commit index). Not durable until a
    /// flush.
    pub fn set_hard_state(&mut self, hs: HardState) {
        let mut l = self.lock();
        l.group_mut(self.group).hard = hs;
        l.push_hard(self.group);
    }

    /// Advance the commit index in memory only. Losing it in a crash is
    /// harmless: it is restored from the state machine's applied index or
    /// relearned from the leader.
    pub fn set_commit(&mut self, commit: u64) {
        self.lock().group_mut(self.group).hard.commit = commit;
    }

    /// Start making everything appended so far durable, every group's
    /// appends included. See [`LogStore::flush`].
    pub fn flush(&mut self) -> io::Result<u64> {
        match self.settled.load(Ordering::Acquire) {
            UNSETTLED => self.lock().flush(),
            job => Ok(job),
        }
    }

    /// Write everything appended so far and make it durable.
    pub fn sync(&mut self) -> io::Result<()> {
        self.lock().sync()
    }

    /// The log's writer.
    pub fn writer(&self) -> &dyn LogWriter {
        &*self.writer
    }

    /// Discard this group's entries up to `index`, which the caller has
    /// made durable elsewhere (a state machine checkpoint), and delete
    /// segments that hold nothing any group needs.
    pub fn compact(&mut self, index: u64) -> io::Result<()> {
        let g = self.group;
        let mut l = self.lock();
        let mut gr = l.group_mut(g);
        if index <= gr.snap_index {
            return Ok(());
        }
        assert!(index <= gr.last(), "compact past the end of the log");
        gr.snap_term = gr.entry(index).term;
        while gr.snap_index < index {
            let e = gr.entries.pop_front().expect("index <= last");
            gr.entry_bytes -= e.data.len() as u64;
            gr.snap_index += 1;
        }
        drop(gr);
        l.push_compact(g);
        // No fsync of its own: the record goes with the writer's next one,
        // shared with every other range's appends and compactions (T-030),
        // and the segments it frees are deleted once it is durable.
        let job = l.submit()?;
        l.compacted_in = Some(job);
        l.remove_compacted()
    }

    pub fn term(&self, idx: u64) -> raft::Result<u64> {
        // The last entry's is what an idle leader and its followers ask for.
        if idx == self.last() {
            return Ok(self.summary.last_term.load(Ordering::Acquire));
        }
        self.lock().group(self.group).term(idx)
    }

    /// Whether this group keeps the shared log's oldest segment alive
    /// while the log holds more than `limit` bytes of closed segments.
    pub fn pins_oldest_segment(&self, limit: u64) -> bool {
        self.over(limit) && self.lock().pins_oldest(self.group, limit)
    }

    /// Asked on every pass, and nearly always the log is short.
    fn over(&self, limit: u64) -> bool {
        self.closed_count.load(Ordering::Acquire) > limit / self.segment_bytes
    }

    /// What this group is to do for the shared log to stay within `limit`
    /// bytes of closed segments.
    pub fn pin(&self, limit: u64) -> Pin {
        if !self.over(limit) {
            return Pin::None;
        }
        let l = self.lock();
        if !l.pins_oldest(self.group, limit) {
            Pin::None
        } else if l.carries(self.group, limit) {
            Pin::Carry
        } else {
            Pin::Compact
        }
    }

    /// Write this group's entries again, at the log's end, so that older
    /// segments can go without a compaction: a follower that still needs the
    /// entries then gets them, and no snapshot. For a group that [`Pin::Carry`]
    /// names. Does nothing while enough is on its way already (R-LAT-3): the
    /// group asks again on its next pass.
    pub fn carry(&mut self) -> io::Result<()> {
        let g = self.group;
        let mut l = self.lock();
        // What was on its way may have arrived: an idle node flushes nothing,
        // and would not notice.
        l.remove_compacted()?;
        let snap = l.group(g).snap_index;
        let holds = |c: &Closed| c.max_index.get(&g).is_some_and(|m| *m > snap);
        if !l.closed.iter().any(holds) {
            return Ok(());
        }
        let waiting: u64 = l.carried.iter().map(|c| c.bytes).sum();
        if waiting >= CARRY_BYTES || l.carried.iter().any(|c| c.group == g) {
            return Ok(());
        }
        let gr = l.group(g);
        let (bytes, last) = (gr.log_bytes(), gr.last());
        if gr.entries.is_empty() {
            // Only a stale tail keeps the segment.
            l.push_reset(g);
        } else {
            // Clones share the entries' data.
            let entries = gr.entries.clone();
            l.push_entries(g, entries.iter())?;
            let m = l.file_max_index.entry(g).or_default();
            *m = (*m).max(last);
            l.push_compact(g);
        }
        // Like a compaction, it goes with the writer's next fsync.
        let (job, segment) = (l.submit()?, l.file_id);
        l.carried.push_back(Carried {
            group: g,
            job,
            segment,
            bytes,
        });
        l.remove_compacted()
    }
}

/// One group's state as replay rebuilds it.
#[derive(Default)]
struct Replay {
    replica: u64,
    gone: bool,
    /// The segment this replica's records start in.
    since: u64,
    hard: HardState,
    snap_index: u64,
    snap_term: u64,
    entries: VecDeque<Entry>,
    /// Entries resumed after a gap at this index. Legitimate only if a later
    /// COMPACT record covers it (the segments before it were deleted).
    gap: Option<u64>,
    conf: Option<ConfState>,
    conf_index: u64,
    conf_placed: u64,
}

impl Replay {
    fn last(&self) -> u64 {
        self.snap_index + self.entries.len() as u64
    }
}

/// Replay one segment into the groups' states; returns the highest entry
/// index it holds for each group. The last segment's torn tail is cut off.
fn replay_segment(
    st: &mut BTreeMap<u64, Replay>,
    vfs: &dyn Vfs,
    id: u64,
    last: bool,
) -> io::Result<BTreeMap<u64, u64>> {
    let file = vfs.open(&segment_name(id))?;
    let len = file.len().map_err(io_err)? as usize;
    let mut data = vec![0u8; len];
    file.read(0, &mut data).map_err(io_err)?;
    let mut pos = 0;
    let mut max_index: BTreeMap<u64, u64> = BTreeMap::new();
    while pos < len {
        let Some(body) = valid_record(&data[pos..]) else {
            // The rest of the segment's runway: never written, in any
            // segment. A record can never start with zeros, as its length
            // is never 0.
            if data[pos..].iter().all(|&b| b == 0) {
                break;
            }
            if last {
                // A torn write at the tail: cut it off, so a later append
                // can never be followed by stale bytes.
                file.set_len(pos as u64).map_err(io_err)?;
                break;
            }
            return Err(corrupt(format!("segment {id}: bad record at offset {pos}")));
        };
        pos += HEADER + body.len();
        replay_record(st, id, body, &mut max_index)?;
    }
    if last {
        // After a crash of the process alone, the tail may still be only in
        // the operating system's cache: what replay saw must be durable
        // before anything relies on it (votes, acknowledgements, the state
        // machine's freeze limit), and before a newer segment makes this one
        // no longer the last.
        file.sync_data().map_err(io_err)?;
    }
    Ok(max_index)
}

/// Apply one record of segment `id`, whose highest entry index for each
/// group is `max_index` so far. Records written before the log was shared
/// carry no group id and belong to group 1.
fn replay_record(
    st: &mut BTreeMap<u64, Replay>,
    id: u64,
    body: &[u8],
    max_index: &mut BTreeMap<u64, u64>,
) -> io::Result<()> {
    let bad = |what: &str| corrupt(format!("segment {id}: {what}"));
    let u64_at = |b: &mut &[u8]| -> io::Result<u64> {
        let (v, rest) = b.split_at_checked(8).ok_or_else(|| bad("short record"))?;
        *b = rest;
        Ok(u64::from_le_bytes(v.try_into().expect("8 bytes")))
    };
    let (mut kind, mut b) = (body[0], &body[1..]);
    let mut g = 1;
    if kind > GROUP_KINDS {
        kind -= GROUP_KINDS;
        g = u64_at(&mut b)?;
    }
    let r = st.entry(g).or_default();
    match kind {
        KIND_HARD => {
            r.hard.term = u64_at(&mut b)?;
            r.hard.vote = u64_at(&mut b)?;
            r.hard.commit = u64_at(&mut b)?;
            Ok(())
        }
        KIND_COMPACT => {
            let index = u64_at(&mut b)?;
            let term = u64_at(&mut b)?;
            if index >= r.snap_index {
                // Everything up to `index` is durable in the state machine,
                // so dropping it is always safe, even entries replay has not
                // seen (their segments are deleted).
                let drop = ((index - r.snap_index) as usize).min(r.entries.len());
                r.entries.drain(..drop);
                r.snap_index = index;
                r.snap_term = term;
                if r.gap.is_some_and(|gap| gap <= index) {
                    r.gap = None;
                }
            }
            Ok(())
        }
        KIND_STATE => {
            let index = u64_at(&mut b)?;
            let term = u64_at(&mut b)?;
            let last = u64_at(&mut b)?;
            if index < r.snap_index && last <= r.snap_index && r.gap.is_some() {
                // All that replay has seen is a stale tail, above `last`, in
                // a segment kept for another group: the group's entries were
                // carried to a later one, or compacted there, which is gone
                // too. So the point inferred from that tail is wrong.
                r.entries.clear();
                r.snap_index = index;
                r.snap_term = term;
                r.gap = (last > index).then_some(index);
            } else if index >= r.snap_index {
                let drop = ((index - r.snap_index) as usize).min(r.entries.len());
                r.entries.drain(..drop);
                r.snap_index = index;
                r.snap_term = term;
                if r.gap.is_some_and(|gap| gap <= index) {
                    r.gap = None;
                }
            }
            // Entries above `last` were truncated or reset by a record that
            // may be in a segment deleted since.
            if r.last() > last {
                let keep = last.saturating_sub(r.snap_index) as usize;
                r.entries.truncate(keep);
            }
            Ok(())
        }
        KIND_REPLICA => {
            let replica = u64_at(&mut b)?;
            let gone = u64_at(&mut b)? != 0;
            if r.replica == 0 && !gone {
                // The group's first replica, or a log from before these
                // records: what came before is its own.
                r.replica = replica;
            } else if (r.replica, r.gone) != (replica, gone) {
                *r = Replay {
                    replica,
                    gone,
                    since: id,
                    conf: Some(ConfState::default()),
                    ..Replay::default()
                };
                // Nor does this segment have to stay for them.
                max_index.remove(&g);
            }
            Ok(())
        }
        KIND_CONF | KIND_CONF_AT => {
            let (index, placed) = if kind == KIND_CONF_AT {
                (u64_at(&mut b)?, u64_at(&mut b)?)
            } else {
                (0, 0)
            };
            let conf = ConfState::decode(b).map_err(|_| bad("undecodable configuration"))?;
            r.conf = Some(conf);
            r.conf_index = index;
            r.conf_placed = placed;
            Ok(())
        }
        KIND_RESET => {
            r.entries.clear();
            r.snap_index = u64_at(&mut b)?;
            r.snap_term = u64_at(&mut b)?;
            r.gap = None;
            Ok(())
        }
        KIND_ENTRIES => {
            let (n, mut rest) = b.split_at_checked(4).ok_or_else(|| bad("short record"))?;
            let n = u32::from_le_bytes(n.try_into().expect("4 bytes"));
            let mut max = 0;
            for _ in 0..n {
                let (l, rr) = rest.split_at_checked(4).ok_or_else(|| bad("short entry"))?;
                let l = u32::from_le_bytes(l.try_into().expect("4 bytes")) as usize;
                let (e, rr) = rr.split_at_checked(l).ok_or_else(|| bad("short entry"))?;
                rest = rr;
                let e = Entry::decode(e).map_err(|_| bad("undecodable entry"))?;
                max = e.index;
                if e.index <= r.snap_index {
                    let Some(gap) = r.gap else {
                        continue; // compacted
                    };
                    // The compaction point was inferred from the group's
                    // first entry, and this entry cuts the log back below
                    // it: the compaction that deleted the earlier segments
                    // reached at least this far and comes later, so infer
                    // a lower point rather than lose the cut.
                    assert!(e.index <= gap, "inferred point is the snap index");
                    r.entries.clear();
                    r.snap_index = e.index - 1;
                    r.snap_term = 0;
                    r.gap = Some(e.index - 1);
                }
                if e.index > r.last() + 1 {
                    // Earlier segments were deleted after a compaction whose
                    // record comes later in this segment.
                    r.entries.clear();
                    r.snap_index = e.index - 1;
                    r.snap_term = 0;
                    r.gap = Some(e.index - 1);
                }
                let keep = (e.index - r.snap_index - 1) as usize;
                r.entries.truncate(keep);
                r.entries.push_back(e);
            }
            if max > 0 {
                let m = max_index.entry(g).or_default();
                *m = (*m).max(max);
            }
            Ok(())
        }
        _ => Err(bad("unknown record kind")),
    }
}

/// The body of the record at the start of `data`, if it is complete and its
/// checksum matches.
fn valid_record(data: &[u8]) -> Option<&[u8]> {
    if data.len() < HEADER {
        return None;
    }
    let len = u32::from_le_bytes(data[0..4].try_into().ok()?) as usize;
    let crc = u32::from_le_bytes(data[4..8].try_into().ok()?);
    if len == 0 || len > MAX_RECORD || data.len() < HEADER + len {
        return None;
    }
    let body = &data[HEADER..HEADER + len];
    (crc32c(body) == crc).then_some(body)
}

impl Storage for RaftLog {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState {
            hard_state: self.hard_state(),
            conf_state: self.conf_state(),
        })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _ctx: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let l = self.lock();
        let gr = l.group(self.group);
        if low <= gr.snap_index {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if high > gr.last() + 1 {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        let from = (low - gr.snap_index - 1) as usize;
        let to = (high - gr.snap_index - 1) as usize;
        let mut out: Vec<Entry> = gr.entries.range(from..to).cloned().collect();
        raft::util::limit_size(&mut out, max_size.into());
        Ok(out)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        RaftLog::term(self, idx)
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.first())
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.last())
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<raft::prelude::Snapshot> {
        let unavailable = || raft::Error::Store(StorageError::SnapshotTemporarilyUnavailable);
        let make = self.snapshotter.as_ref().ok_or_else(unavailable)?;
        // The follower needs the entries after the snapshot, so it must be
        // at or past the start of this log. A failure leaves the follower
        // waiting; raft-rs asks again later.
        let min = request_index.max(self.snap_index());
        let (index, data) = make(min).map_err(|_| unavailable())?;
        if index < min {
            return Err(unavailable());
        }
        // The configuration may reflect a change after the snapshot's index:
        // say which, so the follower does not apply it again (E-0113). And
        // say which placement it follows.
        let mut data = data;
        for v in [self.conf_index(), self.conf_placed()] {
            data.extend_from_slice(&v.to_le_bytes());
        }
        let mut s = raft::prelude::Snapshot::default();
        s.set_data(data.into());
        let m = s.mut_metadata();
        m.index = index;
        m.term = self.term(index)?;
        m.set_conf_state(self.conf_state());
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zeta_core::rng::SimRng;
    use zeta_core::vfs::SimVfs;

    fn ent(index: u64, term: u64, data: &[u8]) -> Entry {
        Entry {
            index,
            term,
            data: data.to_vec().into(),
            ..Default::default()
        }
    }

    fn conf() -> ConfState {
        ConfState::from((vec![1, 2, 3], vec![]))
    }

    fn open(vfs: &SimVfs) -> RaftLog {
        RaftLog::open(Arc::new(vfs.clone()), conf()).unwrap()
    }

    fn terms(log: &RaftLog) -> Vec<(u64, u64)> {
        (log.first()..=log.last())
            .map(|i| (i, log.term(i).unwrap()))
            .collect()
    }

    /// Entries appended together may be large: they go into records that
    /// recovery reads back, not into one it would take for a torn tail.
    // spec: R-REPL-1, R-DATA-8
    #[test]
    fn large_appends_survive_reopen() {
        let vfs = SimVfs::new();
        let mut log = open(&vfs);
        let half = vec![1; SEGMENT_BYTES as usize / 2];
        // More than any record could once hold, alone and in all.
        let large = vec![2; 257 << 20];
        log.append(&[
            ent(1, 1, &half),
            ent(2, 1, &half),
            ent(3, 1, b"c"),
            ent(4, 1, &large),
            ent(5, 1, &half),
        ])
        .unwrap();
        log.flush().unwrap();
        drop(log);
        let log = open(&vfs);
        assert_eq!(terms(&log), (1..=5).map(|i| (i, 1)).collect::<Vec<_>>());
    }

    #[test]
    fn appends_truncation_and_hard_state_survive_reopen() {
        let vfs = SimVfs::new();
        let mut log = open(&vfs);
        log.append(&[ent(1, 1, b"a"), ent(2, 1, b"b"), ent(3, 1, b"c")])
            .unwrap();
        log.append(&[ent(2, 2, b"B")]).unwrap();
        let hs = HardState {
            term: 2,
            vote: 3,
            commit: 1,
        };
        log.set_hard_state(hs);
        log.sync().unwrap();
        let log = open(&vfs);
        assert_eq!(terms(&log), vec![(1, 1), (2, 2)]);
        assert_eq!(log.hard_state(), hs);
    }

    /// The configuration is data in the log: it survives reopening, a
    /// later open with other voters does not change it, and every segment
    /// restates it, so deleting old segments keeps it.
    // spec: R-K8S-6
    #[test]
    fn the_configuration_survives_reopen_and_ignores_later_arguments() {
        let vfs = SimVfs::new();
        let other = ConfState::from((vec![1, 2, 3, 4, 5], vec![]));
        let mut log = RaftLog::open_with(
            Arc::new(vfs.clone()),
            conf(),
            256,
            Arc::new(InlineWriter::default()),
        )
        .unwrap();
        for i in 1..=40 {
            log.append(&[ent(i, 1, &[0; 32])]).unwrap();
            log.flush().unwrap();
        }
        log.compact(39).unwrap();
        log.sync().unwrap();
        drop(log);
        let log = RaftLog::open_with(
            Arc::new(vfs.clone()),
            other.clone(),
            256,
            Arc::new(InlineWriter::default()),
        )
        .unwrap();
        assert_eq!(log.conf_state(), conf());
        assert_eq!(log.initial_state().unwrap().conf_state, conf());
        // A new configuration, such as a snapshot's, replaces it.
        let mut log = log;
        log.set_conf_state(other.clone(), 0, 0);
        log.sync().unwrap();
        drop(log);
        assert_eq!(open(&vfs).conf_state(), other);
    }

    /// What a group's handle reads without the lock is what the log holds.
    fn summary_matches(log: &RaftLog) {
        let l = log.lock();
        let g = l.group(log.group);
        let bytes: usize = g.entries.iter().map(|e| e.data.len()).sum();
        assert_eq!(log.snap_index(), g.snap_index);
        assert_eq!(log.last(), g.last());
        assert_eq!(log.entry_bytes(), bytes as u64);
        assert_eq!(log.term(g.last()).ok(), g.term(g.last()).ok());
        assert_eq!(log.replica(), (g.replica, g.gone));
        let conf = g.conf.as_ref().unwrap();
        assert_eq!(log.is_joint(), !conf.voters_outgoing.is_empty());
        assert_eq!(log.conf_index(), g.conf_index);
        assert_eq!(log.conf_placed(), g.conf_placed);
        assert_eq!(
            log.closed_count.load(Ordering::Acquire),
            l.closed.len() as u64
        );
        let settled = log.settled.load(Ordering::Acquire);
        if settled != UNSETTLED {
            assert_eq!(settled, l.submitted);
            assert!(l.pending.is_empty() && l.compacted_in.is_none());
            assert!(l.carried.is_empty());
            assert!(l.file_len < l.segment_bytes);
        }
    }

    /// The members and the replica a handle reports without the lock follow
    /// every change, and a restart.
    #[test]
    fn a_handle_follows_its_members_and_its_replica() {
        let vfs = SimVfs::new();
        let mut log = open(&vfs);
        log.append(&[ent(1, 3, b"a")]).unwrap();
        summary_matches(&log);
        assert_eq!(log.term(1).unwrap(), 3);
        let mut joint = conf();
        joint.voters_outgoing = vec![9];
        log.set_conf_state(joint, 1, 7);
        summary_matches(&log);
        assert!(log.is_joint());
        assert_eq!((log.conf_index(), log.conf_placed()), (1, 7));
        log.sync().unwrap();
        let mut log = open(&vfs);
        summary_matches(&log);
        assert!(log.is_joint());
        log.retire().unwrap();
        summary_matches(&log);
        assert!(log.replica().1 && !log.is_joint());
        log.assign(5).unwrap();
        summary_matches(&log);
        assert_eq!(log.replica(), (5, false));
        assert_eq!((log.last(), log.term(0).unwrap()), (0, 0));
    }

    /// A flush that finds nothing to do says so without the lock, and not
    /// once any group has appended again.
    // spec: R-STOR-3, R-STOR-5
    #[test]
    fn a_flush_never_misses_what_a_group_appended() {
        let vfs = SimVfs::new();
        let mut logs = open_groups(&vfs, 1 << 20).unwrap();
        let first = logs[0].flush().unwrap();
        logs[1].append(&[ent(1, 1, b"b")]).unwrap();
        // Either group's flush covers it.
        assert_eq!(logs[0].flush().unwrap(), first + 1);
        assert_eq!(logs[1].flush().unwrap(), first + 1);
        for i in 1..20 {
            let g = i as usize % 2;
            let at = logs[g].last() + 1;
            logs[g].append(&[ent(at, 1, b"x")]).unwrap();
            assert_eq!(logs[g].flush().unwrap(), first + 1 + i);
            logs.iter().for_each(summary_matches);
        }
        let last = [logs[0].last(), logs[1].last()];
        let logs = open_groups(&vfs.crash(&mut SimRng::new(1)), 1 << 20).unwrap();
        assert_eq!([logs[0].last(), logs[1].last()], last);
    }

    /// A log written before configurations were recorded adopts the one it
    /// is next opened with, and keeps it.
    #[test]
    fn a_log_without_a_configuration_adopts_one_once() {
        let vfs = SimVfs::new();
        // A segment as an older build wrote it: hard state and compaction
        // point only.
        {
            let log = LogStore::open(
                Arc::new(vfs.clone()),
                SEGMENT_BYTES,
                Arc::new(InlineWriter::default()),
            )
            .unwrap();
            let mut l = log.lock().unwrap();
            l.groups.insert(1, Group::default());
            l.push_hard(1);
            l.push_compact(1);
            l.sync().unwrap();
        }
        assert_eq!(open(&vfs).conf_state(), conf());
        let other = ConfState::from((vec![7], vec![]));
        let log = RaftLog::open(Arc::new(vfs.clone()), other).unwrap();
        assert_eq!(log.conf_state(), conf());
    }

    #[test]
    fn compaction_deletes_old_segments_and_survives_reopen() {
        let vfs = SimVfs::new();
        let mut log = open(&vfs);
        log.append(&[ent(1, 1, b"a"), ent(2, 1, b"b")]).unwrap();
        log.sync().unwrap();
        let mut log = open(&vfs); // the first segment is now closed
        log.append(&[ent(3, 1, b"c")]).unwrap();
        log.sync().unwrap();
        assert_eq!(vfs.list().unwrap().len(), 2);
        log.compact(2).unwrap();
        assert_eq!(vfs.list().unwrap().len(), 1);
        assert_eq!(log.term(2).unwrap(), 1);
        let log = open(&vfs);
        assert_eq!((log.snap_index(), log.last()), (2, 3));
        assert_eq!(log.term(2).unwrap(), 1);
        assert!(log.term(1).is_err());
    }

    /// Records written but not synced when the process alone crashes are
    /// still in the operating system's cache at restart. Recovery must make
    /// them durable before it starts a new segment: after a later power
    /// loss, the older segment would otherwise end in a torn record, which
    /// is corruption anywhere but in the last segment. The log also must
    /// not have counted them (votes, acknowledgements) without that.
    // spec: R-STOR-3, R-VER-5
    #[test]
    fn unsynced_tail_survives_process_crash_then_power_loss() {
        for seed in 0..50 {
            let mut rng = SimRng::new(seed);
            let vfs = SimVfs::new();
            let open = |vfs: &SimVfs| {
                RaftLog::open_with(
                    Arc::new(vfs.clone()),
                    conf(),
                    1 << 20,
                    Arc::new(InlineWriter::default()),
                )
            };
            let mut log = open(&vfs).unwrap();
            log.append(&[ent(1, 1, &rng.bytes(700))]).unwrap();
            log.sync().unwrap();
            log.append(&[ent(2, 1, &rng.bytes(3000))]).unwrap();
            // The write lands, the fsync fails: then the process dies.
            vfs.arm_failure(1);
            assert!(log.sync().is_err());
            drop(log);
            vfs.clear_failures();
            let log = open(&vfs).expect("reopen after the process crash");
            let last = log.last();
            drop(log);
            let vfs = vfs.crash(&mut rng);
            let log = open(&vfs).expect("reopen after the later power loss");
            assert!(log.last() >= last, "seed {seed}: lost what replay had seen");
        }
    }

    /// Crash at random points, including in the middle of a sync, with
    /// rotation and compaction going on. The recovered log is always the
    /// state of the last completed sync or one of the states written after
    /// it (records land in order; a torn one cuts off the rest).
    // spec: R-VER-5, R-STOR-3
    #[test]
    fn crashes_recover_a_synced_state() {
        for seed in 0..500 {
            let mut rng = SimRng::new(seed);
            let vfs = SimVfs::new();
            let open_small = |vfs: &SimVfs| {
                RaftLog::open_with(
                    Arc::new(vfs.clone()),
                    conf(),
                    2048,
                    Arc::new(InlineWriter::default()),
                )
                .unwrap()
            };
            let mut vfs = vfs;
            let mut log = open_small(&vfs);
            // Terms of every index ever appended and not truncated, kept
            // across compaction. Each allowed outcome is a snapshot of it.
            let mut shadow: Vec<u64> = Vec::new();
            let mut term = 1;
            for _round in 0..3 {
                let mut allowed: Vec<Vec<u64>> = vec![shadow.clone()];
                for _ in 0..rng.range(1, 40) {
                    if rng.chance(1, 5) {
                        term += 1;
                    }
                    let lo = log.first().max(log.last().saturating_sub(2));
                    let at = rng.range(lo, log.last() + 2);
                    let n = rng.range(1, 4);
                    let mut ents = Vec::new();
                    for i in 0..n {
                        let len = rng.range(0, 300) as usize;
                        ents.push(ent(at + i, term, &rng.bytes(len)));
                    }
                    log.append(&ents).unwrap();
                    shadow.truncate(at as usize - 1);
                    shadow.extend(ents.iter().map(|e| e.term));
                    allowed.push(shadow.clone());
                    if rng.chance(1, 3) {
                        if rng.chance(1, 4) {
                            vfs.arm_failure(rng.range(0, 3));
                        }
                        if log.sync().is_err() {
                            break;
                        }
                        allowed = vec![shadow.clone()];
                        if rng.chance(1, 3) && log.last() > log.first() {
                            let to = rng.range(log.first(), log.last());
                            if log.compact(to).is_err() {
                                break;
                            }
                        }
                    }
                }
                vfs = vfs.crash(&mut rng);
                drop(log);
                log = open_small(&vfs);
                let got = &log;
                let matched = allowed.iter().find(|a| {
                    got.last() == a.len() as u64
                        && (got.first()..=got.last())
                            .all(|i| got.term(i).ok() == Some(a[i as usize - 1]))
                });
                let Some(m) = matched else {
                    panic!(
                        "seed {seed}: recovered {:?}, allowed {allowed:?}",
                        terms(got)
                    );
                };
                shadow = m.clone();
                term += 1;
            }
        }
    }

    fn open_groups(vfs: &SimVfs, segment_bytes: u64) -> io::Result<[RaftLog; 2]> {
        let log = LogStore::open(
            Arc::new(vfs.clone()),
            segment_bytes,
            Arc::new(InlineWriter::default()),
        )?;
        Ok([
            RaftLog::group(log.clone(), 1, conf())?,
            RaftLog::group(log, 2, conf())?,
        ])
    }

    /// Writes jobs only when told to.
    #[derive(Default)]
    struct LateWriter {
        jobs: Mutex<VecDeque<LogJob>>,
        done: AtomicU64,
    }

    impl LogWriter for LateWriter {
        fn submit(&self, job: LogJob) -> io::Result<()> {
            self.jobs.lock().unwrap().push_back(job);
            Ok(())
        }
        fn wait_all(&self) -> io::Result<()> {
            for job in self.jobs.lock().unwrap().drain(..) {
                job.write()?;
                job.file.sync_data()?;
                self.done.store(job.number, Ordering::Release);
            }
            Ok(())
        }
        fn wait_for(&self, _: u64) -> io::Result<()> {
            self.wait_all()
        }
        fn completed(&self) -> io::Result<u64> {
            Ok(self.done.load(Ordering::Acquire))
        }
    }

    /// The runway is zeroed ahead of the records, each byte once: also after a
    /// record longer than what was left of it.
    // spec: R-STOR-3 (E-0116)
    #[test]
    fn the_runway_is_zeroed_once() {
        let vfs = SimVfs::new();
        let writer = Arc::new(LateWriter::default());
        let segment = 1 << 20;
        let mut log =
            RaftLog::open_with(Arc::new(vfs.clone()), conf(), segment, writer.clone()).unwrap();
        // What opening it zeroed.
        let mut zeroed = vfs.open(&segment_name(1)).unwrap().len().unwrap();
        for i in 1..400 {
            let len = if i == 200 { 200 << 10 } else { 1000 };
            log.append(&[ent(1, i, &vec![b'a'; len])]).unwrap();
            log.flush().unwrap();
        }
        let mut jumps = 0;
        for job in writer.jobs.lock().unwrap().iter() {
            let end = job.offset + job.data.len() as u64;
            if !job.zeros.is_empty() {
                assert_eq!(job.zeros.start, end.max(zeroed));
                jumps += u64::from(end > zeroed);
                zeroed = job.zeros.end;
            }
            assert!(
                zeroed >= end + segment / 8,
                "records at the end of the runway"
            );
        }
        assert_eq!(jumps, 1, "the long record");
        assert!(zeroed < segment, "all in one segment");
    }

    /// Flushes with nothing to write still delete what a compaction freed, once
    /// its record is durable.
    // spec: R-STOR-3, R-REPL-2
    #[test]
    fn a_flush_deletes_what_a_compaction_freed_later() {
        let vfs = SimVfs::new();
        let mut log = open(&vfs);
        log.append(&[ent(1, 1, b"a")]).unwrap();
        log.sync().unwrap();
        drop(log);
        let writer = Arc::new(LateWriter::default());
        let mut log =
            RaftLog::open_with(Arc::new(vfs.clone()), conf(), 1 << 20, writer.clone()).unwrap();
        log.flush().unwrap();
        assert_eq!(vfs.list().unwrap().len(), 2);
        log.compact(1).unwrap();
        for _ in 0..3 {
            log.flush().unwrap();
            assert_eq!(vfs.list().unwrap().len(), 2, "deleted too early");
        }
        writer.wait_all().unwrap();
        log.flush().unwrap();
        assert_eq!(vfs.list().unwrap().len(), 1);
    }

    /// A group's flush covers what it appended, whatever other threads append
    /// and flush meanwhile.
    // spec: R-STOR-3, R-STOR-5
    #[test]
    fn flushes_on_several_threads_cover_their_own_appends() {
        const APPENDS: u64 = 2000;
        let writer = Arc::new(LateWriter::default());
        let vfs = SimVfs::new();
        let log = LogStore::open(Arc::new(vfs), 1 << 30, writer.clone()).unwrap();
        std::thread::scope(|s| {
            for g in 1..=4 {
                let mut log = RaftLog::group(log.clone(), g, conf()).unwrap();
                s.spawn(move || {
                    for i in 1..=APPENDS {
                        let before = log.lock().submitted;
                        log.append(&[ent(i, g, b"x")]).unwrap();
                        let job = log.flush().unwrap();
                        let l = log.lock();
                        assert!(before < job && job <= l.submitted, "{before} {job}");
                    }
                });
            }
        });
        writer.wait_all().unwrap();
        let l = log.lock().unwrap();
        assert!(l.pending.is_empty());
        assert_eq!(l.submitted, writer.completed().unwrap());
    }

    /// Two groups write into the same segments. Compacting one deletes only
    /// segments the other no longer needs, and each recovers its own state.
    // spec: R-STOR-5, R-REPL-2
    #[test]
    fn groups_share_segments_and_recover_apart() {
        let vfs = SimVfs::new();
        let [mut a, mut b] = open_groups(&vfs, 1024).unwrap();
        for i in 1..=40 {
            a.append(&[ent(i, 1, &[1; 100])]).unwrap();
            b.append(&[ent(i, 2, &[2; 100])]).unwrap();
            a.flush().unwrap();
        }
        let hs = HardState {
            term: 2,
            vote: 1,
            commit: 30,
        };
        b.set_hard_state(hs);
        b.sync().unwrap();
        let segments = || vfs.list().unwrap().len();
        let n = segments();
        assert!(n > 4, "rotated: {n} segments");
        // Group 1 is done with everything; group 2 still needs it all.
        a.compact(40).unwrap();
        assert_eq!(segments(), n);
        b.compact(10).unwrap();
        drop((a, b));
        let [a, mut b] = open_groups(&vfs, 1024).unwrap();
        assert_eq!((a.snap_index(), a.last()), (40, 40));
        assert_eq!((b.snap_index(), b.last()), (10, 40));
        assert_eq!(b.term(25).unwrap(), 2);
        assert_eq!(b.hard_state(), hs);
        assert_eq!(a.hard_state(), HardState::default());
        b.compact(40).unwrap();
        assert_eq!(segments(), 1, "nothing left to keep");
        // A snapshot reset of one group leaves the other alone.
        let [mut a, b] = open_groups(&vfs, 1024).unwrap();
        a.append(&[ent(41, 3, b"x")]).unwrap();
        a.apply_snapshot(100, 4).unwrap();
        drop((a, b));
        let [a, b] = open_groups(&vfs, 1024).unwrap();
        assert_eq!((a.snap_index(), a.last()), (100, 100));
        assert_eq!(a.term(100).unwrap(), 4);
        assert_eq!((b.snap_index(), b.last()), (40, 40));
    }

    /// Segments written before the log was shared (records without a group
    /// id) read as group 1.
    // spec: R-STOR-2
    #[test]
    fn records_from_before_groups_read_as_group_one() {
        let record = |kind: u8, body: &[u8]| {
            let mut b = vec![kind];
            b.extend_from_slice(body);
            let mut r = (b.len() as u32).to_le_bytes().to_vec();
            r.extend_from_slice(&crc32c(&b).to_le_bytes());
            r.extend_from_slice(&b);
            r
        };
        let mut hard = Vec::new();
        for v in [3u64, 2, 1] {
            hard.extend_from_slice(&v.to_le_bytes());
        }
        let mut ents = 2u32.to_le_bytes().to_vec();
        for e in [ent(1, 3, b"a"), ent(2, 3, b"b")] {
            let bytes = e.encode_to_vec();
            ents.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            ents.extend_from_slice(&bytes);
        }
        let vfs = SimVfs::new();
        let f = vfs.open(&segment_name(1)).unwrap();
        let data = [record(KIND_HARD, &hard), record(KIND_ENTRIES, &ents)].concat();
        f.write(0, &data).unwrap();
        f.sync_data().unwrap();
        vfs.sync_dir().unwrap();
        let log = open(&vfs);
        assert_eq!(terms(&log), vec![(1, 3), (2, 3)]);
        assert_eq!(log.hard_state().vote, 2);
        assert_eq!(log.lock().groups(), vec![1]);
    }

    /// A group's first segments were deleted after a compaction whose record
    /// comes later, behind an append that cut the log back below the group's
    /// first remaining entry: replay keeps the cut (T-057).
    // spec: R-STOR-3, R-VER-6
    #[test]
    fn a_cut_back_below_deleted_segments_survives_replay() {
        let record = |kind: u8, body: &[u8]| {
            let mut b = vec![kind];
            b.extend_from_slice(body);
            let mut r = (b.len() as u32).to_le_bytes().to_vec();
            r.extend_from_slice(&crc32c(&b).to_le_bytes());
            r.extend_from_slice(&b);
            r
        };
        let entries = |es: &[Entry]| {
            let mut b = (es.len() as u32).to_le_bytes().to_vec();
            for e in es {
                let bytes = e.encode_to_vec();
                b.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                b.extend_from_slice(&bytes);
            }
            b
        };
        let words = |ws: &[u64]| ws.iter().flat_map(|w| w.to_le_bytes()).collect::<Vec<_>>();
        let vfs = SimVfs::new();
        // Segment 1, with entries up to 6, is gone.
        let f = vfs.open(&segment_name(2)).unwrap();
        let data = [
            record(KIND_HARD, &words(&[10, 1, 6])),
            record(KIND_ENTRIES, &entries(&[ent(7, 8, b"a"), ent(8, 8, b"b")])),
            record(KIND_ENTRIES, &entries(&[ent(6, 10, b"c")])),
            record(KIND_COMPACT, &words(&[6, 10])),
        ]
        .concat();
        f.write(0, &data).unwrap();
        f.sync_data().unwrap();
        vfs.sync_dir().unwrap();
        let log = open(&vfs);
        assert_eq!((log.first(), log.last()), (7, 6));
        assert_eq!(log.term(6).unwrap(), 10);
    }

    /// Crashes at random points with two groups appending, rotating and
    /// compacting in the same segments: each group recovers a state it
    /// had at the last completed sync or after it, and together they
    /// recover one moment of the history (records land in order).
    // spec: R-VER-5, R-STOR-3, R-STOR-5
    #[test]
    fn crashes_recover_a_synced_state_of_every_group() {
        for seed in 0..300 {
            let mut rng = SimRng::new(seed);
            let mut vfs = SimVfs::new();
            let mut logs = open_groups(&vfs, 2048).unwrap();
            let mut shadow: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
            let mut term = 1;
            for _round in 0..3 {
                let mut allowed = vec![shadow.clone()];
                for _ in 0..rng.range(1, 40) {
                    if rng.chance(1, 5) {
                        term += 1;
                    }
                    let g = rng.below(2);
                    let log = &mut logs[g];
                    let lo = log.first().max(log.last().saturating_sub(2));
                    let at = rng.range(lo, log.last() + 2);
                    // Now and then more than one record holds.
                    let longest = if rng.chance(1, 5) { 1500 } else { 300 };
                    let ents: Vec<Entry> = (0..rng.range(1, 4))
                        .map(|i| {
                            let len = rng.range(0, longest) as usize;
                            ent(at + i, term, &rng.bytes(len))
                        })
                        .collect();
                    log.append(&ents).unwrap();
                    shadow[g].truncate(at as usize - 1);
                    let mut record = 0;
                    for e in &ents {
                        if record + e.data.len() > 2048 {
                            // The records before this one may land alone.
                            allowed.push(shadow.clone());
                            record = 0;
                        }
                        record += e.data.len();
                        shadow[g].push(e.term);
                    }
                    allowed.push(shadow.clone());
                    if rng.chance(1, 3) {
                        if rng.chance(1, 4) {
                            vfs.arm_failure(rng.range(0, 3));
                        }
                        if log.sync().is_err() {
                            break;
                        }
                        allowed = vec![shadow.clone()];
                        if rng.chance(1, 3) && log.last() >= log.first() {
                            // Up to and including the last index: an idle,
                            // fully applied group compacts that far.
                            let to = rng.range(log.first(), log.last() + 1);
                            if log.compact(to).is_err() {
                                break;
                            }
                        } else if rng.chance(1, 6) {
                            // A snapshot, possibly below entries it replaces.
                            let at = rng.range(log.snap_index(), log.last() + 3);
                            term += 1;
                            // A failed reset may still be durable.
                            let mut reset = shadow.clone();
                            reset[g] = vec![0; at as usize];
                            allowed.push(reset.clone());
                            if log.apply_snapshot(at, term).is_err() {
                                break;
                            }
                            shadow = reset;
                            allowed = vec![shadow.clone()];
                        }
                    }
                    for log in &logs {
                        summary_matches(log);
                    }
                }
                vfs = vfs.crash(&mut rng);
                drop(logs);
                logs = open_groups(&vfs, 2048).unwrap();
                logs.iter().for_each(summary_matches);
                let matches = |a: &[Vec<u64>; 2]| {
                    logs.iter().zip(a).all(|(got, a)| {
                        got.last() == a.len() as u64
                            && (got.first()..=got.last())
                                .all(|i| got.term(i).ok() == Some(a[i as usize - 1]))
                    })
                };
                let Some(m) = allowed.iter().find(|a| matches(a)) else {
                    panic!(
                        "seed {seed}: recovered {:?} and {:?}, allowed {allowed:?}",
                        terms(&logs[0]),
                        terms(&logs[1])
                    );
                };
                shadow = m.clone();
                term += 1;
            }
        }
    }

    /// Regression (review of E-0078): a follower's truncated tail must not
    /// come back after the segment holding the truncation is deleted while
    /// an older one, with the stale entries, survives.
    // spec: R-VER-6, R-STOR-3
    #[test]
    fn a_truncated_tail_stays_gone() {
        let vfs = SimVfs::new();
        let mut log = open(&vfs);
        let ents: Vec<Entry> = (1..=10).map(|i| ent(i, 1, b"x")).collect();
        log.append(&ents).unwrap();
        log.sync().unwrap();
        let mut log = open(&vfs); // closes the first segment
        log.append(&[ent(5, 2, b"y"), ent(6, 2, b"y")]).unwrap();
        log.sync().unwrap();
        let mut log = open(&vfs); // closes the second
        log.compact(6).unwrap(); // deletes the second, keeps the first
        drop(log);
        let log = open(&vfs);
        assert_eq!((log.snap_index(), log.last()), (6, 6));
    }

    /// Regression (review of E-0078): a snapshot reset of one group must
    /// hold after the segment with its reset record is deleted, while
    /// another group keeps an older segment with the replaced entries.
    // spec: R-VER-6, R-STOR-3, R-STOR-5
    #[test]
    fn a_reset_holds_while_another_group_keeps_old_segments() {
        let vfs = SimVfs::new();
        let [mut a, mut b] = open_groups(&vfs, 1 << 20).unwrap();
        let ents: Vec<Entry> = (1..=10).map(|i| ent(i, 1, b"x")).collect();
        a.append(&ents).unwrap();
        b.append(&[ent(1, 1, b"pin")]).unwrap();
        a.sync().unwrap();
        drop((a, b));
        let [mut a, b] = open_groups(&vfs, 1 << 20).unwrap();
        a.apply_snapshot(5, 2).unwrap();
        a.append(&[ent(6, 2, b"y")]).unwrap();
        a.sync().unwrap();
        drop((a, b));
        let [mut a, b] = open_groups(&vfs, 1 << 20).unwrap();
        a.compact(6).unwrap();
        drop((a, b));
        let [a, b] = open_groups(&vfs, 1 << 20).unwrap();
        assert_eq!((a.snap_index(), a.last()), (6, 6));
        assert_eq!((b.snap_index(), b.last()), (0, 1));
    }

    /// Runs jobs when told to: what waits is lost in a crash, but for the
    /// first few, which may have been written.
    #[derive(Default)]
    struct QueueWriter {
        jobs: Mutex<VecDeque<LogJob>>,
        done: AtomicU64,
    }

    impl QueueWriter {
        fn run_one(&self) -> io::Result<bool> {
            let mut jobs = self.jobs.lock().unwrap();
            let Some(job) = jobs.front() else {
                return Ok(false);
            };
            job.write()?;
            job.file.sync_data()?;
            self.done.store(job.number, Ordering::Release);
            jobs.pop_front();
            Ok(true)
        }

        fn crash(&self, rng: &mut SimRng) {
            for job in self.jobs.lock().unwrap().drain(..) {
                if rng.chance(1, 2) || job.write().is_err() {
                    break;
                }
            }
        }
    }

    impl LogWriter for QueueWriter {
        fn submit(&self, job: LogJob) -> io::Result<()> {
            self.jobs.lock().unwrap().push_back(job);
            Ok(())
        }
        fn wait_all(&self) -> io::Result<()> {
            while self.run_one()? {}
            Ok(())
        }
        fn wait_for(&self, job: u64) -> io::Result<()> {
            while self.completed()? < job && self.run_one()? {}
            Ok(())
        }
        fn completed(&self) -> io::Result<u64> {
            Ok(self.done.load(Ordering::Acquire))
        }
    }

    /// Entries carried by one group become durable while another's compaction
    /// is not: the segments that one needs until it is stay.
    // spec: R-STOR-3, R-STOR-5
    #[test]
    fn a_durable_carry_frees_nothing_for_a_compaction_that_is_not() {
        let vfs = SimVfs::new();
        let open = |vfs: &SimVfs| {
            let w = Arc::new(QueueWriter::default());
            let log = LogStore::open(Arc::new(vfs.clone()), 1 << 20, w.clone()).unwrap();
            let [a, b] = [1, 2].map(|g| RaftLog::group(log.clone(), g, conf()).unwrap());
            (w, a, b)
        };
        let (_, mut a, mut b) = open(&vfs);
        a.append(&[ent(1, 1, b"a")]).unwrap();
        b.append(&[ent(1, 1, b"b"), ent(2, 1, b"b")]).unwrap();
        a.sync().unwrap();
        // The next segment holds the rest of group 2's.
        let (w, mut a, mut b) = open(&vfs);
        b.append(&[ent(3, 1, b"b")]).unwrap();
        b.sync().unwrap();
        a.carry().unwrap();
        assert!(w.run_one().unwrap());
        b.compact(2).unwrap();
        assert_eq!(vfs.list().unwrap().len(), 2);
        let vfs = vfs.crash(&mut SimRng::new(1));
        let (_, a, b) = open(&vfs);
        assert_eq!((a.last(), b.snap_index(), b.last()), (1, 0, 3));
    }

    /// A group writes its entries again once, whenever it asks: not while they
    /// are on their way, nor when they have arrived.
    // spec: R-STOR-5, R-LAT-3
    #[test]
    fn entries_are_carried_once() {
        let vfs = SimVfs::new();
        let open = || {
            let w = Arc::new(QueueWriter::default());
            let log = LogStore::open(Arc::new(vfs.clone()), 1 << 20, w.clone()).unwrap();
            (w, RaftLog::group(log, 1, conf()).unwrap())
        };
        let (_, mut log) = open();
        log.append(&[ent(1, 1, b"a")]).unwrap();
        log.sync().unwrap();
        let (w, mut log) = open();
        log.carry().unwrap();
        log.carry().unwrap();
        assert_eq!(w.jobs.lock().unwrap().len(), 1);
        assert_eq!(vfs.list().unwrap().len(), 2, "not yet durable");
        w.run_one().unwrap();
        log.carry().unwrap();
        assert_eq!(w.jobs.lock().unwrap().len(), 0);
        assert_eq!(vfs.list().unwrap().len(), 1);
    }

    /// Flushes with nothing to write still delete what carried entries freed,
    /// once those are durable.
    // spec: R-STOR-5
    #[test]
    fn a_flush_deletes_what_carried_entries_freed_later() {
        let vfs = SimVfs::new();
        let mut log = open(&vfs);
        log.append(&[ent(1, 1, b"a")]).unwrap();
        log.sync().unwrap();
        drop(log);
        let w = Arc::new(QueueWriter::default());
        let v = Arc::new(vfs.clone());
        let mut log = RaftLog::open_with(v, conf(), 1 << 20, w.clone()).unwrap();
        log.carry().unwrap();
        for _ in 0..3 {
            log.flush().unwrap();
            summary_matches(&log);
            assert_eq!(vfs.list().unwrap().len(), 2, "deleted too early");
        }
        w.wait_all().unwrap();
        log.flush().unwrap();
        assert_eq!(vfs.list().unwrap().len(), 1);
        assert_eq!(log.last(), 1);
    }

    /// Crashes at random points, of the machine or the process alone, while
    /// three groups write their entries again, truncate and compact them, and
    /// keep segments for each other that hold what is stale of the others':
    /// each recovers a state, down to the data, that all had at one moment
    /// since the last completed sync.
    // spec: R-VER-5, R-STOR-3, R-STOR-5
    #[test]
    fn crashes_while_entries_are_carried_lose_nothing() {
        let open = |vfs: &SimVfs| {
            let writer = Arc::new(QueueWriter::default());
            let log = LogStore::open(Arc::new(vfs.clone()), 512, writer.clone()).unwrap();
            let logs = [1, 2, 3].map(|g| RaftLog::group(log.clone(), g, conf()).unwrap());
            (writer, logs)
        };
        let (mut carried, mut freed) = (0, 0);
        for seed in 0..1000 {
            let mut rng = SimRng::new(seed);
            let mut vfs = SimVfs::new();
            let (mut writer, mut logs) = open(&vfs);
            // Every entry of each group since the start.
            let mut shadow: [Vec<Entry>; 3] = Default::default();
            let mut term = 1;
            for _round in 0..4 {
                let mut allowed = vec![shadow.clone()];
                // Up to where each group's entries are durable, and so may be
                // compacted.
                let mut safe = shadow.each_ref().map(|s| s.len() as u64);
                for _ in 0..rng.range(1, 50) {
                    let g = rng.below(3);
                    let log = &mut logs[g];
                    // The disk is now quick, now slow.
                    if rng.chance(1, 2) && writer.run_one().is_err() {
                        break;
                    }
                    let done = match rng.below(11) {
                        8 => log.flush().map(|_| ()),
                        9 | 10 if safe[g] >= log.first() => {
                            log.compact(rng.range(log.first(), safe[g] + 1))
                        }
                        9 | 10 => Ok(()),
                        0..=3 => {
                            term += rng.below(2) as u64;
                            // Often well below the end: a long stale tail.
                            let lo = log.first().max(log.last().saturating_sub(20));
                            let at = if rng.chance(1, 3) {
                                rng.range(lo, log.last() + 2)
                            } else {
                                log.last() + 1
                            };
                            let ents: Vec<Entry> = (0..rng.range(1, 5))
                                .map(|i| ent(at + i, term, &rng.bytes(40)))
                                .collect();
                            log.append(&ents).unwrap();
                            shadow[g].truncate(at as usize - 1);
                            shadow[g].extend(ents);
                            safe[g] = safe[g].min(at - 1);
                            allowed.push(shadow.clone());
                            Ok(())
                        }
                        4 | 5 => {
                            let before = vfs.list().unwrap().len();
                            carried += 1;
                            let done = log.carry();
                            freed += before.saturating_sub(vfs.list().unwrap().len());
                            done
                        }
                        n => {
                            if rng.chance(1, 6) {
                                vfs.arm_failure_all(rng.range(0, 4));
                            }
                            let mut done = log.sync();
                            if done.is_ok() {
                                allowed = vec![shadow.clone()];
                                safe = shadow.each_ref().map(|s| s.len() as u64);
                                if n == 7 && log.last() >= log.first() {
                                    let to = if rng.chance(1, 2) {
                                        log.last()
                                    } else {
                                        rng.range(log.first(), log.last() + 1)
                                    };
                                    done = log.compact(to);
                                }
                            }
                            done
                        }
                    };
                    if done.is_err() {
                        break;
                    }
                }
                drop(logs);
                writer.crash(&mut rng);
                if rng.chance(1, 2) {
                    vfs = vfs.crash(&mut rng);
                } else {
                    vfs.clear_failures();
                }
                (writer, logs) = open(&vfs);
                let matches = |a: &[Vec<Entry>; 3]| {
                    logs.iter().zip(a).all(|(got, a)| {
                        let l = got.lock();
                        let gr = l.group(got.group);
                        let snap = gr.snap_index as usize;
                        gr.entries.iter().eq(a.iter().skip(snap))
                            && snap <= a.len()
                            && (snap == 0 || gr.snap_term == a[snap - 1].term)
                    })
                };
                let Some(m) = allowed.iter().find(|a| matches(a)) else {
                    let got = logs.each_ref().map(terms);
                    panic!("seed {seed}: recovered {got:?}");
                };
                shadow = m.clone();
                term += 1;
            }
        }
        assert!(carried > 1000 && freed > 1000, "{carried}, {freed}");
    }

    /// A segment that another group keeps may hold only entries of a stale
    /// tail, once carrying freed the ones before it and a compaction the one
    /// carried to: no gap in the log, but entries that are gone.
    // spec: R-STOR-3, R-STOR-5
    #[test]
    fn a_stale_tail_alone_is_no_gap() {
        for (carry_empty, compact) in [(false, true), (true, false), (true, true)] {
            let vfs = SimVfs::new();
            let [mut a, b] = open_groups(&vfs, 1 << 20).unwrap();
            let ents: Vec<Entry> = (1..=8).map(|i| ent(i, 1, b"x")).collect();
            a.append(&ents[..6]).unwrap();
            a.sync().unwrap();
            drop((a, b));
            // The next segment: the tail, and what keeps it.
            let [mut a, mut b] = open_groups(&vfs, 1 << 20).unwrap();
            a.append(&ents[6..]).unwrap();
            b.append(&[ent(1, 1, b"pin")]).unwrap();
            a.sync().unwrap();
            drop((a, b));
            let [mut a, b] = open_groups(&vfs, 1 << 20).unwrap();
            a.append(&[ent(5, 2, b"y")]).unwrap();
            a.sync().unwrap();
            if carry_empty {
                a.compact(5).unwrap();
            }
            a.carry().unwrap();
            assert_eq!(vfs.list().unwrap().len(), 2, "the first is gone");
            drop((a, b));
            let [mut a, b] = open_groups(&vfs, 1 << 20).unwrap();
            if compact && !carry_empty {
                a.compact(5).unwrap();
            }
            a.sync().unwrap();
            drop((a, b));
            let [a, b] = open_groups(&vfs, 1 << 20).unwrap();
            assert_eq!((a.snap_index(), a.last()), (5, 5));
            assert_eq!((a.term(5), b.last()), (Ok(2), 1));
        }
    }

    /// A restatement larger than a segment does not rotate forever.
    #[test]
    fn many_groups_in_tiny_segments() {
        let vfs = SimVfs::new();
        let log =
            LogStore::open(Arc::new(vfs.clone()), 64, Arc::new(InlineWriter::default())).unwrap();
        let mut groups: Vec<RaftLog> = (1..=20)
            .map(|g| RaftLog::group(log.clone(), g, conf()).unwrap())
            .collect();
        for (i, g) in groups.iter_mut().enumerate() {
            g.append(&[ent(1, 1, &[i as u8; 10])]).unwrap();
            g.sync().unwrap();
        }
        drop(groups);
        let log = LogStore::open(Arc::new(vfs), 64, Arc::new(InlineWriter::default())).unwrap();
        assert_eq!(log.lock().unwrap().groups().len(), 20);
    }

    /// A deleted replica's records count for nothing afterwards, even while
    /// another group keeps the segments that hold them, and its id stays
    /// known. The same for one that took its place.
    // spec: R-STOR-3, R-REPL-4
    #[test]
    fn a_deleted_replica_stays_deleted() {
        let vfs = SimVfs::new();
        let open = |vfs: &SimVfs| {
            let v = Arc::new(vfs.clone());
            let log = LogStore::open(v, 256, Arc::new(InlineWriter::default())).unwrap();
            let a = RaftLog::found(log.clone(), 1, 1, conf()).unwrap();
            // The arguments of the first start, on every start.
            let b = RaftLog::found(log, 2, 1, conf()).unwrap();
            [a, b]
        };
        let [mut a, mut b] = open(&vfs);
        assert_eq!(b.replica(), (1, false));
        for i in 2..40 {
            // Group 1 never compacts: every segment stays.
            a.append(&[ent(i, 1, b"a")]).unwrap();
            b.append(&[ent(i, 1, b"b")]).unwrap();
            a.sync().unwrap();
        }
        b.compact(30).unwrap();
        b.retire().unwrap();
        let empty = |b: &RaftLog| {
            assert_eq!((b.snap_index(), b.last(), b.conf_index()), (0, 0, 0));
            assert_eq!(b.hard_state(), HardState::default());
            assert_eq!(b.conf_state(), ConfState::default());
        };
        for _ in 0..2 {
            [a, b] = open(&vfs);
            assert_eq!(b.replica(), (1, true));
            empty(&b);
            assert_eq!(a.last(), 39);
        }
        let new = 1 | 5 << 16;
        b.assign(new).unwrap();
        [_, b] = open(&vfs);
        assert_eq!(b.replica(), (new, false));
        empty(&b);
        b.set_conf_state(conf(), 20, 8);
        b.apply_snapshot(20, 3).unwrap();
        for i in 21..60 {
            b.append(&[ent(i, 3, b"c")]).unwrap();
            b.sync().unwrap();
        }
        [a, b] = open(&vfs);
        assert_eq!((b.replica(), b.last()), ((new, false), 59));
        assert_eq!((b.snap_index(), b.term(21)), (20, Ok(3)));
        assert_eq!(b.conf_state(), conf());
        assert_eq!((a.last(), a.replica()), (39, (1, false)));
    }

    /// Nor does what it wrote keep a segment after a restart, not even the
    /// one that says it was deleted.
    // spec: R-REPL-4c, R-STOR-3
    #[test]
    fn a_deleted_replica_keeps_no_segment() {
        let vfs = SimVfs::new();
        let open = |vfs: &SimVfs| {
            let v = Arc::new(vfs.clone());
            let log = LogStore::open(v, 1 << 20, Arc::new(InlineWriter::default())).unwrap();
            let a = RaftLog::found(log.clone(), 1, 1, conf()).unwrap();
            let b = RaftLog::found(log, 2, 1, conf()).unwrap();
            [a, b]
        };
        let [mut a, mut b] = open(&vfs);
        for i in 2..10 {
            a.append(&[ent(i, 1, b"a")]).unwrap();
            b.append(&[ent(i, 1, b"b")]).unwrap();
        }
        b.retire().unwrap();
        drop((a, b));
        let before = vfs.list().unwrap();
        [a, b] = open(&vfs);
        a.compact(9).unwrap();
        a.sync().unwrap();
        a.set_commit(9);
        a.sync().unwrap();
        let left = vfs.list().unwrap();
        assert!(before.iter().all(|s| !left.contains(s)), "{left:?}");
        assert_eq!(b.replica(), (1, true));
    }
}
