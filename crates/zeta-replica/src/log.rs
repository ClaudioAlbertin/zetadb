//! The durable Raft log: the node's only write-ahead log (E-0034).
//!
//! A sequence of segment files `raft-<id>.log`, each an append-only series
//! of checksummed records:
//!
//! ```text
//! record  := len:u32le  crc32c:u32le  kind:u8  body       (len = 1 + |body|)
//! ENTRIES := count:u32le  (n:u32le  eraftpb.Entry[n])*    entries i, i+1, ...
//! HARD    := term:u64le  vote:u64le  commit:u64le
//! COMPACT := index:u64le  term:u64le                     entries <= index gone
//! RESET   := index:u64le  term:u64le      a snapshot at index: all entries gone
//! ```
//!
//! Recovery replays every segment in order. An ENTRIES record starting at
//! index `i` replaces every entry at or after `i`, so a follower's
//! conflicting suffix is truncated without rewriting files. The last
//! segment may end in a torn record (a crash during a write); recovery cuts
//! the file back to its last valid record. A bad record anywhere else is
//! corruption.
//!
//! Entries above the compaction point are kept in memory, which bounds the
//! log by the compaction policy (see `replica.rs`). Whole segments below the
//! compaction point are deleted.
//!
//! Appends become durable asynchronously (E-0048): [`RaftLog::flush`] hands
//! the encoded records to a [`LogWriter`] as a numbered [`LogJob`], and the
//! caller learns from [`LogWriter::completed`] when they are on disk. Jobs
//! complete in order. Everything else (rotation, compaction, snapshot
//! resets) first waits for every job in flight, so it runs as before.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;

use protobuf::Message as _;
use raft::prelude::{ConfState, Entry, HardState};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use zeta_core::vfs::{Vfs, VfsFile};

use zeta_core::crc::crc32c;

/// A segment is closed and a new one started once it reaches this size.
pub const SEGMENT_BYTES: u64 = 64 << 20;
/// Records larger than this are corruption, not data (bounds recovery memory).
const MAX_RECORD: usize = 256 << 20;
const HEADER: usize = 8;

const KIND_ENTRIES: u8 = 1;
const KIND_HARD: u8 = 2;
const KIND_COMPACT: u8 = 3;
const KIND_RESET: u8 = 4;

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
}

impl LogJob {
    /// Write the records without making them durable.
    pub fn write(&self) -> io::Result<()> {
        self.file.write(self.offset, &self.data)
    }
}

/// Runs [`LogJob`]s in the order they are submitted.
pub trait LogWriter: Send + Sync {
    fn submit(&self, job: LogJob) -> io::Result<()>;
    /// Return once every submitted job is durable.
    fn wait_all(&self) -> io::Result<()>;
    /// The number of the last durable job (all before it are durable too).
    /// An error means a job failed: the log is unusable.
    fn completed(&self) -> io::Result<u64>;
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

    fn completed(&self) -> io::Result<u64> {
        Ok(self.done.load(std::sync::atomic::Ordering::Acquire))
    }
}

struct Closed {
    id: u64,
    /// Highest entry index written to the segment (0 if none).
    max_index: u64,
}

pub struct RaftLog {
    vfs: Arc<dyn Vfs>,
    file: VfsFile,
    file_id: u64,
    file_len: u64,
    file_max_index: u64,
    segment_bytes: u64,
    closed: Vec<Closed>,
    /// Encoded records not yet written.
    pending: Vec<u8>,
    hard: HardState,
    conf: ConfState,
    /// The compaction point: entries up to here are gone.
    snap_index: u64,
    snap_term: u64,
    /// Entries `snap_index + 1 ..= last_index`.
    entries: VecDeque<Entry>,
    entry_bytes: u64,
    snapshotter: Option<Snapshotter>,
    writer: Arc<dyn LogWriter>,
    /// The number of the last job submitted.
    submitted: u64,
}

impl RaftLog {
    /// Open the log in `vfs`, recovering whatever is there. `conf` is the
    /// (static, in stage 2) group membership.
    pub fn open(vfs: Arc<dyn Vfs>, conf: ConfState) -> io::Result<RaftLog> {
        Self::open_with(vfs, conf, SEGMENT_BYTES, Arc::new(InlineWriter::default()))
    }

    /// [`RaftLog::open`] with a different segment size (tests use small
    /// segments to exercise rotation).
    pub fn open_with(
        vfs: Arc<dyn Vfs>,
        conf: ConfState,
        segment_bytes: u64,
        writer: Arc<dyn LogWriter>,
    ) -> io::Result<RaftLog> {
        let mut ids: Vec<u64> = vfs.list()?.iter().filter_map(|n| segment_id(n)).collect();
        ids.sort_unstable();
        let mut st = Replay::default();
        let mut closed = Vec::with_capacity(ids.len());
        for (i, &id) in ids.iter().enumerate() {
            let last = i + 1 == ids.len();
            let max_index = st.replay_segment(&*vfs, id, last)?;
            closed.push(Closed { id, max_index });
        }
        if let Some(g) = st.gap {
            return Err(corrupt(format!("the log has a gap before index {}", g + 1)));
        }
        let file_id = ids.last().map_or(1, |l| l + 1);
        let file = vfs.open(&segment_name(file_id))?;
        let mut log = RaftLog {
            vfs,
            file,
            file_id,
            file_len: 0,
            file_max_index: 0,
            segment_bytes,
            closed,
            pending: Vec::with_capacity(1 << 20),
            hard: st.hard,
            conf,
            snap_index: st.snap_index,
            snap_term: st.snap_term,
            entry_bytes: st.entries.iter().map(|e| e.data.len() as u64).sum(),
            entries: st.entries,
            snapshotter: None,
            submitted: writer.completed()?,
            writer,
        };
        // Start every run in a fresh segment that restates the state, so
        // older segments are never written again.
        log.push_hard();
        log.push_compact();
        log.sync()?;
        log.vfs.sync_dir()?;
        Ok(log)
    }

    pub fn set_snapshotter(&mut self, s: Snapshotter) {
        self.snapshotter = Some(s);
    }

    /// Replace the whole log with a snapshot point: every entry is gone and
    /// the log continues after `index`. The state machine must already hold
    /// the snapshot durably.
    pub fn apply_snapshot(&mut self, index: u64, term: u64) -> io::Result<()> {
        self.entries.clear();
        self.entry_bytes = 0;
        self.snap_index = index;
        self.snap_term = term;
        self.hard.commit = self.hard.commit.max(index);
        let start = self.begin_record(KIND_RESET);
        for v in [index, term] {
            self.pending.extend_from_slice(&v.to_le_bytes());
        }
        self.end_record(start);
        self.push_hard();
        self.sync()?;
        if !self.closed.is_empty() {
            for c in std::mem::take(&mut self.closed) {
                self.vfs.remove(&segment_name(c.id))?;
            }
            self.vfs.sync_dir()?;
        }
        Ok(())
    }

    pub fn hard_state(&self) -> &HardState {
        &self.hard
    }

    pub fn first(&self) -> u64 {
        self.snap_index + 1
    }

    pub fn last(&self) -> u64 {
        self.snap_index + self.entries.len() as u64
    }

    pub fn snap_index(&self) -> u64 {
        self.snap_index
    }

    /// Bytes of entry payload held (in memory and in live segments).
    pub fn entry_bytes(&self) -> u64 {
        self.entry_bytes
    }

    /// Append `ents`, replacing any existing entries at or after the first
    /// one's index. Not durable until [`RaftLog::sync`].
    pub fn append(&mut self, ents: &[Entry]) -> io::Result<()> {
        let Some(first) = ents.first() else {
            return Ok(());
        };
        let at = first.index;
        // Invariant: Raft never rewrites committed entries, and we compact
        // only applied (so committed) entries.
        assert!(
            at > self.snap_index && at <= self.last() + 1,
            "append at {at} outside ({}, {}]",
            self.snap_index,
            self.last() + 1
        );
        while self.last() >= at {
            let e = self.entries.pop_back().expect("last() >= at > snap_index");
            self.entry_bytes -= e.data.len() as u64;
        }
        let start = self.begin_record(KIND_ENTRIES);
        self.pending
            .extend_from_slice(&(ents.len() as u32).to_le_bytes());
        for (i, e) in ents.iter().enumerate() {
            assert_eq!(e.index, at + i as u64, "entries must be contiguous");
            let len_at = self.pending.len();
            self.pending.extend_from_slice(&[0; 4]);
            e.write_to_vec(&mut self.pending).map_err(io_err)?;
            let n = (self.pending.len() - len_at - 4) as u32;
            self.pending[len_at..len_at + 4].copy_from_slice(&n.to_le_bytes());
            self.entry_bytes += e.data.len() as u64;
            self.entries.push_back(e.clone());
        }
        self.end_record(start);
        self.file_max_index = self.file_max_index.max(self.last());
        Ok(())
    }

    /// Record the term and vote (and commit index). Not durable until
    /// [`RaftLog::sync`].
    pub fn set_hard_state(&mut self, hs: HardState) {
        self.hard = hs;
        self.push_hard();
    }

    /// Advance the commit index in memory only. Losing it in a crash is
    /// harmless: it is restored from the state machine's applied index or
    /// relearned from the leader.
    pub fn set_commit(&mut self, commit: u64) {
        self.hard.commit = commit;
    }

    /// Start making everything appended so far durable. Returns the number
    /// of the job that covers it ([`LogWriter::completed`] reaches it once
    /// it is durable); with nothing to write, the last job submitted.
    pub fn flush(&mut self) -> io::Result<u64> {
        if self.pending.is_empty() {
            return Ok(self.submitted);
        }
        self.submitted += 1;
        let data = std::mem::replace(&mut self.pending, Vec::with_capacity(64 << 10));
        let len = data.len() as u64;
        self.writer.submit(LogJob {
            number: self.submitted,
            file: self.file.clone(),
            offset: self.file_len,
            data,
        })?;
        self.file_len += len;
        let job = self.submitted;
        if self.file_len >= self.segment_bytes {
            // The next segment is created only once this one is wholly
            // durable, so only the last segment can end in a torn record.
            self.writer.wait_all()?;
            self.rotate()?;
        }
        Ok(job)
    }

    /// Write everything appended so far and make it durable.
    pub fn sync(&mut self) -> io::Result<()> {
        self.flush()?;
        self.writer.wait_all()
    }

    /// The log's writer.
    pub fn writer(&self) -> &Arc<dyn LogWriter> {
        &self.writer
    }

    /// Discard entries up to `index`, which the caller has made durable
    /// elsewhere (a state machine checkpoint), and delete segments that hold
    /// nothing newer.
    pub fn compact(&mut self, index: u64) -> io::Result<()> {
        if index <= self.snap_index {
            return Ok(());
        }
        assert!(index <= self.last(), "compact past the end of the log");
        self.snap_term = self.entry(index).term;
        while self.snap_index < index {
            let e = self.entries.pop_front().expect("index <= last");
            self.entry_bytes -= e.data.len() as u64;
            self.snap_index += 1;
        }
        self.push_compact();
        self.sync()?;
        let before = self.closed.len();
        let mut i = 0;
        while i < self.closed.len() {
            if self.closed[i].max_index <= index {
                let c = self.closed.remove(i);
                self.vfs.remove(&segment_name(c.id))?;
            } else {
                i += 1;
            }
        }
        if self.closed.len() != before {
            self.vfs.sync_dir()?;
        }
        Ok(())
    }

    fn entry(&self, index: u64) -> &Entry {
        &self.entries[(index - self.snap_index - 1) as usize]
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.closed.push(Closed {
            id: self.file_id,
            max_index: self.file_max_index,
        });
        self.file_id += 1;
        self.file = self.vfs.open(&segment_name(self.file_id))?;
        self.file_len = 0;
        self.file_max_index = 0;
        self.push_hard();
        self.push_compact();
        self.sync()?;
        self.vfs.sync_dir()
    }

    fn begin_record(&mut self, kind: u8) -> usize {
        let start = self.pending.len();
        self.pending.extend_from_slice(&[0; HEADER]);
        self.pending.push(kind);
        start
    }

    fn end_record(&mut self, start: usize) {
        let body = &self.pending[start + HEADER..];
        let len = body.len() as u32;
        let crc = crc32c(body);
        self.pending[start..start + 4].copy_from_slice(&len.to_le_bytes());
        self.pending[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
    }

    fn push_hard(&mut self) {
        let start = self.begin_record(KIND_HARD);
        for v in [self.hard.term, self.hard.vote, self.hard.commit] {
            self.pending.extend_from_slice(&v.to_le_bytes());
        }
        self.end_record(start);
    }

    fn push_compact(&mut self) {
        let start = self.begin_record(KIND_COMPACT);
        for v in [self.snap_index, self.snap_term] {
            self.pending.extend_from_slice(&v.to_le_bytes());
        }
        self.end_record(start);
    }
}

#[derive(Default)]
struct Replay {
    hard: HardState,
    snap_index: u64,
    snap_term: u64,
    entries: VecDeque<Entry>,
    /// Entries resumed after a gap at this index. Legitimate only if a later
    /// COMPACT record covers it (the segments before it were deleted).
    gap: Option<u64>,
}

impl Replay {
    fn last(&self) -> u64 {
        self.snap_index + self.entries.len() as u64
    }

    /// Replay one segment; returns the highest entry index it holds. The
    /// last segment's torn tail is cut off.
    fn replay_segment(&mut self, vfs: &dyn Vfs, id: u64, last: bool) -> io::Result<u64> {
        let file = vfs.open(&segment_name(id))?;
        let len = file.len().map_err(io_err)? as usize;
        let mut data = vec![0u8; len];
        file.read(0, &mut data).map_err(io_err)?;
        let mut pos = 0;
        let mut max_index = 0;
        while pos < len {
            let Some(body) = valid_record(&data[pos..]) else {
                if last {
                    // A torn write at the tail: cut it off, so a later
                    // append can never be followed by stale bytes.
                    file.set_len(pos as u64).map_err(io_err)?;
                    break;
                }
                return Err(corrupt(format!("segment {id}: bad record at offset {pos}")));
            };
            pos += HEADER + body.len();
            max_index = max_index.max(self.apply(id, body)?);
        }
        if last {
            // After a crash of the process alone, the tail may still be only
            // in the operating system's cache: what replay saw must be
            // durable before anything relies on it (votes, acknowledgements,
            // the state machine's freeze limit), and before a newer segment
            // makes this one no longer the last.
            file.sync_data().map_err(io_err)?;
        }
        Ok(max_index)
    }

    fn apply(&mut self, id: u64, body: &[u8]) -> io::Result<u64> {
        let bad = |what: &str| corrupt(format!("segment {id}: {what}"));
        let (kind, mut b) = (body[0], &body[1..]);
        let u64_at = |b: &mut &[u8]| -> io::Result<u64> {
            let (v, rest) = b.split_at_checked(8).ok_or_else(|| bad("short record"))?;
            *b = rest;
            Ok(u64::from_le_bytes(v.try_into().expect("8 bytes")))
        };
        match kind {
            KIND_HARD => {
                self.hard.term = u64_at(&mut b)?;
                self.hard.vote = u64_at(&mut b)?;
                self.hard.commit = u64_at(&mut b)?;
                Ok(0)
            }
            KIND_COMPACT => {
                let index = u64_at(&mut b)?;
                let term = u64_at(&mut b)?;
                if index >= self.snap_index {
                    // Everything up to `index` is durable in the state
                    // machine, so dropping it is always safe, even entries
                    // replay has not seen (their segments are deleted).
                    let drop = ((index - self.snap_index) as usize).min(self.entries.len());
                    self.entries.drain(..drop);
                    self.snap_index = index;
                    self.snap_term = term;
                    if self.gap.is_some_and(|g| g <= index) {
                        self.gap = None;
                    }
                }
                Ok(0)
            }
            KIND_RESET => {
                self.entries.clear();
                self.snap_index = u64_at(&mut b)?;
                self.snap_term = u64_at(&mut b)?;
                self.gap = None;
                Ok(0)
            }
            KIND_ENTRIES => {
                let (n, mut rest) = b.split_at_checked(4).ok_or_else(|| bad("short record"))?;
                let n = u32::from_le_bytes(n.try_into().expect("4 bytes"));
                let mut max = 0;
                for _ in 0..n {
                    let (l, r) = rest.split_at_checked(4).ok_or_else(|| bad("short entry"))?;
                    let l = u32::from_le_bytes(l.try_into().expect("4 bytes")) as usize;
                    let (e, r) = r.split_at_checked(l).ok_or_else(|| bad("short entry"))?;
                    rest = r;
                    let e = Entry::parse_from_bytes(e).map_err(|_| bad("undecodable entry"))?;
                    max = e.index;
                    if e.index <= self.snap_index {
                        continue; // compacted
                    }
                    if e.index > self.last() + 1 {
                        // Earlier segments were deleted after a compaction
                        // whose record comes later in this segment.
                        self.entries.clear();
                        self.snap_index = e.index - 1;
                        self.snap_term = 0;
                        self.gap = Some(e.index - 1);
                    }
                    let keep = (e.index - self.snap_index - 1) as usize;
                    self.entries.truncate(keep);
                    self.entries.push_back(e);
                }
                Ok(max)
            }
            _ => Err(bad("unknown record kind")),
        }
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
            hard_state: self.hard.clone(),
            conf_state: self.conf.clone(),
        })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _ctx: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low <= self.snap_index {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        if high > self.last() + 1 {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        let from = (low - self.snap_index - 1) as usize;
        let to = (high - self.snap_index - 1) as usize;
        let mut out: Vec<Entry> = self.entries.range(from..to).cloned().collect();
        raft::util::limit_size(&mut out, max_size.into());
        Ok(out)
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
        let mut s = raft::prelude::Snapshot::default();
        s.set_data(data.into());
        let m = s.mut_metadata();
        m.index = index;
        m.term = self.term(index)?;
        m.set_conf_state(self.conf.clone());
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
            ..Default::default()
        };
        log.set_hard_state(hs.clone());
        log.sync().unwrap();
        let log = open(&vfs);
        assert_eq!(terms(&log), vec![(1, 1), (2, 2)]);
        assert_eq!(log.hard_state(), &hs);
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
}
