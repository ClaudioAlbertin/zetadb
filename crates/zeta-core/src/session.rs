//! Client sessions and remembered replies (SPEC R-API-6).
//!
//! A session is a client-chosen 128-bit id, registered once. Every write
//! sent in it carries a sequence number; the reply to sequence number `s`
//! is kept in slot `s mod SESSION_WINDOW`, together with `s`. A retry finds its
//! reply there instead of executing again. It becomes durable together with
//! the write's effects: the meta group commits both at once, the others keep
//! it in memory until then ([`Unstored`]).
//!
//! Each shard has sessions of its own, which stay with it whichever group
//! owns it. Its state holds, per session, a header with the session
//! clock's value when it was last used, and its reply slots (see
//! [`crate::layout`]). The clock counts every registration and every
//! request in a session of the shard, so eviction of the least recently used
//! session is the same on every replica. [`Sessions`] is an in-memory index of
//! the headers, rebuilt from them when the database opens.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{RwLock, RwLockReadGuard};

use crate::error::{Error, Result};
use crate::layout;
use crate::limits::limit_name;
use crate::lsm::Late;
use crate::map::Map;
use crate::tuple::{Component, Tuple};
use crate::types::{Origin, TxnOutcome, TxnPart, WriteOutcome};

/// A reply kept for a retry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Remembered {
    Write(Result<WriteOutcome>),
    Txn(Result<TxnOutcome>),
}

/// What became of a request in a session, before executing it.
#[derive(Debug, PartialEq, Eq)]
pub enum Admission {
    /// Execute it, and remember the reply.
    Execute,
    /// Already executed: answer with this.
    Answer(Remembered),
    /// Refuse it without executing: the session is unknown, or the slot
    /// holds a newer request so the outcome is forgotten.
    Refuse(Error),
}

/// Decide what to do with a request, given its session's slot.
/// `slot` is the encoded reply in the origin's slot, if any; it is decoded
/// only when it answers this very request, a retry.
pub fn admit(known: bool, origin: Origin, slot: Option<&[u8]>) -> Result<Admission> {
    if !known {
        return Ok(Admission::Refuse(Error::SessionExpired));
    }
    let Some(slot) = slot else {
        return Ok(Admission::Execute);
    };
    let seq = Tuple::first_u64(slot).ok_or_else(bad)?;
    Ok(if seq == origin.seq {
        let (_, r) = decode_reply(slot)?;
        Admission::Answer(r)
    } else if seq > origin.seq {
        Admission::Refuse(Error::Unavailable(
            "the outcome of this retry is unknown: its reply was forgotten".into(),
        ))
    } else {
        Admission::Execute
    })
}

/// The slot a sequence number's reply lives in.
pub fn slot(seq: u64) -> u16 {
    (seq % crate::limits::SESSION_WINDOW) as u16
}

/// What the engine does not have yet of the sessions of a group's shards: the
/// replies of the latest requests, and which sessions they used. The log has
/// those requests until the engine's state becomes durable, so it is stored only
/// then ([`Aside`]), or before the state goes elsewhere: each reply once at
/// most, and none that a later one replaced before.
#[derive(Default)]
pub struct Unstored {
    /// By shard and session.
    sessions: BTreeMap<(u32, u128), Held>,
    /// See [`Unstored::bytes`].
    bytes: usize,
}

/// About what an entry takes in memory besides its reply.
const ENTRY_BYTES: usize = 64;

/// That of one session.
#[derive(Default)]
struct Held {
    /// The clock's value when it was last used, if it was.
    used: Option<u64>,
    /// Encoded replies by slot, each with its request's number.
    replies: Map<u16, (u64, Vec<u8>)>,
}

impl Unstored {
    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    /// About how much memory it takes.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// What it has of a session, which is counted from now on.
    fn of(&mut self, shard: u32, session: u128) -> &mut Held {
        let bytes = &mut self.bytes;
        self.sessions.entry((shard, session)).or_insert_with(|| {
            *bytes += ENTRY_BYTES;
            Held::default()
        })
    }

    /// Note that a session was used when the clock was at `clock`.
    pub fn used(&mut self, shard: u32, session: u128, clock: u64) {
        self.of(shard, session).used = Some(clock);
    }

    /// The engine has when a session was last used.
    pub fn use_stored(&mut self, shard: u32, session: u128) {
        if let Some(of) = self.sessions.get_mut(&(shard, session)) {
            of.used = None;
        }
    }

    /// The number and the reply in the slot of `o`.
    pub fn get(&self, o: Origin) -> Option<&(u64, Vec<u8>)> {
        let of = self.sessions.get(&(o.shard, o.session))?;
        of.replies.get(&slot(o.seq))
    }

    /// Put a reply in its slot.
    pub fn put(&mut self, o: Origin, reply: Vec<u8>) {
        self.bytes += ENTRY_BYTES + reply.len();
        let of = self.of(o.shard, o.session);
        let before = of.replies.insert(slot(o.seq), (o.seq, reply));
        self.bytes -= before.map_or(0, |(_, r)| ENTRY_BYTES + r.len());
    }

    /// The highest number that has a reply.
    pub fn newest(&self, shard: u32, session: u128) -> Option<u64> {
        let of = self.sessions.get(&(shard, session))?;
        of.replies.values().map(|(seq, _)| *seq).max()
    }

    /// Forget a session.
    pub fn remove(&mut self, shard: u32, session: u128) {
        let Some(of) = self.sessions.remove(&(shard, session)) else {
            return;
        };
        let replies = of.replies.values().map(|(_, r)| ENTRY_BYTES + r.len());
        self.bytes -= ENTRY_BYTES + replies.sum::<usize>();
    }

    /// Pass each entry to `add`, as key and value.
    pub fn each(&self, add: &mut dyn FnMut(&[u8], &[u8])) {
        for ((shard, id), of) in &self.sessions {
            if let Some(used) = of.used {
                add(&layout::session_key(*shard, *id), &encode_header(used));
            }
            for (slot, (_, reply)) in &of.replies {
                add(&layout::reply_key(*shard, *id, *slot), reply);
            }
        }
    }
}

/// The same once the memtable it belongs to is frozen, whose flush stores it.
/// Empty once the engine has it.
pub struct Aside {
    ts: u64,
    all: RwLock<Unstored>,
}

impl Aside {
    pub fn new(ts: u64, all: Unstored) -> Aside {
        let all = RwLock::new(all);
        Aside { ts, all }
    }

    pub fn get(&self) -> RwLockReadGuard<'_, Unstored> {
        // Invariant: no code panics while holding this lock.
        self.all.read().expect("aside lock poisoned")
    }
}

impl Late for Aside {
    fn ts(&self) -> u64 {
        self.ts
    }

    fn each(&self, add: &mut dyn FnMut(&[u8], &[u8])) {
        self.get().each(add);
    }

    fn done(&self) {
        let all = std::mem::take(&mut *self.all.write().expect("aside lock poisoned"));
        // Freed once nobody can wait for it any more.
        drop(all);
    }
}

/// The sessions of a shard, by when each was last used.
#[derive(Clone, Debug, Default)]
pub struct Sessions {
    /// The session clock: bumped by every registration and every request in
    /// a session. The session used last is never evicted, so its header has
    /// the clock.
    clock: u64,
    last_used: BTreeMap<u128, u64>,
    by_use: BTreeSet<(u64, u128)>,
}

impl Sessions {
    pub fn clock(&self) -> u64 {
        self.clock
    }

    /// Another request came in a session: returns the clock as of then. Follow
    /// it with [`Sessions::touch`].
    pub fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    pub fn contains(&self, id: u128) -> bool {
        self.last_used.contains_key(&id)
    }

    pub fn len(&self) -> usize {
        self.last_used.len()
    }

    pub fn is_empty(&self) -> bool {
        self.last_used.is_empty()
    }

    /// Record that `id` was used at clock `at` (adding it if new).
    pub fn touch(&mut self, id: u128, at: u64) {
        if let Some(old) = self.last_used.insert(id, at) {
            self.by_use.remove(&(old, id));
        }
        self.by_use.insert((at, id));
        self.clock = self.clock.max(at);
    }

    pub fn remove(&mut self, id: u128) {
        if let Some(old) = self.last_used.remove(&id) {
            self.by_use.remove(&(old, id));
        }
    }

    /// The session used least recently.
    pub fn oldest(&self) -> Option<u128> {
        self.by_use.first().map(|&(_, id)| id)
    }
}

/// A session header: when it was last used.
pub fn encode_header(at: u64) -> [u8; 8] {
    at.to_be_bytes()
}

pub fn decode_header(v: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(v.try_into().map_err(|_| {
        Error::Corruption("bad session header".into())
    })?))
}

// Reply encoding: one tuple, `seq, kind, ...`.
const WRITE_OK: u64 = 0;
const WRITE_ERR: u64 = 1;
const TXN_COMMITTED: u64 = 2;
const TXN_ABORTED: u64 = 3;
const TXN_ERR: u64 = 4;

pub fn encode_reply(seq: u64, r: &Remembered) -> Vec<u8> {
    let mut c = Vec::with_capacity(8);
    c.push(Component::U64(seq));
    match r {
        Remembered::Write(Ok(o)) => {
            c.push(Component::U64(WRITE_OK));
            outcome(&mut c, o);
        }
        Remembered::Write(Err(e)) => {
            c.push(Component::U64(WRITE_ERR));
            error(&mut c, e);
        }
        Remembered::Txn(Ok(TxnOutcome::Committed(outs))) => {
            c.push(Component::U64(TXN_COMMITTED));
            c.push(Component::U64(outs.len() as u64));
            for o in outs {
                outcome(&mut c, o);
            }
        }
        Remembered::Txn(Ok(TxnOutcome::Aborted(parts))) => {
            c.push(Component::U64(TXN_ABORTED));
            c.push(Component::U64(parts.len() as u64));
            for (p, e) in parts {
                let (kind, i) = match p {
                    TxnPart::Condition(i) => (0, *i),
                    TxnPart::Op(i) => (1, *i),
                };
                c.push(Component::U64(kind));
                c.push(Component::U64(i as u64));
                error(&mut c, e);
            }
        }
        Remembered::Txn(Err(e)) => {
            c.push(Component::U64(TXN_ERR));
            error(&mut c, e);
        }
    }
    Tuple(c).encode()
}

pub fn decode_reply(v: &[u8]) -> Result<(u64, Remembered)> {
    let t = Tuple::decode(v)?;
    let mut r = Reader(t.0.into_iter());
    let seq = r.u64()?;
    let reply = match r.u64()? {
        WRITE_OK => Remembered::Write(Ok(r.outcome()?)),
        WRITE_ERR => Remembered::Write(Err(r.error()?)),
        TXN_COMMITTED => {
            let n = r.len()?;
            let mut outs = Vec::with_capacity(n);
            for _ in 0..n {
                outs.push(r.outcome()?);
            }
            Remembered::Txn(Ok(TxnOutcome::Committed(outs)))
        }
        TXN_ABORTED => {
            let n = r.len()?;
            let mut parts = Vec::with_capacity(n);
            for _ in 0..n {
                let kind = r.u64()?;
                let i = r.u64()? as usize;
                let p = match kind {
                    0 => TxnPart::Condition(i),
                    1 => TxnPart::Op(i),
                    _ => return Err(bad()),
                };
                parts.push((p, r.error()?));
            }
            Remembered::Txn(Ok(TxnOutcome::Aborted(parts)))
        }
        TXN_ERR => Remembered::Txn(Err(r.error()?)),
        _ => return Err(bad()),
    };
    if r.0.next().is_some() {
        return Err(bad());
    }
    Ok((seq, reply))
}

fn bad() -> Error {
    Error::Corruption("bad remembered reply".into())
}

fn outcome(c: &mut Vec<Component>, o: &WriteOutcome) {
    match o {
        WriteOutcome::Written { version } => {
            c.push(Component::U64(0));
            c.push(Component::U64(*version));
        }
        WriteOutcome::Deleted { existed } => {
            c.push(Component::U64(1));
            c.push(Component::Bool(*existed));
        }
        WriteOutcome::Added { version, value } => {
            c.push(Component::U64(2));
            c.push(Component::U64(*version));
            c.push(Component::I64(*value));
        }
    }
}

fn error(c: &mut Vec<Component>, e: &Error) {
    let s = |c: &mut Vec<Component>, code: u64, m: &str| {
        c.push(Component::U64(code));
        c.push(Component::String(m.to_string()));
    };
    match e {
        Error::KeyspaceNotFound(m) => s(c, 1, m),
        Error::IndexNotFound(m) => s(c, 2, m),
        Error::AlreadyExists(m) => s(c, 3, m),
        Error::NotFound => c.push(Component::U64(4)),
        Error::ConditionFailed { current_version } => {
            c.push(Component::U64(5));
            c.push(current_version.map_or(Component::Null, Component::U64));
        }
        Error::UniqueViolation { index } => s(c, 6, index),
        Error::LimitExceeded(m) => s(c, 7, m),
        Error::InvalidArgument(m) => s(c, 8, m),
        // The hint is for the moment it was given: not remembered.
        Error::Overloaded { .. } => c.push(Component::U64(9)),
        Error::DeadlineExceeded => c.push(Component::U64(10)),
        Error::Unavailable(m) | Error::UnknownOutcome(m) => s(c, 11, m),
        Error::Storage(m) => s(c, 12, m),
        Error::Corruption(m) => s(c, 13, m),
        Error::NotLeader { leader } => {
            c.push(Component::U64(14));
            c.push(
                leader
                    .as_ref()
                    .map_or(Component::Null, |l| Component::String(l.clone())),
            );
        }
        Error::SessionExpired => c.push(Component::U64(15)),
        Error::OutOfRange { value } => {
            c.push(Component::U64(16));
            c.push(Component::I64(*value));
        }
        Error::SnapshotExpired => c.push(Component::U64(19)),
        Error::CursorExpired => c.push(Component::U64(21)),
        Error::NotResolved { resolved } => {
            c.push(Component::U64(20));
            c.push(Component::U64(*resolved));
        }
    }
}

struct Reader(std::vec::IntoIter<Component>);

impl Reader {
    fn u64(&mut self) -> Result<u64> {
        match self.0.next() {
            Some(Component::U64(v)) => Ok(v),
            _ => Err(bad()),
        }
    }

    /// A count of items that follow, each at least one component.
    fn len(&mut self) -> Result<usize> {
        let n = self.u64()? as usize;
        if n > self.0.len() {
            return Err(bad());
        }
        Ok(n)
    }

    fn string(&mut self) -> Result<String> {
        match self.0.next() {
            Some(Component::String(s)) => Ok(s),
            _ => Err(bad()),
        }
    }

    fn outcome(&mut self) -> Result<WriteOutcome> {
        Ok(match self.u64()? {
            0 => WriteOutcome::Written {
                version: self.u64()?,
            },
            1 => match self.0.next() {
                Some(Component::Bool(existed)) => WriteOutcome::Deleted { existed },
                _ => return Err(bad()),
            },
            2 => WriteOutcome::Added {
                version: self.u64()?,
                value: self.i64()?,
            },
            _ => return Err(bad()),
        })
    }

    fn i64(&mut self) -> Result<i64> {
        match self.0.next() {
            Some(Component::I64(v)) => Ok(v),
            _ => Err(bad()),
        }
    }

    fn error(&mut self) -> Result<Error> {
        Ok(match self.u64()? {
            1 => Error::KeyspaceNotFound(self.string()?),
            2 => Error::IndexNotFound(self.string()?),
            3 => Error::AlreadyExists(self.string()?),
            4 => Error::NotFound,
            5 => Error::ConditionFailed {
                current_version: match self.0.next() {
                    Some(Component::Null) => None,
                    Some(Component::U64(v)) => Some(v),
                    _ => return Err(bad()),
                },
            },
            6 => Error::UniqueViolation {
                index: self.string()?,
            },
            7 => Error::LimitExceeded(limit_name(&self.string()?)),
            8 => Error::InvalidArgument(self.string()?),
            9 => Error::Overloaded {
                retry_after_ms: None,
            },
            10 => Error::DeadlineExceeded,
            11 => Error::Unavailable(self.string()?),
            12 => Error::Storage(self.string()?),
            13 => Error::Corruption(self.string()?),
            14 => Error::NotLeader {
                leader: match self.0.next() {
                    Some(Component::Null) => None,
                    Some(Component::String(s)) => Some(s),
                    _ => return Err(bad()),
                },
            },
            15 => Error::SessionExpired,
            16 => Error::OutOfRange { value: self.i64()? },
            19 => Error::SnapshotExpired,
            21 => Error::CursorExpired,
            20 => Error::NotResolved {
                resolved: self.u64()?,
            },
            _ => return Err(bad()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-API-6
    #[test]
    fn replies_round_trip() {
        let errors = vec![
            Error::KeyspaceNotFound("k".into()),
            Error::IndexNotFound("i".into()),
            Error::AlreadyExists("a".into()),
            Error::NotFound,
            Error::ConditionFailed {
                current_version: None,
            },
            Error::ConditionFailed {
                current_version: Some(9),
            },
            Error::UniqueViolation { index: "u".into() },
            Error::LimitExceeded("key size"),
            Error::InvalidArgument("x".into()),
            Error::Overloaded {
                retry_after_ms: None,
            },
            Error::DeadlineExceeded,
            Error::Unavailable("u".into()),
            Error::Storage("s".into()),
            Error::Corruption("c".into()),
            Error::NotLeader { leader: None },
            Error::NotLeader {
                leader: Some("n1:7400".into()),
            },
            Error::SessionExpired,
            Error::OutOfRange { value: i64::MIN },
        ];
        let mut replies = vec![
            Remembered::Write(Ok(WriteOutcome::Written { version: 3 })),
            Remembered::Write(Ok(WriteOutcome::Added {
                version: 4,
                value: i64::MIN,
            })),
            Remembered::Write(Ok(WriteOutcome::Deleted { existed: true })),
            Remembered::Txn(Ok(TxnOutcome::Committed(vec![
                WriteOutcome::Written { version: 1 },
                WriteOutcome::Deleted { existed: false },
            ]))),
            Remembered::Txn(Ok(TxnOutcome::Committed(vec![]))),
            Remembered::Txn(Ok(TxnOutcome::Aborted(
                errors
                    .iter()
                    .enumerate()
                    .map(|(i, e)| {
                        let p = if i % 2 == 0 {
                            TxnPart::Condition(i)
                        } else {
                            TxnPart::Op(i)
                        };
                        (p, e.clone())
                    })
                    .collect(),
            ))),
        ];
        for e in errors {
            replies.push(Remembered::Write(Err(e.clone())));
            replies.push(Remembered::Txn(Err(e)));
        }
        for (seq, r) in replies.into_iter().enumerate() {
            let seq = seq as u64 * 1_000_003;
            assert_eq!(decode_reply(&encode_reply(seq, &r)).unwrap(), (seq, r));
        }
        assert!(decode_reply(&Tuple(vec![Component::U64(1)]).encode()).is_err());
    }

    // spec: R-API-6
    #[test]
    fn admission() {
        let o = Origin {
            shard: 1,
            session: 7,
            seq: 5,
        };
        let r = Remembered::Write(Ok(WriteOutcome::Deleted { existed: true }));
        let slot = |seq| encode_reply(seq, &r);
        assert_eq!(
            admit(false, o, None).unwrap(),
            Admission::Refuse(Error::SessionExpired)
        );
        assert_eq!(admit(true, o, None).unwrap(), Admission::Execute);
        assert_eq!(
            admit(true, o, Some(&slot(5 - 1))).unwrap(),
            Admission::Execute
        );
        assert_eq!(
            admit(true, o, Some(&slot(5))).unwrap(),
            Admission::Answer(r.clone())
        );
        assert!(matches!(
            admit(true, o, Some(&slot(5 + 1024))).unwrap(),
            Admission::Refuse(Error::Unavailable(_))
        ));
        // A slot that is not a reply is corruption, not a fresh request.
        assert!(admit(true, o, Some(b"junk")).is_err());
    }

    #[test]
    fn least_recently_used_goes_first() {
        let mut s = Sessions::default();
        s.touch(1, 10);
        s.touch(2, 11);
        s.touch(1, 12);
        assert_eq!(s.oldest(), Some(2));
        s.remove(2);
        assert_eq!(s.oldest(), Some(1));
        assert_eq!(s.len(), 1);
    }
}
