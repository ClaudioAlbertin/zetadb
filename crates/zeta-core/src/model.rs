//! The reference model (SPEC R-VER-1): a deliberately simple, in-memory,
//! obviously-correct implementation of the data model and API semantics.
//! Randomized tests run the same operations against the model and the real
//! engine and require identical results.
//!
//! The model works on structured tuples only. It never uses the byte encoding
//! except to measure key sizes for limits.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Error, Result};
use crate::limits::*;
use crate::session::Remembered;
use crate::tuple::Tuple;
use crate::types::*;

#[derive(Clone, Debug, Default)]
pub struct Model {
    keyspaces: BTreeMap<String, Keyspace>,
    version: u64,
    /// Client sessions (R-API-6) and the clock that orders their use.
    sessions: BTreeMap<u128, Session>,
    session_clock: u64,
}

#[derive(Clone, Debug, Default)]
struct Session {
    last_used: u64,
    /// Slot → the sequence number answered and its reply.
    replies: BTreeMap<u64, (u64, Remembered)>,
}

#[derive(Clone, Debug, Default)]
struct Keyspace {
    indexes: Vec<IndexDef>,
    records: BTreeMap<Tuple, Rec>,
}

#[derive(Clone, Debug)]
struct Rec {
    value: Vec<u8>,
    version: u64,
    keys: BTreeSet<IndexKey>,
    counters: Counters,
}

/// R-API-7, written out independently of the engine's version: 128-bit
/// arithmetic, then a range check.
fn model_check_changes(changes: &[CounterChange]) -> Result<()> {
    if changes.is_empty() {
        return Err(Error::InvalidArgument("no changes".into()));
    }
    if changes.len() > 8 {
        return Err(Error::LimitExceeded("changes per add"));
    }
    for c in changes {
        if c.counter > 7 {
            return Err(Error::InvalidArgument("no such counter".into()));
        }
        if let (Some(lo), Some(hi)) = (c.min, c.max)
            && lo > hi
        {
            return Err(Error::InvalidArgument("min above max".into()));
        }
    }
    Ok(())
}

fn model_add(mut counters: Counters, changes: &[CounterChange]) -> Result<Counters> {
    for (i, c) in changes.iter().enumerate() {
        let before = counters[c.counter as usize];
        let after = before as i128 + c.delta as i128;
        let lo = c.min.map_or(i64::MIN as i128, |m| m as i128);
        let hi = c.max.map_or(i64::MAX as i128, |m| m as i128);
        if after < lo || after > hi {
            return Err(Error::OutOfRange {
                change: i as u32,
                value: before,
            });
        }
        counters[c.counter as usize] = after as i64;
    }
    Ok(counters)
}

/// A transaction's shape: within the size limit, and with at least one
/// operation or condition.
pub fn check_txn(txn: &Txn) -> Result<()> {
    if txn.conditions.len() + txn.ops.len() > MAX_TXN_PARTS {
        return Err(Error::LimitExceeded("transaction size"));
    }
    if txn.conditions.is_empty() && txn.ops.is_empty() {
        return Err(Error::InvalidArgument("empty transaction".into()));
    }
    Ok(())
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::InvalidArgument("empty name".into()));
    }
    if name.len() > MAX_NAME_BYTES {
        return Err(Error::LimitExceeded("name length"));
    }
    Ok(())
}

fn check_key(t: &Tuple) -> Result<()> {
    if t.is_empty() {
        return Err(Error::InvalidArgument("empty key".into()));
    }
    if t.encode().len() > MAX_KEY_BYTES {
        return Err(Error::LimitExceeded("key size"));
    }
    Ok(())
}

impl Keyspace {
    fn index(&self, name: &str) -> Result<&IndexDef> {
        self.indexes
            .iter()
            .find(|i| i.name == name)
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))
    }

    fn check_keys(&self, keys: &[IndexKey]) -> Result<BTreeSet<IndexKey>> {
        for k in keys {
            self.index(&k.index)?;
            check_key(&k.key)?;
        }
        let set: BTreeSet<IndexKey> = keys.iter().cloned().collect();
        if set.len() > MAX_KEYS_PER_RECORD {
            return Err(Error::LimitExceeded("keys per record"));
        }
        Ok(set)
    }

    fn record(&self, pk: &Tuple) -> Record {
        let r = &self.records[pk];
        Record {
            pk: pk.clone(),
            value: r.value.clone(),
            version: r.version,
            keys: r.keys.iter().cloned().collect(),
            counters: r.counters,
        }
    }
}

impl Model {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply `txn` with versions after `base`, as a cross-range transaction
    /// does that reserved them when it prepared (R-TXN-6). The next version
    /// assigned stays where it was.
    pub fn apply_txn_after(&mut self, base: u64, txn: &Txn) -> Result<TxnOutcome> {
        let now = self.version;
        self.version = base;
        let r = self.apply_txn(txn);
        assert!(
            self.version <= now,
            "the reserved versions came before {now}"
        );
        self.version = now;
        r
    }

    /// Skip `n` versions, as a prepare reserves them (R-TXN-6).
    pub fn reserve_versions(&mut self, n: u64) {
        self.version += n;
    }

    pub fn last_version(&self) -> u64 {
        self.version
    }

    /// Register a client session (R-API-6); when the table is full, evict
    /// the session used least recently.
    pub fn register_session(&mut self, id: u128) {
        self.session_clock += 1;
        if !self.sessions.contains_key(&id) && self.sessions.len() >= MAX_SESSIONS {
            let oldest = self
                .sessions
                .iter()
                .map(|(id, s)| (s.last_used, *id))
                .min()
                .map(|(_, id)| id);
            if let Some(oldest) = oldest {
                self.sessions.remove(&oldest);
            }
        }
        self.sessions.entry(id).or_default().last_used = self.session_clock;
    }

    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// What a request in a session gets before it is executed: `Some` if
    /// it is not to be executed.
    fn admit(&mut self, o: Origin) -> Option<Result<Remembered>> {
        let Some(s) = self.sessions.get_mut(&o.session) else {
            return Some(Err(Error::SessionExpired));
        };
        self.session_clock += 1;
        s.last_used = self.session_clock;
        match s.replies.get(&(o.seq % SESSION_WINDOW)) {
            Some((seq, r)) if *seq == o.seq => Some(Ok(r.clone())),
            Some((seq, _)) if *seq > o.seq => {
                Some(Err(Error::Unavailable("reply forgotten".into())))
            }
            _ => None,
        }
    }

    fn remember(&mut self, o: Origin, r: Remembered) {
        if let Some(s) = self.sessions.get_mut(&o.session) {
            s.replies.insert(o.seq % SESSION_WINDOW, (o.seq, r));
        }
    }

    /// [`Model::apply`] for a write sent in a session: executed once.
    pub fn apply_from(&mut self, origin: Option<Origin>, op: &WriteOp) -> Result<WriteOutcome> {
        let Some(o) = origin else {
            return self.apply(op);
        };
        match self.admit(o) {
            Some(Ok(Remembered::Write(r))) => r,
            Some(Ok(Remembered::Txn(_))) => Err(Error::InvalidArgument("reused".into())),
            Some(Err(e)) => Err(e),
            None => {
                let r = self.apply(op);
                self.remember(o, Remembered::Write(r.clone()));
                r
            }
        }
    }

    /// [`Model::apply_txn`] for a transaction sent in a session.
    pub fn apply_txn_from(&mut self, origin: Option<Origin>, txn: &Txn) -> Result<TxnOutcome> {
        let Some(o) = origin else {
            return self.apply_txn(txn);
        };
        match self.admit(o) {
            Some(Ok(Remembered::Txn(r))) => r,
            Some(Ok(Remembered::Write(_))) => Err(Error::InvalidArgument("reused".into())),
            Some(Err(e)) => Err(e),
            None => {
                let r = self.apply_txn(txn);
                self.remember(o, Remembered::Txn(r.clone()));
                r
            }
        }
    }

    pub fn keyspace_names(&self) -> Vec<String> {
        self.keyspaces.keys().cloned().collect()
    }

    pub fn indexes(&self, keyspace: &str) -> Vec<IndexDef> {
        self.keyspaces
            .get(keyspace)
            .map(|k| k.indexes.clone())
            .unwrap_or_default()
    }

    fn ks(&self, name: &str) -> Result<&Keyspace> {
        self.keyspaces
            .get(name)
            .ok_or_else(|| Error::KeyspaceNotFound(name.to_string()))
    }

    pub fn create_keyspace(&mut self, name: &str, indexes: &[IndexDef]) -> Result<()> {
        check_name(name)?;
        if indexes.len() > MAX_INDEXES_PER_KEYSPACE {
            return Err(Error::LimitExceeded("indexes per keyspace"));
        }
        for (i, d) in indexes.iter().enumerate() {
            check_name(&d.name)?;
            if indexes[..i].iter().any(|o| o.name == d.name) {
                return Err(Error::InvalidArgument("duplicate index".into()));
            }
        }
        if let Some(k) = self.keyspaces.get(name) {
            return if k.indexes == indexes {
                Ok(())
            } else {
                Err(Error::AlreadyExists(name.to_string()))
            };
        }
        self.keyspaces.insert(
            name.to_string(),
            Keyspace {
                indexes: indexes.to_vec(),
                records: BTreeMap::new(),
            },
        );
        Ok(())
    }

    pub fn create_index(&mut self, keyspace: &str, index: &IndexDef) -> Result<()> {
        check_name(&index.name)?;
        let ks = self
            .keyspaces
            .get_mut(keyspace)
            .ok_or_else(|| Error::KeyspaceNotFound(keyspace.to_string()))?;
        if let Some(i) = ks.indexes.iter().find(|i| i.name == index.name) {
            return if i.unique == index.unique {
                Ok(())
            } else {
                Err(Error::AlreadyExists(index.name.clone()))
            };
        }
        if ks.indexes.len() >= MAX_INDEXES_PER_KEYSPACE {
            return Err(Error::LimitExceeded("indexes per keyspace"));
        }
        ks.indexes.push(index.clone());
        Ok(())
    }

    pub fn apply(&mut self, op: &WriteOp) -> Result<WriteOutcome> {
        let ks = self.ks(op.keyspace())?;
        let (pk, cond) = match op {
            WriteOp::Put { pk, cond, .. }
            | WriteOp::AddKeys { pk, cond, .. }
            | WriteOp::RemoveKeys { pk, cond, .. }
            | WriteOp::Delete { pk, cond, .. }
            | WriteOp::Add { pk, cond, .. } => (pk, cond),
        };
        check_key(pk)?;
        let req_keys = match op {
            WriteOp::Put { value, keys, .. } => {
                if value.len() > MAX_VALUE_BYTES {
                    return Err(Error::LimitExceeded("value size"));
                }
                keys.as_ref().map(|k| ks.check_keys(k)).transpose()?
            }
            WriteOp::AddKeys { keys, .. } | WriteOp::RemoveKeys { keys, .. } => {
                Some(ks.check_keys(keys)?)
            }
            WriteOp::Add { changes, .. } => {
                model_check_changes(changes)?;
                None
            }
            WriteOp::Delete { .. } => None,
        };
        let current = ks.records.get(pk);
        let current_version = current.map(|r| r.version);
        if let Some(c) = cond
            && !c.holds(current_version)
        {
            return Err(Error::ConditionFailed { current_version });
        }
        let old_keys = current.map(|r| r.keys.clone()).unwrap_or_default();
        let counters = current.map(|r| r.counters).unwrap_or_default();
        let (new_keys, value) = match op {
            WriteOp::Add { changes, .. } => {
                let cur = current.ok_or(Error::NotFound)?.clone();
                let counters = model_add(cur.counters, changes)?;
                self.version += 1;
                let version = self.version;
                let ks = self.keyspaces.get_mut(op.keyspace()).unwrap();
                ks.records.insert(
                    pk.clone(),
                    Rec {
                        version,
                        counters,
                        ..cur
                    },
                );
                return Ok(WriteOutcome::Added { version, counters });
            }
            WriteOp::Put { value, .. } => {
                (req_keys.unwrap_or_else(|| old_keys.clone()), value.clone())
            }
            WriteOp::AddKeys { .. } => {
                let cur = current.ok_or(Error::NotFound)?;
                let merged: BTreeSet<_> = old_keys
                    .union(req_keys.as_ref().unwrap())
                    .cloned()
                    .collect();
                if merged.len() > MAX_KEYS_PER_RECORD {
                    return Err(Error::LimitExceeded("keys per record"));
                }
                (merged, cur.value.clone())
            }
            WriteOp::RemoveKeys { .. } => {
                let cur = current.ok_or(Error::NotFound)?;
                (
                    old_keys
                        .difference(req_keys.as_ref().unwrap())
                        .cloned()
                        .collect(),
                    cur.value.clone(),
                )
            }
            WriteOp::Delete { .. } => {
                let ks = self.keyspaces.get_mut(op.keyspace()).unwrap();
                return Ok(WriteOutcome::Deleted {
                    existed: ks.records.remove(pk).is_some(),
                });
            }
        };
        // Unique constraints: no other record may hold an added unique key.
        for k in new_keys.difference(&old_keys) {
            if ks.index(&k.index)?.unique
                && ks
                    .records
                    .iter()
                    .any(|(opk, r)| opk != pk && r.keys.contains(k))
            {
                return Err(Error::UniqueViolation {
                    index: k.index.clone(),
                });
            }
        }
        self.version += 1;
        let version = self.version;
        let ks = self.keyspaces.get_mut(op.keyspace()).unwrap();
        ks.records.insert(
            pk.clone(),
            Rec {
                value,
                version,
                keys: new_keys,
                counters,
            },
        );
        Ok(WriteOutcome::Written { version })
    }

    /// Apply a transaction (R-TXN-1): check every condition, then apply the
    /// operations in order, all or nothing. A malformed transaction aborts
    /// with its error against its first part.
    pub fn apply_txn(&mut self, txn: &Txn) -> Result<TxnOutcome> {
        check_txn(txn)?;
        let mut failed = Vec::new();
        for (i, c) in txn.conditions.iter().enumerate() {
            let rec = match &c.target {
                Target::Pk(pk) => self.get(&c.keyspace, pk),
                Target::Unique { index, key } => self.get_by(&c.keyspace, index, key),
            };
            match rec {
                Ok(r) => {
                    let current_version = r.map(|r| r.version);
                    if !c.cond.holds(current_version) {
                        failed.push((
                            TxnPart::Condition(i),
                            Error::ConditionFailed { current_version },
                        ));
                    }
                }
                Err(e) => failed.push((TxnPart::Condition(i), e)),
            }
        }
        if !failed.is_empty() {
            return Ok(TxnOutcome::Aborted(failed));
        }
        let before = self.clone();
        let mut outcomes = Vec::with_capacity(txn.ops.len());
        for (i, op) in txn.ops.iter().enumerate() {
            match self.apply(op) {
                Ok(o) => outcomes.push(o),
                Err(e) => {
                    *self = before;
                    return Ok(TxnOutcome::Aborted(vec![(TxnPart::Op(i), e)]));
                }
            }
        }
        Ok(TxnOutcome::Committed(outcomes))
    }

    pub fn get(&self, keyspace: &str, pk: &Tuple) -> Result<Option<Record>> {
        let ks = self.ks(keyspace)?;
        check_key(pk)?;
        Ok(ks.records.contains_key(pk).then(|| ks.record(pk)))
    }

    pub fn get_by(&self, keyspace: &str, index: &str, key: &Tuple) -> Result<Option<Record>> {
        let ks = self.ks(keyspace)?;
        if !ks.index(index)?.unique {
            return Err(Error::InvalidArgument("not unique".into()));
        }
        if key.encode().len() > MAX_KEY_BYTES {
            return Err(Error::LimitExceeded("key size"));
        }
        let ik = IndexKey::new(index, key.clone());
        Ok(ks
            .records
            .iter()
            .find(|(_, r)| r.keys.contains(&ik))
            .map(|(pk, _)| ks.record(pk)))
    }

    /// The complete, unpaginated result of a scan (`limit` and `cursor` are
    /// validated but otherwise ignored).
    pub fn scan_all(&self, req: &ScanRequest) -> Result<Vec<ScanItem>> {
        let ks = self.ks(&req.keyspace)?;
        if let Some(i) = &req.index {
            ks.index(i)?;
        }
        if req.limit == 0 {
            return Err(Error::InvalidArgument("limit".into()));
        }
        if req.limit > MAX_SCAN_LIMIT {
            return Err(Error::LimitExceeded("scan limit"));
        }
        let mut entries: Vec<(Tuple, Tuple)> = match &req.index {
            None => ks
                .records
                .keys()
                .map(|pk| (pk.clone(), pk.clone()))
                .collect(),
            Some(i) => ks
                .records
                .iter()
                .flat_map(|(pk, r)| {
                    r.keys
                        .iter()
                        .filter(|k| &k.index == i)
                        .map(move |k| (k.key.clone(), pk.clone()))
                })
                .collect(),
        };
        entries.sort();
        entries.retain(|(k, _)| in_bounds(k, &req.start, &req.end));
        if req.reverse {
            entries.reverse();
        }
        Ok(entries
            .into_iter()
            .map(|(key, pk)| ScanItem {
                key,
                record: ks.record(&pk),
            })
            .collect())
    }
}
