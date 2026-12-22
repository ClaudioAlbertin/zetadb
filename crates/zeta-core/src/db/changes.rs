//! What a write leaves for the change feeds (R-CDC-1): an entry for each
//! changed record, a marker for each deleted one, and the purge of old
//! markers. Reading a feed is in `crate::feed`.

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::layout;
use crate::lsm::WriteView;

use super::Db;

impl Db {
    #[doc(hidden)]
    /// How many delete markers keyspace `keyspace`'s feed holds, for
    /// tests and diagnostics: a scan of them all.
    pub fn delete_markers(&self, keyspace: &str) -> Result<u64> {
        let id = self.catalog().get(keyspace)?.id;
        let (lo, hi) = layout::prefix_range(&layout::deleted_key(id, &[]));
        let mut n = 0;
        self.store.read().scan(
            lo.as_ref().map(|b| b.as_slice()),
            hi.as_ref().map(|b| b.as_slice()),
            false,
            |_, _| {
                n += 1;
                Ok(true)
            },
        )?;
        Ok(n)
    }

    /// In a commit at `ts` after one at `prev`, purge the delete markers
    /// older than the retention (R-CDC-5), about once a second. Never
    /// above the resolved timestamp, where a new round starts.
    pub(super) fn purge_markers(
        &self,
        w: &mut WriteView,
        cat: &Catalog,
        prev: u64,
        ts: u64,
    ) -> Result<()> {
        if !crate::feed::purge_due(prev, ts) {
            return Ok(());
        }
        let retention = match self
            .cdc_retention
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            0 => crate::feed::CDC_RETENTION_MS,
            ms => ms,
        };
        let old = crate::hlc::millis(ts).saturating_sub(retention);
        let cutoff = crate::hlc::from_millis(old).min(self.resolved_in(w.base())?.0);
        crate::feed::purge_markers(w, self.sys, cat, cutoff)
    }

    /// Check the change feeds against the records, reading the whole range
    /// (for tests and the simulator): in a keyspace that keeps a feed,
    /// each live record has exactly one entry, live, at its version's
    /// commit timestamp, and each deleted one at most one, a delete marker
    /// at the timestamp its marker holds; other keyspaces have none
    /// (R-CDC-1, R-CDC-5).
    pub fn check_changes(&self) -> Result<()> {
        use std::collections::BTreeMap;
        let view = self.store.read();
        let cat = self.catalog();
        let bad = |m: String| Err(Error::Corruption(format!("change feed: {m}")));
        // (ks, pk) -> the record's commit timestamp.
        let mut records = BTreeMap::new();
        // (ks, pk) -> [(ts, kind)].
        type Entries = BTreeMap<(u32, Vec<u8>), Vec<(u64, u8)>>;
        let mut entries = Entries::new();
        let mut markers = BTreeMap::new();
        let changes = layout::prefix(self.sys, layout::CHANGES_INDEX);
        let deleted = layout::prefix(self.sys, layout::DELETED_INDEX);
        let mut err = None;
        self.scan_span(&view, None, |k, ts, v| {
            let rest = |p: &[u8]| k.strip_prefix(p).filter(|r| r.len() >= 4);
            if let Some((ks, pk)) = layout::parse_record_key(k) {
                records.insert((ks, pk.to_vec()), ts);
            } else if let Some(r) = rest(&changes) {
                let ks = u32::from_be_bytes(r[..4].try_into().expect("4 bytes"));
                match (r.get(4..12), v) {
                    // An entry is committed at the timestamp it names, so
                    // a read at any timestamp sees it with its record.
                    (Some(t), [kind])
                        if u64::from_be_bytes(t.try_into().expect("8 bytes")) == ts =>
                    {
                        entries
                            .entry((ks, r[12..].to_vec()))
                            .or_default()
                            .push((ts, *kind))
                    }
                    _ => err = Some(format!("bad entry {k:02x?} at {ts}")),
                }
            } else if let Some(r) = rest(&deleted) {
                let ks = u32::from_be_bytes(r[..4].try_into().expect("4 bytes"));
                match <[u8; 8]>::try_from(v).map(u64::from_be_bytes) {
                    Ok(t) if t == ts => {
                        markers.insert((ks, r[4..].to_vec()), t);
                    }
                    _ => err = Some(format!("bad marker {k:02x?} at {ts}")),
                }
            }
            Ok(true)
        })?;
        if let Some(e) = err {
            return bad(e);
        }
        let feed = |ks: u32| cat.by_id(ks).is_some_and(|d| d.changes);
        for (key, ts) in &records {
            if !feed(key.0) {
                continue;
            }
            match entries.remove(key).as_deref() {
                Some([(t, layout::CHANGE_LIVE)]) if t == ts => {}
                e => return bad(format!("record {key:02x?} at {ts}: entries {e:?}")),
            }
            if markers.contains_key(key) {
                return bad(format!("live record {key:02x?} has a delete marker"));
            }
        }
        for (key, ts) in &markers {
            match entries.remove(key).as_deref() {
                Some([(t, layout::CHANGE_DELETED)]) if t == ts && feed(key.0) => {}
                e => return bad(format!("marker {key:02x?} at {ts}: entries {e:?}")),
            }
        }
        match entries.into_iter().next() {
            Some((key, e)) => bad(format!("entries {e:?} for {key:02x?}, with no record")),
            None => Ok(()),
        }
    }
}

/// Where a record's change feed entry moves: to commit timestamp `ts`,
/// from `prev`, the commit timestamp of its live version (`None`: it has
/// none, and may have a delete marker).
pub(crate) struct ChangeAt {
    pub ts: u64,
    pub prev: Option<u64>,
}

/// Put the change feed of keyspace `ks`'s record `pk_enc` back as the
/// commit at `ts` found it, the record having been created and deleted in
/// it: drop the entry at `ts`, and keep any older delete marker.
pub(super) fn unnote_change(w: &mut WriteView, ks: u32, pk_enc: &[u8], ts: u64) -> Result<()> {
    w.revert(&layout::change_key(ks, ts, pk_enc));
    let dk = layout::deleted_key(ks, pk_enc);
    w.revert(&dk);
    if let Some(m) = w.base().get(&dk)? {
        let t = m
            .as_slice()
            .try_into()
            .map(u64::from_be_bytes)
            .map_err(|_| Error::Corruption("bad delete marker".into()))?;
        w.revert(&layout::change_key(ks, t, pk_enc));
    }
    Ok(())
}

/// Move the change feed entry of keyspace `ks`'s record `pk_enc` to the
/// commit at `c.ts`, as `live` or deleted (R-CDC-1). A deletion leaves a
/// marker; a later write of the key removes it. Called only for a record
/// that changes.
pub(crate) fn note_change(
    w: &mut WriteView,
    ks: u32,
    pk_enc: &[u8],
    c: &ChangeAt,
    live: bool,
) -> Result<()> {
    let old = match c.prev {
        Some(t) => Some(t),
        None => {
            let dk = layout::deleted_key(ks, pk_enc);
            let marker = w.get_untracked(&dk)?;
            if marker.is_some() && live {
                w.remove(&dk)?;
            }
            marker
                .map(|m| {
                    m.as_slice()
                        .try_into()
                        .map(u64::from_be_bytes)
                        .map_err(|_| Error::Corruption("bad delete marker".into()))
                })
                .transpose()?
        }
    };
    if let Some(t) = old
        && t != c.ts
    {
        w.remove(&layout::change_key(ks, t, pk_enc))?;
    }
    let kind = if live {
        layout::CHANGE_LIVE
    } else {
        layout::CHANGE_DELETED
    };
    w.insert(&layout::change_key(ks, c.ts, pk_enc), &[kind])?;
    if !live {
        w.insert(&layout::deleted_key(ks, pk_enc), &c.ts.to_be_bytes())?;
    }
    Ok(())
}
