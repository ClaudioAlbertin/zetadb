//! Reading a keyspace's change feed (R-CDC-1..4, E-0131).
//!
//! A round reads, as of the range's resolved timestamp `W`, every feed
//! entry committed after the cursor's timestamp `c` and at or before `W`,
//! with each record's state at `W`, and ends with the watermark `W`. A
//! record changed again after `W` still has its entry at or below `W` in
//! the view at `W`, so a round misses nothing, and the next one starts
//! from `W`. Pages of one round share `W`.

use std::ops::Bound;

use crate::db::{Db, read_record};
use crate::error::{Error, Result};
use crate::layout;
use crate::limits::MAX_SCAN_LIMIT;
use crate::tuple::Tuple;
use crate::types::{Change, ChangesFrom, ChangesPage, ChangesRequest, in_bounds};

const CURSOR_FORMAT: u8 = 1;

/// Where a feed read stands: changes after `from`, up to `upto` (the
/// round's watermark, 0 before a round starts), past feed entry `after`.
struct Position {
    ks: u32,
    from: u64,
    upto: u64,
    after: Option<Vec<u8>>,
}

impl Position {
    fn encode(&self) -> Vec<u8> {
        let mut v = vec![CURSOR_FORMAT];
        v.extend_from_slice(&self.ks.to_be_bytes());
        v.extend_from_slice(&self.from.to_be_bytes());
        v.extend_from_slice(&self.upto.to_be_bytes());
        if let Some(a) = &self.after {
            v.extend_from_slice(a);
        }
        v
    }

    fn decode(b: &[u8]) -> Result<Position> {
        let bad = || Error::InvalidArgument("bad change feed cursor".into());
        if b.len() < 21 || b[0] != CURSOR_FORMAT {
            return Err(bad());
        }
        let u64_at = |i: usize| u64::from_be_bytes(b[i..i + 8].try_into().expect("8 bytes"));
        let p = Position {
            ks: u32::from_be_bytes(b[1..5].try_into().expect("4 bytes")),
            from: u64_at(5),
            upto: u64_at(13),
            after: (b.len() > 21).then(|| b[21..].to_vec()),
        };
        // A position inside a round lies within the round's span.
        if p.upto != 0 && p.from > p.upto {
            return Err(bad());
        }
        if let Some(a) = &p.after
            && (p.upto == 0 || !a.starts_with(&layout::change_prefix(p.ks)))
        {
            return Err(bad());
        }
        Ok(p)
    }
}

impl Db {
    /// One page of keyspace `req.keyspace`'s change feed (R-CDC-1..4).
    pub fn changes(&self, req: &ChangesRequest) -> Result<ChangesPage> {
        if req.limit == 0 || req.limit > MAX_SCAN_LIMIT {
            return Err(Error::LimitExceeded("change feed page limit"));
        }
        let cat = self.catalog();
        let ks = cat.get(&req.keyspace)?.clone();
        if !ks.changes {
            return Err(Error::InvalidArgument(format!(
                "keyspace {} keeps no change feed",
                ks.name
            )));
        }
        let pos = match &req.from {
            ChangesFrom::Beginning => Position {
                ks: ks.id,
                from: 0,
                upto: 0,
                after: None,
            },
            ChangesFrom::Timestamp(t) => Position {
                ks: ks.id,
                from: *t,
                upto: 0,
                after: None,
            },
            ChangesFrom::Now => {
                let w = self.resolved_ts()?;
                return Ok(ChangesPage {
                    changes: Vec::new(),
                    watermark: Some(w),
                    cursor: Position {
                        ks: ks.id,
                        from: w,
                        upto: 0,
                        after: None,
                    }
                    .encode(),
                });
            }
            ChangesFrom::Cursor(c) => {
                let p = Position::decode(c)?;
                if p.ks != ks.id {
                    return Err(Error::InvalidArgument(
                        "change feed cursor of another keyspace".into(),
                    ));
                }
                p
            }
        };
        // A new round reads up to the resolved timestamp; a round under
        // way keeps its own.
        let upto = match pos.upto {
            0 => {
                let resolved = self.resolved_ts()?;
                // A start this replica has not resolved (a timestamp from
                // the future, or a cursor from a replica ahead of this
                // one) cannot be answered with a watermark yet.
                if pos.from > resolved {
                    return Err(Error::NotResolved { resolved });
                }
                resolved
            }
            w => w,
        };
        if upto <= pos.from {
            // Nothing committed since: the consumer is exact at `from`.
            return Ok(ChangesPage {
                changes: Vec::new(),
                watermark: Some(pos.from),
                cursor: Position {
                    upto: 0,
                    after: None,
                    ..pos
                }
                .encode(),
            });
        }
        let at = self.at(upto)?;
        let prefix = layout::change_prefix(ks.id);
        let bound = |ts: u64| {
            let mut k = prefix.clone();
            k.extend_from_slice(&ts.to_be_bytes());
            k
        };
        // Invariant: from < upto, so from + 1 does not overflow.
        let lo_key = bound(pos.from + 1);
        let hi_key = upto.checked_add(1).map(bound);
        let lo = match &pos.after {
            Some(a) => Bound::Excluded(a.as_slice()),
            None => Bound::Included(lo_key.as_slice()),
        };
        let hi = match &hi_key {
            Some(h) => Bound::Excluded(h.as_slice()),
            None => Bound::Excluded(&prefix_end(&prefix)[..]),
        };
        let mut changes = Vec::new();
        let mut visited = 0u32;
        let mut last = None;
        // Whether an entry follows the last one visited.
        let mut more = false;
        let bootstrap = pos.from == 0;
        at.view.scan(lo, hi, false, |k, v| {
            if visited == req.limit {
                more = true;
                return Ok(false);
            }
            visited += 1;
            last = Some(k.to_vec());
            let rest = &k[prefix.len()..];
            let (ts, pk_enc) = rest.split_at(8);
            let ts = u64::from_be_bytes(ts.try_into().expect("8 bytes"));
            let pk = Tuple::decode(pk_enc)?;
            if !in_bounds(&pk, &req.start, &req.end) {
                return Ok(true);
            }
            let record = match v {
                [layout::CHANGE_LIVE] => {
                    // Invariant: an entry visible at `upto` names a record
                    // live at `upto` (Db::check_changes).
                    let r = read_record(&at.view, &ks, pk_enc)?;
                    Some(r.ok_or_else(|| {
                        Error::Corruption("a change feed entry names a missing record".into())
                    })?)
                }
                [layout::CHANGE_DELETED] if bootstrap => return Ok(true),
                [layout::CHANGE_DELETED] => None,
                _ => return Err(Error::Corruption("bad change feed entry".into())),
            };
            changes.push(Change { pk, ts, record });
            Ok(true)
        })?;
        Ok(if more {
            ChangesPage {
                changes,
                watermark: None,
                cursor: Position {
                    ks: ks.id,
                    from: pos.from,
                    upto,
                    after: last,
                }
                .encode(),
            }
        } else {
            ChangesPage {
                changes,
                watermark: Some(upto),
                cursor: Position {
                    ks: ks.id,
                    from: upto,
                    upto: 0,
                    after: None,
                }
                .encode(),
            }
        })
    }
}

/// The first key after every key that starts with `p`.
fn prefix_end(p: &[u8]) -> Vec<u8> {
    match layout::prefix_range(p).1 {
        Bound::Excluded(e) => e,
        // Invariant: a change prefix starts with a system keyspace id
        // below the last, so it has a successor.
        _ => unreachable!("a change prefix has a successor"),
    }
}
