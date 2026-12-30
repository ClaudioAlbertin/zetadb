//! A scan's filters, ready to compare with keys as stored (R-API-12).

use crate::catalog::KeyspaceDef;
use crate::error::{Error, Result};
use crate::layout::{self, PRIMARY_INDEX};
use crate::record::StoredRecord;
use crate::types::Filter;

/// Every one must pass. The parts that look at the primary key alone are apart:
/// a scan of an index can decide those before it looks a record up.
#[derive(Default)]
pub(super) struct Filters {
    by_pk: Vec<Part>,
    by_record: Vec<Part>,
    /// How long all their bounds are, which each record is compared with.
    pub(super) size: usize,
}

struct Part {
    /// The index and the encoded keys from the first, included, to the last,
    /// excluded.
    any: Vec<(u16, Vec<u8>, Vec<u8>)>,
    not: bool,
}

impl Filters {
    pub(super) fn new(ks: &KeyspaceDef, filters: &[Filter]) -> Result<Filters> {
        let mut out = Filters::default();
        for f in filters {
            if f.any.is_empty() {
                return Err(Error::InvalidArgument("a filter without a span".into()));
            }
            let mut any = Vec::with_capacity(f.any.len());
            for s in &f.any {
                let index = match &s.index {
                    None => PRIMARY_INDEX,
                    Some(i) => ks.index(i)?.id,
                };
                let (from, to) = layout::key_bounds(&s.start, &s.end);
                out.size += from.len() + to.len();
                any.push((index, from, to));
            }
            let part = Part { any, not: f.not };
            if part.any.iter().all(|(index, ..)| *index == PRIMARY_INDEX) {
                out.by_pk.push(part);
            } else {
                out.by_record.push(part);
            }
        }
        Ok(out)
    }

    /// Whether a record with this encoded primary key may pass.
    pub(super) fn may_pass(&self, pk: &[u8]) -> bool {
        self.by_pk.iter().all(|p| p.passes(pk, &[]))
    }

    /// Whether a record passes, by its primary key and its stored form, which
    /// may lack the value. The primary key alone may pass ([`Filters::may_pass`]).
    pub(super) fn pass(&self, pk: &[u8], stored: &[u8]) -> Result<bool> {
        if self.by_record.is_empty() {
            return Ok(true);
        }
        let r = StoredRecord::decode_in_place(stored)?;
        Ok(self.by_record.iter().all(|p| p.passes(pk, &r.keys)))
    }
}

impl Part {
    fn passes(&self, pk: &[u8], keys: &[(u16, &[u8])]) -> bool {
        let within = |(index, from, to): &(u16, Vec<u8>, Vec<u8>)| {
            let holds = |k: &[u8]| from.as_slice() <= k && k < to.as_slice();
            match *index {
                PRIMARY_INDEX => holds(pk),
                index => keys.iter().any(|(i, k)| *i == index && holds(k)),
            }
        };
        self.any.iter().any(within) != self.not
    }
}
