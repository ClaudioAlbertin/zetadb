//! A transaction across ranges (R-TXN-6), cut into the parts that they run,
//! and its outcome from theirs.

use crate::error::Error;
use crate::types::{Txn, TxnOutcome, TxnPart, WriteOutcome};

/// One range's share of a transaction, and where its conditions and
/// operations sit in the whole.
#[derive(Clone, Debug, PartialEq)]
pub struct Part {
    pub range: u32,
    pub txn: Txn,
    conds: Vec<usize>,
    ops: Vec<usize>,
}

/// Split `txn` by range, `range_of` naming each keyspace's. First comes
/// that of the first condition, or else of the first operation.
pub fn split(txn: &Txn, range_of: impl Fn(&str) -> u32) -> Vec<Part> {
    let mut parts: Vec<Part> = Vec::new();
    let mut part = |range: u32| -> usize {
        match parts.iter().position(|p| p.range == range) {
            Some(i) => i,
            None => {
                parts.push(Part {
                    range,
                    txn: Txn::default(),
                    conds: Vec::new(),
                    ops: Vec::new(),
                });
                parts.len() - 1
            }
        }
    };
    let mut slots = Vec::new();
    for (i, c) in txn.conditions.iter().enumerate() {
        slots.push((part(range_of(&c.keyspace)), Some(i), None));
    }
    for (i, o) in txn.ops.iter().enumerate() {
        slots.push((part(range_of(o.keyspace())), None, Some(i)));
    }
    for (p, c, o) in slots {
        let part = &mut parts[p];
        if let Some(i) = c {
            part.txn.conditions.push(txn.conditions[i].clone());
            part.conds.push(i);
        }
        if let Some(i) = o {
            part.txn.ops.push(txn.ops[i].clone());
            part.ops.push(i);
        }
    }
    parts
}

/// What one part came to: its outcomes, or why it did not work out.
type Said = std::result::Result<Vec<WriteOutcome>, Vec<(TxnPart, Error)>>;

/// The outcome of a transaction from those of its parts, in their order.
pub fn merge(parts: &[Part], said: Vec<Said>) -> TxnOutcome {
    let (mut done, mut conds, mut ops) = (Vec::new(), Vec::new(), Vec::new());
    for (p, s) in parts.iter().zip(said) {
        match s {
            Ok(o) => done.extend(p.ops.iter().copied().zip(o)),
            Err(f) => {
                for (part, e) in f {
                    match part {
                        TxnPart::Condition(i) => conds.push((p.conds[i], e)),
                        TxnPart::Op(i) => ops.push((p.ops[i], e)),
                    }
                }
            }
        }
    }
    conds.sort_by_key(|(i, _)| *i);
    ops.sort_by_key(|(i, _)| *i);
    ops.truncate(1);
    if !conds.is_empty() {
        let all = conds.into_iter().map(|(i, e)| (TxnPart::Condition(i), e));
        return TxnOutcome::Aborted(all.collect());
    }
    if !ops.is_empty() {
        let all = ops.into_iter().map(|(i, e)| (TxnPart::Op(i), e));
        return TxnOutcome::Aborted(all.collect());
    }
    done.sort_by_key(|(i, _)| *i);
    TxnOutcome::Committed(done.into_iter().map(|(_, o)| o).collect())
}
