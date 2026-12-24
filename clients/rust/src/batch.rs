//! Independent operations, sent together.

use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::pin::Pin;

use tokio::task::JoinSet;
use zeta_core::limits::MAX_BATCH_OPS;
use zeta_core::{Error as Core, IndexKey, Record as CoreRecord, Tuple};

use crate::writes::kind::Kind;
use crate::{Client, Error, Op, Record, RecordKey, Write, WriteOutcome, raw, timeout};

/// Reads of one [`Batch`] in flight at once.
const READS_IN_FLIGHT: usize = 64;

impl Client {
    /// Many independent operations in one call: reads and writes of any
    /// records, in any keyspaces.
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) -> Result<(), Error> {
    /// let results = db
    ///     .batch()
    ///     .op(Op::get("users", key![42]))
    ///     .op(Op::put("orders", key![42, 1], "paid"))
    ///     .op(Op::increment("stats", key!["orders"], 1))
    ///     .await;
    /// for r in results {
    ///     r?;
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// Each does what it would do alone, and has its own result, in the order
    /// they were added. None waits for another or sees its effect for sure,
    /// not even one of the same record. For that, use [`Client::txn`]; and for
    /// many records as of one moment, [`Client::get_many`].
    ///
    /// Any number, sent in as few requests as they fit in. The writes share
    /// the client's timeout; each request that reads has it. More
    /// writes than fit in that time need several batches.
    ///
    /// The call itself has no error to return, so look at each result.
    pub fn batch(&self) -> Batch {
        Batch {
            client: self.clone(),
            ops: Vec::new(),
        }
    }
}

/// Independent operations: see [`Client::batch`].
#[must_use = "a batch does nothing until it is awaited"]
pub struct Batch {
    client: Client,
    ops: Vec<BatchOp>,
}

/// An operation of a [`Batch`]: an [`Op::get`], or a write such as
/// [`Op::put`].
#[derive(Clone, Debug)]
pub struct BatchOp(Kinds);

#[derive(Clone, Debug)]
enum Kinds {
    Get(String, RecordKey),
    Write(Op),
}

/// What an operation of a [`Batch`] did.
#[derive(Clone, Debug, PartialEq)]
pub enum BatchOutcome {
    /// The record an [`Op::get`] found, if there is one.
    Read(Option<Record>),
    Write(WriteOutcome),
}

impl Op {
    /// A [`Client::get`], for a [`Batch`].
    pub fn get(keyspace: impl Into<String>, key: impl Into<RecordKey>) -> BatchOp {
        BatchOp(Kinds::Get(keyspace.into(), key.into()))
    }
}

impl From<Op> for BatchOp {
    fn from(op: Op) -> BatchOp {
        BatchOp(Kinds::Write(op))
    }
}

impl<K: Kind> From<Write<K>> for BatchOp {
    fn from(w: Write<K>) -> BatchOp {
        Op::from(w).into()
    }
}

impl Batch {
    timeout!(client.raw);

    /// Also do this.
    pub fn op(self, op: impl Into<BatchOp>) -> Self {
        self.ops([op])
    }

    /// Also do these.
    pub fn ops(mut self, ops: impl IntoIterator<Item = impl Into<BatchOp>>) -> Self {
        self.ops.extend(ops.into_iter().map(Into::into));
        self
    }

    async fn run(mut self) -> Vec<Result<BatchOutcome, Error>> {
        self.client.raw.begin();
        let n = self.ops.len();
        let (mut writes, mut writes_at) = (Vec::new(), Vec::new());
        let mut by_pk: BTreeMap<String, Vec<(usize, Tuple)>> = BTreeMap::new();
        let mut reads = Vec::new();
        for (at, op) in self.ops.into_iter().enumerate() {
            match op.0 {
                Kinds::Write(op) => {
                    writes.push(op);
                    writes_at.push(at);
                }
                Kinds::Get(ks, RecordKey::Primary(pk)) => {
                    by_pk.entry(ks).or_default().push((at, pk));
                }
                Kinds::Get(ks, RecordKey::Index(key)) => reads.push(Read::ByIndex(at, ks, key)),
            }
        }
        for (ks, mut pks) in by_pk {
            while !pks.is_empty() {
                let later = pks.split_off(pks.len().min(MAX_BATCH_OPS));
                reads.push(Read::ByPk(ks.clone(), pks));
                pks = later;
            }
        }
        let (written, read) = tokio::join!(
            self.client.write_batch(writes),
            read_all(&self.client.raw, reads),
        );
        let mut out: Vec<Option<Result<BatchOutcome, Error>>> = Vec::new();
        out.resize_with(n, || None);
        for (at, r) in writes_at.into_iter().zip(written) {
            out[at] = Some(r.map(BatchOutcome::Write));
        }
        for (at, r) in read {
            let r = r.map(|r| BatchOutcome::Read(r.map(Record::from)));
            out[at] = Some(r.map_err(Error::from));
        }
        // None: the read's task was canceled with the runtime.
        let lost = || Err(Error::Unavailable("a batched read was lost".into()));
        out.into_iter().map(|r| r.unwrap_or_else(lost)).collect()
    }
}

impl IntoFuture for Batch {
    type Output = Vec<Result<BatchOutcome, Error>>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

/// Reads that go in one request, with their places in the batch.
enum Read {
    /// Of one keyspace.
    ByPk(String, Vec<(usize, Tuple)>),
    ByIndex(usize, String, IndexKey),
}

type Found = Vec<(usize, Result<Option<CoreRecord>, Core>)>;

async fn read_all(c: &raw::Client, mut reads: Vec<Read>) -> Found {
    let mut flight = JoinSet::new();
    let mut out = Vec::new();
    loop {
        while flight.len() < READS_IN_FLIGHT
            && let Some(r) = reads.pop()
        {
            flight.spawn(read(c.clone(), r));
        }
        let Some(done) = flight.join_next().await else {
            return out;
        };
        let (found, again) = raw::joined(done);
        out.extend(found);
        reads.extend(again);
    }
}

/// Returns what it found, and the reads to do again, one by one.
async fn read(c: raw::Client, r: Read) -> (Found, Vec<Read>) {
    let (ks, mut ops) = match r {
        Read::ByIndex(at, ks, k) => {
            let r = c.get_by(&ks, &k.index, &k.key).await;
            return (vec![(at, r)], Vec::new());
        }
        Read::ByPk(ks, ops) => (ks, ops),
    };
    if ops.len() == 1
        && let Some((at, pk)) = ops.pop()
    {
        return (vec![(at, c.get(&ks, &pk).await)], Vec::new());
    }
    let (ats, pks): (Vec<usize>, Vec<Tuple>) = ops.into_iter().unzip();
    let found = match c.get_many(&ks, &pks).await {
        Ok(records) => ats.into_iter().zip(records.into_iter().map(Ok)).collect(),
        // One of the keys is at fault, and fails alone.
        Err(Core::InvalidArgument(_) | Core::LimitExceeded(_)) => {
            let ops = ats.into_iter().zip(pks);
            let again = ops.map(|op| Read::ByPk(ks.clone(), vec![op])).collect();
            return (Vec::new(), again);
        }
        Err(e) => ats.into_iter().map(|at| (at, Err(e.clone()))).collect(),
    };
    (found, Vec::new())
}
