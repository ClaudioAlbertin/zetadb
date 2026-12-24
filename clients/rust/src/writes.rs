//! The writes: single, in transactions and in bulk.

use std::future::IntoFuture;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::time::Duration;

use zeta_core::limits::MAX_BATCH_OPS;
use zeta_core::{self as core, Condition, IndexKey, Tuple, WriteOp};

use crate::raw::{self, BATCH_BYTES};
use crate::reads::with_prefix;
use crate::{Call, Client, DeleteError, Error, RecordKey, TxnFailure, TxnPart, WriteAllError};

/// Batches of a [`Client::write_all`] in flight at once.
const BATCHES_IN_FLIGHT: usize = 4;

/// The kinds of [`Write`], and what each takes. A write has a method only if
/// its kind takes that option.
pub mod kind {
    use super::WriteOutcome;

    macro_rules! kinds {
        ($($(#[$doc:meta])* $name:ident: $($can:ident)*;)*) => {$(
            $(#[$doc])*
            #[derive(Clone, Copy, Debug)]
            pub struct $name;
            $(impl $can for $name {})*
        )*};
    }
    kinds! {
        /// [`Client::put`](crate::Client::put)
        Put: WithTtl WithIndexKeys WithMatch;
        /// [`Client::insert`](crate::Client::insert)
        Insert: WithTtl WithIndexKeys;
        /// [`Client::update`](crate::Client::update)
        Update: WithTtl WithMatch;
        /// [`Client::delete`](crate::Client::delete)
        Delete: WithMatch;
        /// [`Client::increment`](crate::Client::increment)
        Increment: WithTtl WithMatch;
        /// [`Client::add_index_keys`](crate::Client::add_index_keys)
        AddIndexKeys: WithIndexKeys WithMatch;
        /// [`Client::remove_index_keys`](crate::Client::remove_index_keys)
        RemoveIndexKeys: WithIndexKeys WithMatch;
        /// [`Client::set_ttl`](crate::Client::set_ttl)
        SetTtl: WithMatch;
    }

    /// A kind of write.
    pub trait Kind: Send + 'static {
        /// What awaiting it returns.
        type Output: Send;
        #[doc(hidden)]
        fn output(o: &WriteOutcome) -> Option<Self::Output>;
        #[doc(hidden)]
        const NAMES: super::Names = super::Names::Own;
    }
    /// Takes `ttl`.
    pub trait WithTtl: Kind {}
    /// Takes `index_key`.
    pub trait WithIndexKeys: Kind {}
    /// Takes `if_version` and `if_value`.
    pub trait WithMatch: Kind {}

    macro_rules! output {
        ($t:ty: $p:pat => $e:expr; $($name:ident $($names:ident)?),*) => {$(
            impl Kind for $name {
                type Output = $t;
                fn output(o: &WriteOutcome) -> Option<$t> {
                    match *o { $p => Some($e), _ => None }
                }
                $(const NAMES: super::Names = super::Names::$names;)?
            }
        )*};
    }
    output!(u64: WriteOutcome::Written { version } => version;
        Put, Insert Insert, Update Update, AddIndexKeys, RemoveIndexKeys, SetTtl);
    output!(bool: WriteOutcome::Deleted { existed } => existed; Delete);
    output!(i64: WriteOutcome::Incremented { value, .. } => value; Increment);
}
use kind::{Kind, WithIndexKeys, WithMatch, WithTtl};

/// What a failed condition of a write is called. An insert and an update are
/// puts with a condition that is theirs, not the caller's.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub enum Names {
    Own,
    Insert,
    Update,
}

impl Names {
    fn failure(self, e: core::Error) -> Error {
        match (self, e) {
            (Names::Insert, core::Error::ConditionFailed { .. }) => {
                Error::AlreadyExists("record".into())
            }
            (
                Names::Update,
                core::Error::ConditionFailed {
                    current_version: None,
                },
            ) => Error::NotFound,
            (_, e) => e.into(),
        }
    }
}

/// One write, to which its options are added. From a [`Client`], such as
/// `db.put(..)`, it runs when it is awaited. From [`Op`], such as
/// `Op::put(..)`, it goes into a [`Txn`], [`Client::write_many`] or
/// [`Client::write_all`]. It is atomic, including its changes to indexes.
#[must_use = "a write does nothing until it is awaited, or given to a transaction or batch"]
pub struct Write<K, On = ()> {
    op: WriteOp,
    on: On,
    kind: PhantomData<K>,
}

/// A [`Write`] of any kind.
#[derive(Clone, Debug)]
pub struct Op {
    op: WriteOp,
    names: Names,
}

impl<K: Kind> From<Write<K>> for Op {
    fn from(w: Write<K>) -> Op {
        Op {
            op: w.op,
            names: K::NAMES,
        }
    }
}

#[doc(hidden)]
impl From<WriteOp> for Op {
    fn from(op: WriteOp) -> Op {
        let names = Names::Own;
        Op { op, names }
    }
}

fn write<K, On>(on: On, op: WriteOp) -> Write<K, On> {
    let kind = PhantomData;
    Write { op, on, kind }
}

fn put(
    keyspace: String,
    pk: Tuple,
    value: Vec<u8>,
    keys: bool,
    cond: Option<Condition>,
) -> WriteOp {
    WriteOp::Put {
        keyspace,
        pk,
        value,
        keys: keys.then(Vec::new),
        cond,
        ttl_ms: None,
    }
}

/// Each write twice: as a call, and as an [`Op`].
macro_rules! writes {
    ($($(#[$doc:meta])* $name:ident: $kind:ident ($($arg:ident: $ty:ty),*) $ks:ident $pk:ident => $op:expr;)*) => {
        impl Client {$(
            $(#[$doc])*
            pub fn $name(&self, keyspace: impl Into<String>, pk: Tuple, $($arg: $ty),*) -> Write<kind::$kind, Client> {
                let ($ks, $pk) = (keyspace.into(), pk);
                write(self.clone(), $op)
            }
        )*}
        impl Op {$(
            #[doc = concat!("A [`Client::", stringify!($name), "`].")]
            pub fn $name(keyspace: impl Into<String>, pk: Tuple, $($arg: $ty),*) -> Write<kind::$kind> {
                let ($ks, $pk) = (keyspace.into(), pk);
                write((), $op)
            }
        )*}
    };
}

writes! {
    /// Write a record as given, whether it exists or not: this value, the
    /// index keys added with `index_key` and no others, and an expiry only
    /// with `ttl`. Returns the new version.
    ///
    /// [`Client::insert`] only creates a record, and [`Client::update`]
    /// changes the value of one and keeps its index keys.
    put: Put (value: impl Into<Vec<u8>>) ks pk =>
        put(ks, pk, value.into(), true, None);

    /// Create a record. Returns its version; fails with
    /// [`Error::AlreadyExists`] if there is one with this primary key.
    insert: Insert (value: impl Into<Vec<u8>>) ks pk =>
        put(ks, pk, value.into(), true, Some(Condition::NotExists));

    /// Replace an existing record's value and keep its index keys. It then
    /// never expires, unless given a `ttl`. Returns the new version; fails
    /// with [`Error::NotFound`] if there is no such record.
    update: Update (value: impl Into<Vec<u8>>) ks pk =>
        put(ks, pk, value.into(), false, Some(Condition::Exists));

    /// Remove a record and all its index keys. Returns whether there was
    /// one.
    delete: Delete () ks pk => WriteOp::Delete { keyspace: ks, pk, cond: None };

    /// Add `delta`, which may be negative, to a record whose value is a
    /// number (see [`encode_number`](crate::encode_number)), and return the
    /// sum. A missing record counts as zero, and is created. If the sum would
    /// lie outside `min` and `max`, nothing changes, and it fails with
    /// [`Error::OutOfRange`].
    increment: Increment (delta: i64) ks pk => WriteOp::Add {
        keyspace: ks, pk, delta, min: None, max: None, cond: None, ttl_ms: None,
    };

    /// Give an existing record more index keys, each added with `index_key`.
    /// Returns its new version; fails with [`Error::NotFound`] if there is no
    /// such record.
    add_index_keys: AddIndexKeys () ks pk =>
        WriteOp::AddKeys { keyspace: ks, pk, keys: Vec::new(), cond: None };

    /// Take index keys from an existing record, each named with `index_key`.
    /// Returns its new version; fails with [`Error::NotFound`] if there is no
    /// such record.
    remove_index_keys: RemoveIndexKeys () ks pk =>
        WriteOp::RemoveKeys { keyspace: ks, pk, keys: Vec::new(), cond: None };

    /// Have an existing record expire once `ttl` has passed from now,
    /// whenever it was to expire before, or never if it is `None`. One under
    /// a millisecond is refused. The record's value, index keys and version
    /// stay. Returns the version; fails with [`Error::NotFound`] if the
    /// record is missing or has expired.
    set_ttl: SetTtl (ttl: impl Into<Option<Duration>>) ks pk =>
        WriteOp::SetTtl { keyspace: ks, pk, ttl_ms: ttl.into().map(ttl_ms), cond: None };
}

/// A time to live as sent; one too long for the field is over the limit, and
/// the server refuses zero.
fn ttl_ms(ttl: Duration) -> u64 {
    ttl.as_millis().try_into().unwrap_or(u64::MAX)
}

/// Whether it has a time to live under a millisecond, which is refused.
fn expires_at_once(op: &WriteOp) -> bool {
    match op {
        WriteOp::Put { ttl_ms, .. } | WriteOp::Add { ttl_ms, .. } => *ttl_ms == Some(0),
        WriteOp::SetTtl { ttl_ms, .. } => *ttl_ms == Some(0),
        _ => false,
    }
}

impl<K: Kind, On> Write<K, On> {
    fn cond(mut self, c: Condition) -> Self {
        match &mut self.op {
            WriteOp::Put { cond, .. }
            | WriteOp::AddKeys { cond, .. }
            | WriteOp::RemoveKeys { cond, .. }
            | WriteOp::Delete { cond, .. }
            | WriteOp::Add { cond, .. }
            | WriteOp::SetTtl { cond, .. } => *cond = Some(c),
        }
        self
    }
}

impl<K: WithTtl, On> Write<K, On> {
    /// The record expires once `ttl` has passed, to the millisecond. One
    /// under a millisecond is refused, so that a time to live that was
    /// computed and has run out does not go unnoticed. For an increment, it
    /// counts only if that creates the record.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        // Invariant: only these are `WithTtl`.
        if let WriteOp::Put { ttl_ms: t, .. } | WriteOp::Add { ttl_ms: t, .. } = &mut self.op {
            *t = Some(ttl_ms(ttl));
        }
        self
    }
}

impl<K: WithIndexKeys, On> Write<K, On> {
    /// The key `key` in the index `index`. Call it again for more.
    pub fn index_key(mut self, index: impl Into<String>, key: Tuple) -> Self {
        // Invariant: only these are `WithIndexKeys`.
        if let WriteOp::Put {
            keys: Some(keys), ..
        }
        | WriteOp::AddKeys { keys, .. }
        | WriteOp::RemoveKeys { keys, .. } = &mut self.op
        {
            keys.push(IndexKey::new(index, key));
        }
        self
    }
}

impl<K: WithMatch, On> Write<K, On> {
    /// Only if the record exists and its version is still `v`; otherwise
    /// nothing changes, and it fails with [`Error::ConditionFailed`]. A write
    /// takes the last condition it is given.
    pub fn if_version(self, v: u64) -> Self {
        self.cond(Condition::VersionIs(v))
    }

    /// Only if the record exists and its whole value is `v`, byte for byte.
    /// It does not notice that a value was changed and changed back.
    pub fn if_value(self, v: impl Into<Vec<u8>>) -> Self {
        self.cond(Condition::ValueIs(v.into()))
    }
}

impl<On> Write<kind::Increment, On> {
    /// Fail if the sum would be less than `n`.
    pub fn min(mut self, n: i64) -> Self {
        if let WriteOp::Add { min, .. } = &mut self.op {
            *min = Some(n);
        }
        self
    }

    /// Fail if the sum would be more than `n`.
    pub fn max(mut self, n: i64) -> Self {
        if let WriteOp::Add { max, .. } = &mut self.op {
            *max = Some(n);
        }
        self
    }

    /// Only if the record exists.
    pub fn if_exists(self) -> Self {
        self.cond(Condition::Exists)
    }

    /// Only if there is no such record.
    pub fn if_not_exists(self) -> Self {
        self.cond(Condition::NotExists)
    }
}

impl<K: Kind> IntoFuture for Write<K, Client> {
    type Output = Result<K::Output, Error>;
    type IntoFuture = Call<K::Output>;

    fn into_future(self) -> Call<K::Output> {
        Box::pin(async move {
            let done = self.on.raw.write(&self.op).await;
            let outcome = done.map_err(|e| K::NAMES.failure(e))?.into();
            K::output(&outcome).ok_or_else(|| raw::unexpected().into())
        })
    }
}

/// What a write did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The record's version after it.
    Written { version: u64 },
    /// Whether there was a record to delete.
    Deleted { existed: bool },
    /// The record's version and number after an increment.
    Incremented { version: u64, value: i64 },
}

impl From<core::WriteOutcome> for WriteOutcome {
    fn from(o: core::WriteOutcome) -> WriteOutcome {
        match o {
            core::WriteOutcome::Written { version } => WriteOutcome::Written { version },
            core::WriteOutcome::Deleted { existed } => WriteOutcome::Deleted { existed },
            core::WriteOutcome::Added { version, value } => {
                WriteOutcome::Incremented { version, value }
            }
        }
    }
}

/// A transaction: see [`Client::txn`].
#[must_use = "a transaction does nothing until it is awaited"]
pub struct Txn {
    raw: raw::Client,
    txn: core::Txn,
    names: Vec<Names>,
}

impl Txn {
    /// Apply it only if `cond` holds for a record, which it need not write.
    /// All requirements are checked before any operation.
    pub fn require(
        mut self,
        keyspace: impl Into<String>,
        key: impl Into<RecordKey>,
        cond: Condition,
    ) -> Self {
        self.txn.conditions.push(core::TxnCondition {
            keyspace: keyspace.into(),
            target: match key.into() {
                RecordKey::Primary(pk) => core::Target::Pk(pk),
                RecordKey::Index(IndexKey { index, key }) => core::Target::Unique { index, key },
            },
            cond,
        });
        self
    }

    /// Then do this. Operations are applied in the order they are added.
    pub fn op(mut self, op: impl Into<Op>) -> Self {
        let Op { op, names } = op.into();
        self.txn.ops.push(op);
        self.names.push(names);
        self
    }
}

impl IntoFuture for Txn {
    type Output = Result<Vec<WriteOutcome>, Error>;
    type IntoFuture = Call<Vec<WriteOutcome>>;

    fn into_future(self) -> Call<Vec<WriteOutcome>> {
        Box::pin(async move {
            // Refused as a whole: an abort is an answer, and this is a mistake.
            if self.txn.ops.iter().any(expires_at_once) {
                return Err(Error::InvalidArgument(
                    "a time to live under a millisecond".into(),
                ));
            }
            let failed = match self.raw.txn(&self.txn).await? {
                core::TxnOutcome::Committed(o) => {
                    return Ok(o.into_iter().map(WriteOutcome::from).collect());
                }
                core::TxnOutcome::Aborted(failed) => failed,
            };
            let failure = |(part, e)| match part {
                core::TxnPart::Condition(i) => TxnFailure {
                    part: TxnPart::Requirement(i),
                    error: Error::from(e),
                },
                core::TxnPart::Op(i) => TxnFailure {
                    part: TxnPart::Op(i),
                    error: self.names.get(i).unwrap_or(&Names::Own).failure(e),
                },
            };
            Err(Error::Aborted(failed.into_iter().map(failure).collect()))
        })
    }
}

impl Client {
    /// A transaction: if everything it requires holds, its operations are
    /// applied in order, all or nothing.
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client, user: u64, item: u64, order: Vec<u8>) -> Result<(), Error> {
    /// db.txn()
    ///     .require("users", key![user], Condition::Exists)
    ///     .op(Op::increment("stock", key![item], -1).min(0))
    ///     .op(Op::insert("orders", key![user, 1], order))
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Returns each operation's outcome. An aborted transaction fails with
    /// [`Error::Aborted`], which says which parts failed; nothing was
    /// applied.
    ///
    /// One whose keyspaces lie in several ranges is not sent again once it
    /// may have run, as it could then be applied twice: if its answer is
    /// lost, it fails with [`Error::UnknownOutcome`] at once.
    pub fn txn(&self) -> Txn {
        Txn {
            raw: self.raw.clone(),
            txn: core::Txn::default(),
            names: Vec::new(),
        }
    }

    /// Many single writes, in any keyspaces, each with its own result in the
    /// order they are added:
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) -> Result<(), Error> {
    /// let results = db
    ///     .write_many()
    ///     .op(Op::put("orders", key![42, 1], "paid"))
    ///     .op(Op::delete("carts", key![42]))
    ///     .await?;
    /// for r in results {
    ///     r?;
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// They run in no particular order, not even two of the same record, and
    /// are not atomic as a group: use [`Client::txn`] for either. Each is
    /// applied at most once. At most [`MAX_BATCH_OPS`].
    ///
    /// An error in place of the list means that there were too many, and none
    /// of them was sent.
    pub fn write_many(&self) -> WriteMany {
        WriteMany {
            client: self.clone(),
            ops: Vec::new(),
            names: Vec::new(),
        }
    }

    async fn write_batch(
        &self,
        ops: Vec<WriteOp>,
        names: Vec<Names>,
    ) -> Result<Vec<Result<WriteOutcome, Error>>, Error> {
        let results = self.raw.write_many(&ops).await?;
        let named = results.into_iter().zip(names);
        Ok(named
            .map(|(r, n)| r.map(WriteOutcome::from).map_err(|e| n.failure(e)))
            .collect())
    }

    /// Perform any number of writes, in no particular order: batches of up to
    /// [`MAX_BATCH_OPS`] and a few megabytes, some in flight at once, each
    /// with the client's timeout. Returns how many. It stops at the first
    /// write that fails; the writes before it, and some after, may have been
    /// applied.
    pub async fn write_all(
        &self,
        ops: impl IntoIterator<Item = impl Into<Op>>,
    ) -> Result<u64, WriteAllError> {
        // Without the keys, as `write_many` splits what is too large.
        let size = |op: &Op| op.op.longest_value() + 128;
        let mut ops = ops.into_iter().map(Into::<Op>::into).peekable();
        let mut flight = tokio::task::JoinSet::new();
        let (mut taken, mut written) = (0u64, 0u64);
        let mut failed: Option<(u64, Error)> = None;
        loop {
            while failed.is_none() && flight.len() < BATCHES_IN_FLIGHT {
                let (mut batch, mut names) = (Vec::new(), Vec::new());
                let mut bytes = 0;
                while batch.len() < MAX_BATCH_OPS
                    && let Some(op) =
                        ops.next_if(|op| batch.is_empty() || bytes + size(op) <= BATCH_BYTES)
                {
                    bytes += size(&op);
                    batch.push(op.op);
                    names.push(op.names);
                }
                if batch.is_empty() {
                    break;
                }
                let (c, first) = (self.clone(), taken);
                taken += batch.len() as u64;
                flight.spawn(async move { (first, c.write_batch(batch, names).await) });
            }
            // After a failure, the batches in flight still finish, so that
            // what they wrote is counted.
            let Some(done) = flight.join_next().await else {
                return match failed {
                    None => Ok(written),
                    Some((position, error)) => Err(WriteAllError {
                        position,
                        error,
                        written,
                    }),
                };
            };
            let (first, results) = match done {
                Ok((first, Ok(results))) => (first, results),
                Ok((first, Err(e))) => (first, vec![Err(e)]),
                // Its task was canceled with the runtime, or it panicked.
                Err(e) => {
                    let e = Error::UnknownOutcome(format!("a batch failed: {e}"));
                    (0, vec![Err(e)])
                }
            };
            for (at, r) in (first..).zip(results) {
                match r {
                    Ok(_) => written += 1,
                    Err(e) if failed.is_none() => failed = Some((at, e)),
                    Err(_) => {}
                }
            }
        }
    }

    /// Delete the records of a part of a keyspace, as named by
    /// [`DeleteRange::key_prefix`] or [`DeleteRange::key_range`]:
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) -> Result<(), DeleteError> {
    /// let deleted = db.delete_range("orders").key_prefix(key![42]).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// It deletes in steps of at most [`MAX_BATCH_OPS`] records, each with
    /// the client's timeout. Not atomic: a record written into the range
    /// behind the steps survives. Returns how many it deleted, too few if a
    /// step had to be tried again.
    pub fn delete_range(&self, keyspace: impl Into<String>) -> DeleteRange {
        DeleteRange {
            raw: self.raw.clone(),
            keyspace: keyspace.into(),
            range: None,
        }
    }
}

/// Many single writes: see [`Client::write_many`].
#[must_use = "writes do nothing until they are awaited"]
pub struct WriteMany {
    client: Client,
    ops: Vec<WriteOp>,
    names: Vec<Names>,
}

impl WriteMany {
    /// Also do this.
    pub fn op(self, op: impl Into<Op>) -> Self {
        self.ops([op])
    }

    /// Also do these.
    pub fn ops(mut self, ops: impl IntoIterator<Item = impl Into<Op>>) -> Self {
        for op in ops {
            let Op { op, names } = op.into();
            self.ops.push(op);
            self.names.push(names);
        }
        self
    }
}

impl IntoFuture for WriteMany {
    type Output = Result<Vec<Result<WriteOutcome, Error>>, Error>;
    type IntoFuture = Call<Vec<Result<WriteOutcome, Error>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.client.write_batch(self.ops, self.names).await })
    }
}

/// A delete of many records: see [`Client::delete_range`].
#[must_use = "a delete does nothing until it is awaited"]
pub struct DeleteRange {
    raw: raw::Client,
    keyspace: String,
    /// `None`: not named, which is refused.
    range: Option<(Bound<Tuple>, Bound<Tuple>)>,
}

impl DeleteRange {
    /// The records whose primary keys begin with these components, as in
    /// [`Scan::key_prefix`](crate::Scan::key_prefix). An empty prefix is
    /// refused, as every key begins with it: to delete every record, use
    /// `key_range(..)`.
    pub fn key_prefix(mut self, prefix: Tuple) -> Self {
        self.range = (!prefix.0.is_empty()).then(|| with_prefix(prefix));
        self
    }

    /// The records whose primary keys lie within a range, as in
    /// [`Scan::key_range`](crate::Scan::key_range).
    pub fn key_range(mut self, range: impl RangeBounds<Tuple>) -> Self {
        self.range = Some((range.start_bound().cloned(), range.end_bound().cloned()));
        self
    }
}

impl IntoFuture for DeleteRange {
    type Output = Result<u64, DeleteError>;
    type IntoFuture = Call<u64, DeleteError>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let Some((start, end)) = self.range else {
                let m = "a delete of no named range, or of an empty prefix";
                return Err(DeleteError {
                    error: Error::InvalidArgument(m.into()),
                    deleted: 0,
                });
            };
            let done = self.raw.delete_range(&self.keyspace, start, end).await;
            done.map_err(|(deleted, e)| DeleteError {
                error: e.into(),
                deleted,
            })
        })
    }
}
