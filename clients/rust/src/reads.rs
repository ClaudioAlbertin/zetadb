//! Gets and scans.

use std::collections::VecDeque;
use std::future::IntoFuture;
use std::ops::{Bound, RangeBounds};
use std::pin::Pin;

use zeta_core::{Filter, IndexKey, KeySpan, ScanRequest, Tuple};

use crate::{Call, Client, Error, Record, RecordKey, Timestamp, raw, timeout};

/// How many records a scan asks for at a time.
const SCAN_PAGE: usize = 256;
/// The most records the protocol has in one answer.
const MAX_SCAN_PAGE: usize = 1000;
/// How many records a page holds unless told otherwise.
const DEFAULT_PAGE: usize = 100;

impl Client {
    /// The record with a primary key, or with a key in a unique index; `None`
    /// if there is none.
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) -> Result<(), Error> {
    /// let user = db.get("users", key![1]).await?;
    /// let user = db.get("users", index_key("email", key!["ada@example.com"])).await?;
    /// # Ok(()) }
    /// ```
    pub fn get(&self, keyspace: impl Into<String>, key: impl Into<RecordKey>) -> Get {
        Get {
            raw: self.raw.clone(),
            keyspace: keyspace.into(),
            key: key.into(),
        }
    }

    /// Many records of one keyspace by primary key, all at one snapshot, in
    /// the order of `pks`; `None` where there is none. Any number:
    /// they are asked for in several requests, each with the client's timeout.
    pub fn get_many<'a>(&self, keyspace: impl Into<String>, pks: &'a [Tuple]) -> GetMany<'a> {
        GetMany {
            raw: self.raw.clone(),
            keyspace: keyspace.into(),
            pks,
        }
    }

    /// Read the records of `keyspace` in the order of their keys, all at one
    /// snapshot: every one, by primary key, unless told otherwise.
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) -> Result<(), Error> {
    /// let mut open = db.scan("orders").index_prefix("status", key!["open"]).limit(50);
    /// while let Some(item) = open.next().await? {
    ///     println!("{}", item.record.pk);
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// Records are fetched as they are asked for, a page at a time, each
    /// within the client's timeout.
    pub fn scan(&self, keyspace: impl Into<String>) -> Scan {
        Scan {
            client: self.clone(),
            req: ScanRequest {
                keyspace: keyspace.into(),
                index: None,
                start: Bound::Unbounded,
                end: Bound::Unbounded,
                reverse: false,
                limit: 0,
                cursor: None,
                filters: vec![],
            },
            limit: None,
            at: At::default(),
        }
    }
}

/// A read of one record: see [`Client::get`].
#[must_use = "nothing is read until this is awaited"]
pub struct Get {
    raw: raw::Client,
    keyspace: String,
    key: RecordKey,
}

impl Get {
    timeout!(raw);

    /// Also return the timestamp of the snapshot read, whether there is such a
    /// record or not. [`ReadMode::AsOf`](crate::ReadMode::AsOf) reads on at
    /// the same moment.
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) -> Result<(), Error> {
    /// let (user, ts) = db.get("users", key![1]).with_ts().await?;
    /// let then = db.with_read_mode(ReadMode::AsOf(ts));
    /// let cart = then.get("carts", key![1]).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// What was read is at most as old as that says, but for clock skew, and can
    /// be current: a strong read has about the time at which it ran, or one up to
    /// 5 s earlier if nothing that it could have seen changed in between. So can a
    /// `Bounded` one, even if that is further back than its bound.
    pub fn with_ts(self) -> WithTs<Get> {
        WithTs { read: self }
    }

    async fn run(self) -> Result<(Option<Record>, Timestamp), Error> {
        let (r, ts) = match &self.key {
            RecordKey::Primary(pk) => self.raw.get_ts(&self.keyspace, pk).await?,
            RecordKey::Index(IndexKey { index, key }) => {
                self.raw.get_by_ts(&self.keyspace, index, key).await?
            }
        };
        Ok((r.map(Record::from), ts.into()))
    }
}

impl IntoFuture for Get {
    type Output = Result<Option<Record>, Error>;
    type IntoFuture = Call<Option<Record>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { Ok(self.run().await?.0) })
    }
}

/// A read of many records: see [`Client::get_many`].
#[must_use = "nothing is read until this is awaited"]
pub struct GetMany<'a> {
    raw: raw::Client,
    keyspace: String,
    pks: &'a [Tuple],
}

impl<'a> GetMany<'a> {
    timeout!(raw);

    /// Also return the timestamp of the snapshot read, as [`Get::with_ts`]
    /// does. For no keys, nothing is read, and it is
    /// [`Client::session_ts`].
    pub fn with_ts(self) -> WithTs<GetMany<'a>> {
        WithTs { read: self }
    }

    async fn run(mut self) -> Result<(Vec<Option<Record>>, Timestamp), Error> {
        self.raw.begin();
        let (records, ts) = self.raw.get_many_ts(&self.keyspace, self.pks).await?;
        let records = records.into_iter().map(|r| r.map(Record::from)).collect();
        Ok((records, ts.into()))
    }
}

impl<'a> IntoFuture for GetMany<'a> {
    type Output = Result<Vec<Option<Record>>, Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { Ok(self.run().await?.0) })
    }
}

/// A read that also returns the timestamp of the snapshot it read: see
/// [`Get::with_ts`] and [`GetMany::with_ts`].
#[must_use = "nothing is read until this is awaited"]
pub struct WithTs<R> {
    read: R,
}

impl WithTs<Get> {
    timeout!(read.raw);
}

impl WithTs<GetMany<'_>> {
    timeout!(read.raw);
}

impl IntoFuture for WithTs<Get> {
    type Output = Result<(Option<Record>, Timestamp), Error>;
    type IntoFuture = Call<(Option<Record>, Timestamp)>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.read.run())
    }
}

impl<'a> IntoFuture for WithTs<GetMany<'a>> {
    type Output = Result<(Vec<Option<Record>>, Timestamp), Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.read.run())
    }
}

/// A scan: see [`Client::scan`]. What it reads is set before its first
/// record; to change it later starts it anew.
#[must_use = "a scan reads nothing until `next` or `page` is called"]
pub struct Scan {
    client: Client,
    /// Without limit and cursor.
    req: ScanRequest,
    limit: Option<usize>,
    at: At,
}

/// Where a scan is.
#[derive(Default)]
struct At {
    cursor: Option<Vec<u8>>,
    items: VecDeque<ScanItem>,
    /// How many records were fetched.
    taken: usize,
    done: bool,
}

/// A record that a scan found.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanItem {
    /// The key that matched: the index key in a scan of an index, else the
    /// primary key.
    pub key: Tuple,
    pub record: Record,
}

/// Where the next page of a scan starts. It can be stored, as bytes, and is
/// good for as long as the scan's snapshot is kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanCursor(Vec<u8>);

impl ScanCursor {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl From<Vec<u8>> for ScanCursor {
    fn from(b: Vec<u8>) -> ScanCursor {
        ScanCursor(b)
    }
}

/// One page of a scan.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanPage {
    pub items: Vec<ScanItem>,
    /// The timestamp of the snapshot read, the same for all pages.
    pub ts: Timestamp,
    /// Continues the scan; `None` once it is done.
    pub cursor: Option<ScanCursor>,
}

impl Scan {
    fn over(mut self, index: Option<String>, range: impl RangeBounds<Tuple>) -> Self {
        self.req.index = index;
        self.req.start = range.start_bound().cloned();
        self.req.end = range.end_bound().cloned();
        self.at = At::default();
        self
    }

    /// Primary keys that begin with these components. A prefix is made of
    /// whole components: `key!["open"]` is one of `key!["open", 7]`, but not
    /// of `key!["opened"]`. An empty one is one of every key.
    pub fn key_prefix(self, prefix: Tuple) -> Self {
        self.over(None, with_prefix(prefix))
    }

    /// Primary keys within a range, such as `key![42, 1000]..key![42, 2000]`.
    /// An end that is shorter than the keys acts on prefixes: `..=key![42]`
    /// includes `key![42, 7]`.
    pub fn key_range(self, range: impl RangeBounds<Tuple>) -> Self {
        self.over(None, range)
    }

    /// Keys of an index that begin with these components, as in
    /// [`Scan::key_prefix`].
    pub fn index_prefix(self, index: impl Into<String>, prefix: Tuple) -> Self {
        self.over(Some(index.into()), with_prefix(prefix))
    }

    /// Keys of an index within a range, as in [`Scan::key_range`].
    pub fn index_range(self, index: impl Into<String>, range: impl RangeBounds<Tuple>) -> Self {
        self.over(Some(index.into()), range)
    }

    /// Leave out the records that are not in `span`: those that scanning it would
    /// not return. A record with several keys in an index is in it if one of them
    /// is. Several filters all have to hold.
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) {
    /// // Customer 7's open orders.
    /// let orders = db
    ///     .scan("orders")
    ///     .index_prefix("customer", key![7])
    ///     .filter(index_prefix("status", key!["open"]));
    /// # }
    /// ```
    ///
    /// The scan still visits every record in its own span. If a filter leaves out
    /// most of them, an index with both keys, here customer and status, is
    /// faster.
    pub fn filter(self, span: Span) -> Self {
        self.keep(vec![span], false)
    }

    /// Leave out the records that are in none of `spans`: see [`Scan::filter`].
    pub fn filter_any(self, spans: impl IntoIterator<Item = Span>) -> Self {
        self.keep(spans.into_iter().collect(), false)
    }

    /// Leave out the records that are in `span`: see [`Scan::filter`].
    pub fn filter_not(self, span: Span) -> Self {
        self.keep(vec![span], true)
    }

    fn keep(mut self, any: Vec<Span>, not: bool) -> Self {
        let any = any.into_iter().map(|s| s.0).collect();
        self.req.filters.push(Filter { any, not });
        self.at = At::default();
        self
    }

    /// From the last key to the first.
    pub fn reverse(mut self) -> Self {
        self.req.reverse = true;
        self.at = At::default();
        self
    }

    /// End after `n` records.
    pub fn limit(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self.at = At::default();
        self
    }

    /// The next record; `None` after the last. After an error it can be
    /// called again, and goes on where it was.
    pub async fn next(&mut self) -> Result<Option<ScanItem>, Error> {
        self.check()?;
        loop {
            if let Some(item) = self.at.items.pop_front() {
                return Ok(Some(item));
            }
            if self.at.done {
                return Ok(None);
            }
            let left = self.limit.map_or(SCAN_PAGE, |l| l - self.at.taken);
            let page = self.fetch(left.min(SCAN_PAGE), &self.at.cursor).await?;
            self.at.taken += page.items.len();
            self.at.items = page.items.into();
            self.at.cursor = page.cursor.map(|c| c.0);
            self.at.done =
                self.at.cursor.is_none() || self.limit.is_some_and(|l| l <= self.at.taken);
        }
    }

    /// One page, for a caller that cannot keep a scan between pages, such as
    /// a web page that shows the next ones on request. `cursor` is the last
    /// page's, of a scan that asked for the same, and `None` for the first
    /// page. A page holds [`Scan::limit`] records, 100 unless set, or fewer
    /// if it is the last.
    pub async fn page(&self, cursor: Option<ScanCursor>) -> Result<ScanPage, Error> {
        self.check()?;
        let limit = self.limit.unwrap_or(DEFAULT_PAGE);
        let mut cursor = cursor.map(|c| c.0);
        let mut items = Vec::new();
        loop {
            let left = limit - items.len();
            let page = self.fetch(left.min(MAX_SCAN_PAGE), &cursor).await?;
            items.extend(page.items);
            if page.cursor.is_none() || items.len() >= limit {
                return Ok(ScanPage { items, ..page });
            }
            cursor = page.cursor.map(|c| c.0);
        }
    }

    fn check(&self) -> Result<(), Error> {
        let bad = |m: &str| Err(Error::InvalidArgument(m.into()));
        if self.limit == Some(0) {
            return bad("a scan's limit must be positive");
        }
        // It would mean the primary key.
        if self.req.index.as_deref() == Some("") {
            return bad("a scan of an index without a name");
        }
        for f in &self.req.filters {
            if f.any.is_empty() {
                return bad("a filter without a span");
            }
            if f.any.iter().any(|s| s.index.as_deref() == Some("")) {
                return bad("a filter on an index without a name");
            }
        }
        Ok(())
    }

    /// At most `limit` records after `cursor`: maybe fewer, or even none,
    /// and yet not the last.
    async fn fetch(&self, limit: usize, cursor: &Option<Vec<u8>>) -> Result<ScanPage, Error> {
        let page = self
            .client
            .raw
            .scan(&ScanRequest {
                limit: limit as u32,
                cursor: cursor.clone(),
                ..self.req.clone()
            })
            .await?;
        if page.items.len() > limit {
            return Err(Error::Unavailable("a scan answered with too much".into()));
        }
        let item = |i: zeta_core::ScanItem| ScanItem {
            key: i.key,
            record: i.record.into(),
        };
        Ok(ScanPage {
            items: page.items.into_iter().map(item).collect(),
            ts: page.ts.into(),
            cursor: page.cursor.map(ScanCursor),
        })
    }
}

/// A part of a keyspace in the order of one kind of key, for [`Scan::filter`]: made
/// by [`key_prefix`], [`key_range`], [`index_prefix`] or [`index_range`].
#[derive(Clone, Debug, PartialEq)]
pub struct Span(KeySpan);

impl Span {
    fn new(index: Option<String>, range: impl RangeBounds<Tuple>) -> Span {
        Span(KeySpan {
            index,
            start: range.start_bound().cloned(),
            end: range.end_bound().cloned(),
        })
    }
}

/// Primary keys that begin with these components, as in [`Scan::key_prefix`].
pub fn key_prefix(prefix: Tuple) -> Span {
    Span::new(None, with_prefix(prefix))
}

/// Primary keys within a range, as in [`Scan::key_range`].
pub fn key_range(range: impl RangeBounds<Tuple>) -> Span {
    Span::new(None, range)
}

/// Keys of an index that begin with these components, as in
/// [`Scan::index_prefix`].
pub fn index_prefix(index: impl Into<String>, prefix: Tuple) -> Span {
    Span::new(Some(index.into()), with_prefix(prefix))
}

/// Keys of an index within a range, as in [`Scan::index_range`].
pub fn index_range(index: impl Into<String>, range: impl RangeBounds<Tuple>) -> Span {
    Span::new(Some(index.into()), range)
}

/// The keys that begin with `prefix`.
pub(crate) fn with_prefix(prefix: Tuple) -> (Bound<Tuple>, Bound<Tuple>) {
    if prefix.0.is_empty() {
        return (Bound::Unbounded, Bound::Unbounded);
    }
    (Bound::Included(prefix.clone()), Bound::Included(prefix))
}
