//! Following a change feed (R-CDC-1).

use std::collections::VecDeque;
use std::future::IntoFuture;
use std::ops::{Bound, RangeBounds};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::task::JoinSet;
use zeta_core::{ChangesFrom, ChangesPage, ChangesRequest, Error as Core, Tuple};
use zeta_proto::{self as wire, pb};

use crate::raw::{MAX_RETRY_WAIT, RETRY_PAUSE};
use crate::reads::with_prefix;
use crate::{Call, Client, Error, Record, Timestamp};

impl Client {
    /// Subscribe to the change feeds of one or more keyspaces, each named
    /// once:
    ///
    /// ```no_run
    /// # use zeta_client::*;
    /// # async fn f(db: Client) -> Result<(), Error> {
    /// let mut sub = db.subscribe(["orders"], SubscribeFrom::Beginning).await?;
    /// loop {
    ///     match sub.next().await? {
    ///         Event::Change(c) => println!("{} is now {:?}", c.pk, c.record),
    ///         Event::Watermark(w) => println!("complete as of {}", w.ts),
    ///     }
    /// }
    /// # }
    /// ```
    pub fn subscribe(
        &self,
        keyspaces: impl IntoIterator<Item = impl Into<String>>,
        from: SubscribeFrom,
    ) -> Subscribe {
        Subscribe {
            client: self.clone(),
            keyspaces: keyspaces.into_iter().map(Into::into).collect(),
            from,
            start: Bound::Unbounded,
            end: Bound::Unbounded,
        }
    }
}

/// A subscription to begin: see [`Client::subscribe`].
#[must_use = "a subscription begins when this is awaited"]
pub struct Subscribe {
    client: Client,
    keyspaces: Vec<String>,
    from: SubscribeFrom,
    start: Bound<Tuple>,
    end: Bound<Tuple>,
}

impl Subscribe {
    /// Only records whose primary keys begin with these components.
    pub fn key_prefix(self, prefix: Tuple) -> Self {
        self.key_range(with_prefix(prefix))
    }

    /// Only records whose primary keys lie within a range, as in
    /// [`Scan::key_range`](crate::Scan::key_range).
    pub fn key_range(mut self, range: impl RangeBounds<Tuple>) -> Self {
        self.start = range.start_bound().cloned();
        self.end = range.end_bound().cloned();
        self
    }

    async fn begin(self) -> Result<Subscription, Error> {
        let mut names = self.keyspaces;
        let given = names.len();
        names.sort();
        names.dedup();
        if names.is_empty() || names.len() != given || names.len() > u16::MAX as usize {
            return Err(Error::InvalidArgument(
                "subscribe to one or more distinct keyspaces".into(),
            ));
        }
        let froms = match self.from {
            SubscribeFrom::Beginning => vec![ChangesFrom::Beginning; names.len()],
            SubscribeFrom::Timestamp(t) => vec![ChangesFrom::Timestamp(t.into()); names.len()],
            SubscribeFrom::Now => vec![ChangesFrom::Now; names.len()],
            SubscribeFrom::Cursor(c) => {
                decode_subscription(&c.0, &names, (&self.start, &self.end))?
            }
        };
        let mut sub = Subscription {
            client: self.client,
            start: self.start,
            end: self.end,
            feeds: names
                .into_iter()
                .zip(froms)
                .map(|(keyspace, from)| Feed {
                    keyspace,
                    from,
                    watermark: None,
                    resolved: 0,
                    done: true,
                })
                .collect(),
            events: VecDeque::new(),
            reading: JoinSet::new(),
            target: None,
            emitted: 0,
            next: 0,
            quiet: true,
            idle: Duration::ZERO,
            rested: false,
            asked: Instant::now(),
            next_poll: Instant::now(),
        };
        // Fix `now` before any event, so that every cursor handed out
        // names a point in time, not "now" again.
        for i in 0..sub.feeds.len() {
            if sub.feeds[i].from == ChangesFrom::Now {
                let page = sub.page(i, None, Duration::ZERO).await?;
                sub.feeds[i].from = ChangesFrom::Cursor(page.cursor);
                sub.feeds[i].watermark = page.watermark;
                sub.feeds[i].resolved = page.resolved;
            }
        }
        Ok(sub)
    }
}

impl IntoFuture for Subscribe {
    type Output = Result<Subscription, Error>;
    type IntoFuture = Call<Subscription>;

    fn into_future(self) -> Call<Subscription> {
        Box::pin(self.begin())
    }
}

/// Where a subscription starts.
#[derive(Clone, Debug, PartialEq)]
pub enum SubscribeFrom {
    /// Every live record, then every change after them.
    Beginning,
    /// Only changes from now on. It starts with a watermark at once, which
    /// only marks the position: the consumer holds nothing yet.
    Now,
    /// Every record that changed after this, then every change after them.
    Timestamp(Timestamp),
    /// Just after the event that gave the cursor. The subscription must be
    /// for the same keyspaces and primary keys; with others, which would miss
    /// what the first left out, it is refused.
    Cursor(Cursor),
}

/// A position in a subscription, to resume from. It is opaque, and can be
/// stored, as bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor(Vec<u8>);

impl Cursor {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl From<Vec<u8>> for Cursor {
    fn from(b: Vec<u8>) -> Cursor {
        Cursor(b)
    }
}

/// What a subscription delivers.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    Change(Change),
    Watermark(Watermark),
}

/// A record's latest state, committed at `ts`.
#[derive(Clone, Debug, PartialEq)]
pub struct Change {
    pub keyspace: String,
    pub pk: Tuple,
    pub ts: Timestamp,
    /// `None` once the record is deleted.
    pub record: Option<Record>,
    /// Where to resume from just after this change.
    pub cursor: Cursor,
}

/// Once every event before it is applied, the subscribed keyspaces, within
/// the keys subscribed to, are exactly as the database was at `ts`.
#[derive(Clone, Debug, PartialEq)]
pub struct Watermark {
    pub ts: Timestamp,
    /// Where to resume from just after it.
    pub cursor: Cursor,
}

/// Feed entries a page visits at most.
const FEED_PAGE: u32 = 256;

/// The longest pause from asking for a page of a round that brought no change
/// to asking again.
const MAX_FEED_POLL: Duration = Duration::from_millis(200);

/// How long a node may wait for a change before it answers. A quiet feed's
/// watermark moves on about this often.
const FEED_WAIT: Duration = Duration::from_secs(1);

/// The format of a subscription's cursor.
const SUBSCRIPTION_CURSOR: u8 = 2;

/// A stream of changes and watermarks over one or more keyspaces, read a
/// page at a time from any replica. The server keeps no state for it: its
/// position is the cursor of the last event taken.
///
/// Each keyspace's feed advances in rounds. With several keyspaces, every
/// round ends at one timestamp for all of them, so that a watermark holds
/// across them all; a watermark is delivered only when all have reached
/// it.
pub struct Subscription {
    client: Client,
    start: Bound<Tuple>,
    end: Bound<Tuple>,
    feeds: Vec<Feed>,
    events: VecDeque<Event>,
    /// The page being read, if any: of keyspace `next`, or the first after it
    /// not done. It outlives a call of `next` that is dropped, for the next
    /// call to take, and ends with the subscription.
    reading: JoinSet<Result<ChangesPage, Error>>,
    /// Where the current round ends, for every keyspace.
    target: Option<u64>,
    /// The last watermark delivered.
    emitted: u64,
    /// The next keyspace to read a page of.
    next: usize,
    /// Whether the current round has brought no change so far.
    quiet: bool,
    /// The pause after a round that brought none.
    idle: Duration,
    /// Whether the current round began after such a pause.
    rested: bool,
    /// When the page being read was asked for.
    asked: Instant,
    /// When to poll again. A point in time, not a pause: a caller that keeps
    /// giving up on `next` early would start a pause over each time.
    next_poll: Instant,
}

struct Feed {
    keyspace: String,
    from: ChangesFrom,
    /// The watermark of its last round.
    watermark: Option<u64>,
    /// The resolved timestamp last reported for its group.
    resolved: u64,
    /// Whether it finished the current round.
    done: bool,
}

impl Subscription {
    /// The next event. It waits for one, also while no node can be reached,
    /// or those that can are too busy. An error is one that needs the caller,
    /// such as [`Error::CursorExpired`], after which only a new subscription
    /// from the beginning has everything. Dropping the future loses nothing:
    /// the next call goes on with the request this one waited for.
    pub async fn next(&mut self) -> Result<Event, Error> {
        loop {
            if let Some(e) = self.events.pop_front() {
                return Ok(e);
            }
            if self.next_poll > Instant::now() {
                tokio::time::sleep_until(self.next_poll.into()).await;
            }
            let pause = match self.step().await {
                Ok(found) => {
                    self.quiet &= !found;
                    let over = self.feeds.iter().all(|f| f.done);
                    if !self.quiet {
                        self.idle = Duration::ZERO;
                        self.rested = false;
                        Duration::ZERO
                    } else if !over {
                        // A busy feed may be next.
                        Duration::ZERO
                    } else if self.rested && self.target.is_some_and(|t| t < self.resolved()) {
                        // A round of several feeds ends where the one before it
                        // found that it could. Before the pause, that was long
                        // ago: another looks at what came during the pause.
                        self.rested = false;
                        Duration::ZERO
                    } else {
                        self.idle = (self.idle * 2).clamp(Duration::from_millis(5), MAX_FEED_POLL);
                        self.rested = true;
                        // Less what the node waited before it answered.
                        self.idle.saturating_sub(self.asked.elapsed())
                    }
                }
                // These go away by themselves.
                Err(
                    Error::Unavailable(_)
                    | Error::DeadlineExceeded
                    | Error::Overloaded { .. }
                    | Error::SnapshotExpired,
                ) => MAX_FEED_POLL,
                Err(e) => return Err(e),
            };
            self.next_poll = Instant::now() + pause;
        }
    }

    /// Read one page; whether it brought changes, or there may be more.
    async fn step(&mut self) -> Result<bool, Error> {
        if self.feeds.iter().all(|f| f.done) {
            self.start_round();
        }
        let n = self.feeds.len();
        let i = (0..n)
            .map(|k| (self.next + k) % n)
            .find(|&k| !self.feeds[k].done)
            .expect("a round has a keyspace left to read");
        if self.reading.is_empty() {
            // Once there is nothing new, the node that is asked waits for
            // something. Not with several feeds: another may have it first.
            let wait = if n == 1 && !self.idle.is_zero() {
                FEED_WAIT
            } else {
                Duration::ZERO
            };
            self.asked = Instant::now();
            self.reading.spawn(self.page(i, self.target, wait));
        }
        // Nothing changes before the page is here: a call that is dropped
        // meanwhile leaves the next one to find the same keyspace.
        let page = match self.reading.join_next().await {
            Some(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Some(Ok(page)) => page,
            // Canceled with the runtime that ran it: read it again.
            _ => Err(Error::Unavailable("the runtime ended".into())),
        };
        self.next = (i + 1) % n;
        let page = page?;
        // Without a watermark there are more entries, even if the bounds left
        // out those of this page. A later watermark alone is nothing new: any
        // write to the same group moves it.
        let found = page.watermark.is_none() || !page.changes.is_empty();
        for c in page.changes {
            let cursor = self.cursor_with(i, &ChangesFrom::Cursor(c.cursor));
            self.events.push_back(Event::Change(Change {
                keyspace: self.feeds[i].keyspace.clone(),
                pk: c.pk,
                ts: c.ts.into(),
                record: c.record.map(Record::from),
                cursor,
            }));
        }
        let f = &mut self.feeds[i];
        f.from = ChangesFrom::Cursor(page.cursor);
        f.resolved = page.resolved;
        if let Some(w) = page.watermark {
            f.watermark = Some(w);
            f.done = true;
        }
        // A watermark once every keyspace stands at the same one.
        if let Some(w) = self.feeds[0].watermark
            && w > self.emitted
            && self.feeds.iter().all(|f| f.done && f.watermark == Some(w))
        {
            self.emitted = w;
            let cursor = self.cursor_with(0, &self.feeds[0].from.clone());
            let ts = w.into();
            self.events
                .push_back(Event::Watermark(Watermark { ts, cursor }));
        }
        Ok(found)
    }

    /// How far the groups of all keyspaces have resolved, as last reported.
    fn resolved(&self) -> u64 {
        self.feeds.iter().map(|f| f.resolved).min().unwrap_or(0)
    }

    /// Start a round in every keyspace. Alone, a keyspace's round ends
    /// where its replica has resolved. Together, at one timestamp: at
    /// least every keyspace's last watermark (a round that outlived the
    /// history may have ended later than asked), and otherwise as far as
    /// all their groups have resolved.
    fn start_round(&mut self) {
        self.quiet = true;
        for f in &mut self.feeds {
            f.done = false;
        }
        self.target = if self.feeds.len() == 1 {
            None
        } else {
            let resolved = self.resolved();
            let ahead = self.feeds.iter().filter_map(|f| f.watermark).max();
            match ahead {
                // Before any round, each keyspace ends its first where it
                // can; the next brings them together.
                None if resolved == 0 => None,
                a => Some(resolved.max(a.unwrap_or(0))),
            }
        };
    }

    /// One page of keyspace `i`, for which the node may wait up to `wait`;
    /// retried while the servers are busy, for as long as the client lets a
    /// request take.
    fn page(
        &self,
        i: usize,
        upto: Option<u64>,
        wait: Duration,
    ) -> impl Future<Output = Result<ChangesPage, Error>> + Send + use<> {
        let client = self.client.raw.clone();
        let req = ChangesRequest {
            keyspace: self.feeds[i].keyspace.clone(),
            start: self.start.clone(),
            end: self.end.clone(),
            from: self.feeds[i].from.clone(),
            limit: FEED_PAGE,
            upto,
        };
        async move {
            let deadline = Instant::now() + client.timeout;
            loop {
                let r = client.changes(&req, wait).await;
                let pause = match &r {
                    // The history moved on as the round continued: again.
                    Err(Core::SnapshotExpired) => RETRY_PAUSE,
                    Err(Core::Overloaded { retry_after_ms }) => retry_after_ms
                        .map_or(RETRY_PAUSE, |ms| Duration::from_millis(ms.into()))
                        .min(MAX_RETRY_WAIT),
                    _ => return Ok(r?),
                };
                if Instant::now() + pause >= deadline {
                    return Ok(r?);
                }
                tokio::time::sleep(pause).await;
            }
        }
    }

    /// The subscription's cursor, with keyspace `i` at `at`.
    fn cursor_with(&self, i: usize, at: &ChangesFrom) -> Cursor {
        let mut v = vec![SUBSCRIPTION_CURSOR];
        v.extend_from_slice(&(self.feeds.len() as u16).to_be_bytes());
        for (k, f) in self.feeds.iter().enumerate() {
            let from = if k == i { at } else { &f.from };
            v.extend_from_slice(&(f.keyspace.len() as u16).to_be_bytes());
            v.extend_from_slice(f.keyspace.as_bytes());
            match from {
                ChangesFrom::Beginning => v.push(0),
                // Invariant: `begin` replaces `now` before any event.
                ChangesFrom::Now => unreachable!("no cursor is taken at now"),
                ChangesFrom::Timestamp(t) => {
                    v.push(2);
                    v.extend_from_slice(&t.to_be_bytes());
                }
                ChangesFrom::Cursor(c) => {
                    v.push(3);
                    v.extend_from_slice(&(c.len() as u32).to_be_bytes());
                    v.extend_from_slice(c);
                }
            }
        }
        for b in [&self.start, &self.end] {
            let b = wire::bound_to_pb(b).encode_to_vec();
            v.extend_from_slice(&(b.len() as u32).to_be_bytes());
            v.extend_from_slice(&b);
        }
        Cursor(v)
    }
}

/// Each keyspace's position in a subscription cursor, in the order of
/// `names` (sorted), which must be the keyspaces it was taken for, as `keys`
/// must be the bounds.
fn decode_subscription(
    c: &[u8],
    names: &[String],
    keys: (&Bound<Tuple>, &Bound<Tuple>),
) -> Result<Vec<ChangesFrom>, Error> {
    let bad = || Error::InvalidArgument("bad subscription cursor".into());
    let mut r = c;
    let mut take = |n: usize| -> Result<&[u8], Error> {
        if r.len() < n {
            return Err(bad());
        }
        let (a, b) = r.split_at(n);
        r = b;
        Ok(a)
    };
    if take(1)? != [SUBSCRIPTION_CURSOR] {
        return Err(bad());
    }
    let count = u16::from_be_bytes(take(2)?.try_into().expect("2 bytes")) as usize;
    if count != names.len() {
        return Err(Error::InvalidArgument(
            "a subscription cursor for other keyspaces".into(),
        ));
    }
    let mut froms = Vec::with_capacity(count);
    for name in names {
        let len = u16::from_be_bytes(take(2)?.try_into().expect("2 bytes")) as usize;
        if take(len)? != name.as_bytes() {
            return Err(Error::InvalidArgument(
                "a subscription cursor for other keyspaces".into(),
            ));
        }
        froms.push(match take(1)?[0] {
            0 => ChangesFrom::Beginning,
            2 => ChangesFrom::Timestamp(u64::from_be_bytes(take(8)?.try_into().expect("8 bytes"))),
            3 => {
                let len = u32::from_be_bytes(take(4)?.try_into().expect("4 bytes")) as usize;
                ChangesFrom::Cursor(take(len)?.to_vec())
            }
            _ => return Err(bad()),
        });
    }
    let mut same = true;
    for now in [keys.0, keys.1] {
        let len = u32::from_be_bytes(take(4)?.try_into().expect("4 bytes")) as usize;
        let then = pb::Bound::decode(take(len)?).map_err(|_| bad())?;
        same &= wire::bound_from_pb(Some(then)).map_err(|_| bad())? == *now;
    }
    if !r.is_empty() {
        return Err(bad());
    }
    if !same {
        return Err(Error::InvalidArgument(
            "a subscription cursor for other primary keys".into(),
        ));
    }
    Ok(froms)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A subscription cursor names its keyspaces, their positions and its
    /// key bounds; a cursor for others, or a damaged one, is refused, never
    /// misread. The bytes are the same in the Go client's test.
    // spec: R-CDC-4, R-WIRE-6
    #[test]
    fn a_subscription_cursor_is_checked() {
        let names = vec!["a".to_string(), "b".to_string()];
        let mut good = vec![SUBSCRIPTION_CURSOR, 0, 2];
        for (n, tail) in [("a", vec![0u8]), ("b", vec![2, 0, 0, 0, 0, 0, 0, 0, 7])] {
            good.extend_from_slice(&(n.len() as u16).to_be_bytes());
            good.extend_from_slice(n.as_bytes());
            good.extend_from_slice(&tail);
        }
        // From (1), a signed integer, on.
        good.extend_from_slice(&[0, 0, 0, 6, 18, 4, 10, 2, 32, 2]);
        good.extend_from_slice(&[0, 0, 0, 2, 10, 0]);
        let from_1 = Bound::Included(crate::key![1]);
        let keys = (&from_1, &Bound::Unbounded);
        assert_eq!(
            decode_subscription(&good, &names, keys).unwrap(),
            vec![ChangesFrom::Beginning, ChangesFrom::Timestamp(7)]
        );
        let other = vec!["a".to_string(), "c".to_string()];
        assert!(decode_subscription(&good, &other, keys).is_err());
        assert!(decode_subscription(&good, &names[..1], keys).is_err());
        for cut in 0..good.len() {
            assert!(
                decode_subscription(&good[..cut], &names, keys).is_err(),
                "cut at {cut}"
            );
        }
        let all = (&Bound::Unbounded, &Bound::Unbounded);
        assert!(decode_subscription(&good, &names, all).is_err());
        let mut longer = good.clone();
        longer.push(0);
        assert!(decode_subscription(&longer, &names, keys).is_err());
        // `now` (1) and unknown tags.
        for tag in [1u8, 4] {
            let mut bad = good.clone();
            bad[6] = tag;
            assert!(decode_subscription(&bad, &names, keys).is_err());
        }
    }

    /// A subscription waits while its servers are busy, however long, and
    /// goes on once they are not.
    // spec: R-LAT-2, R-CDC-1
    #[tokio::test]
    async fn a_subscription_waits_for_busy_servers() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use zeta_proto::{self as wire, pb};
        let busy = std::sync::Arc::new(AtomicBool::new(true));
        let state = busy.clone();
        let addr = crate::raw::tests::fake_server(move |_| {
            let e = match state.load(Ordering::Relaxed) {
                true => Core::Overloaded {
                    retry_after_ms: None,
                },
                false => Core::CursorExpired,
            };
            pb::response::Result::Error(wire::error_to_pb(&e))
        })
        .await;
        let c = Client::connect([addr]).await.unwrap();
        let c = c.with_timeout(Duration::from_millis(100));
        let sub = c.subscribe(["k"], SubscribeFrom::Beginning).await;
        let mut sub = sub.unwrap();
        let waited = tokio::time::timeout(Duration::from_millis(500), sub.next()).await;
        assert!(waited.is_err(), "{waited:?}");
        busy.store(false, Ordering::Relaxed);
        let r = tokio::time::timeout(Duration::from_secs(10), sub.next()).await;
        assert_eq!(r.unwrap(), Err(Error::CursorExpired));
    }

    /// A caller that gives up on `next` sooner than the feed is polled still
    /// gets what comes.
    // spec: R-CDC-1
    #[tokio::test]
    async fn impatient_calls_get_the_events() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use zeta_proto::pb;
        // An idle feed, whose watermark moves on after a second.
        let begun = Instant::now();
        let polls = std::sync::Arc::new(AtomicU64::new(0));
        let seen = polls.clone();
        let addr = crate::raw::tests::fake_server(move |_| {
            seen.fetch_add(1, Ordering::Relaxed);
            let ts = 5 + u64::from(begun.elapsed() > Duration::from_secs(1));
            pb::response::Result::Changes(pb::ChangesResponse {
                watermark: Some(ts),
                ..Default::default()
            })
        })
        .await;
        let c = Client::connect([addr]).await.unwrap();
        let sub = c.subscribe(["k"], SubscribeFrom::Beginning).await;
        let mut sub = sub.unwrap();
        let mut got = Vec::new();
        while got.len() < 2 && begun.elapsed() < Duration::from_secs(10) {
            let next = tokio::time::timeout(Duration::from_millis(20), sub.next());
            if let Ok(e) = next.await {
                let Event::Watermark(w) = e.unwrap() else {
                    panic!("a change")
                };
                got.push(u64::from(w.ts));
            }
        }
        assert_eq!(got, [5, 6]);
        let n = polls.load(Ordering::Relaxed);
        assert!(n < 30, "{n} polls: it still pauses between them");
    }

    /// Once a keyspace has nothing new, the node waits for something, and is
    /// asked again as soon as it answers.
    // spec: R-CDC-6
    #[tokio::test(flavor = "multi_thread")]
    async fn a_quiet_feed_lets_the_node_wait() {
        let asked = polls(&["k"], Duration::from_millis(300)).await;
        assert_eq!(asked[0], 0, "the first watermark comes at once");
        assert!(asked[1..].iter().all(|ms| *ms == 1000), "{asked:?}");
        // Two at once and then one every 300 ms, for 1.5 s.
        assert!((3..=8).contains(&asked.len()), "{asked:?}");
    }

    /// Several keyspaces with nothing new are asked for again after a pause,
    /// also if other writes to their groups keep moving their watermarks. So is
    /// one, if the node does not wait.
    // spec: R-CDC-6
    #[tokio::test(flavor = "multi_thread")]
    async fn a_moving_watermark_is_nothing_new() {
        let asked = polls(&["a", "b"], Duration::ZERO).await;
        assert!(asked.iter().all(|ms| *ms == 0), "{asked:?}");
        assert!((6..100).contains(&asked.len()), "{} polls", asked.len());
        let asked = polls(&["k"], Duration::ZERO).await;
        assert!((4..25).contains(&asked.len()), "{} polls", asked.len());
    }

    /// How long each request let the node wait, over 1.5 s of subscribing to
    /// `keyspaces` that never change, though their watermarks do. The node
    /// answers one that it may wait for after `held`.
    async fn polls(keyspaces: &[&str], held: Duration) -> Vec<u32> {
        use std::sync::{Arc, Mutex};
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        let addr = crate::raw::tests::fake_server(move |op| {
            // The client also lists the nodes.
            let pb::request::Op::Changes(page) = op else {
                let e = Core::Unavailable("not a feed".into());
                return pb::response::Result::Error(wire::error_to_pb(&e));
            };
            let mut seen = seen.lock().unwrap();
            seen.push(page.wait_ms);
            if page.wait_ms > 0 {
                std::thread::sleep(held);
            }
            let now = seen.len() as u64;
            pb::response::Result::Changes(pb::ChangesResponse {
                watermark: Some(page.upto.unwrap_or(now)),
                resolved: now,
                ..Default::default()
            })
        })
        .await;
        let c = Client::connect([addr]).await.unwrap();
        let sub = c.subscribe(keyspaces.iter().copied(), SubscribeFrom::Beginning);
        let mut sub = sub.await.unwrap();
        let _ = tokio::time::timeout(Duration::from_millis(1500), async {
            loop {
                let e = sub.next().await.unwrap();
                assert!(matches!(e, Event::Watermark(_)));
            }
        })
        .await;
        let asked = asked.lock().unwrap();
        asked.clone()
    }

    /// A caller that gives up on `next` sooner than the server answers still
    /// gets what comes, each page for the keyspace it was asked for: a call
    /// goes on with the page the last one asked for, and none asks for another
    /// meanwhile.
    // spec: R-CDC-1, R-CDC-3
    #[tokio::test(flavor = "multi_thread")]
    async fn impatient_calls_get_slow_answers() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let polls = Arc::new(AtomicU64::new(0));
        let seen = polls.clone();
        let addr = crate::raw::tests::fake_server(move |op| {
            // The client also lists the nodes.
            let pb::request::Op::Changes(page) = op else {
                let e = Core::Unavailable("not a feed".into());
                return pb::response::Result::Error(wire::error_to_pb(&e));
            };
            let n = seen.fetch_add(1, Ordering::Relaxed) + 1;
            std::thread::sleep(Duration::from_millis(100));
            pb::response::Result::Changes(pb::ChangesResponse {
                changes: vec![pb::ChangeEvent {
                    pk: Some(wire::tuple_to_pb(&crate::key![page.keyspace])),
                    ts: n,
                    ..Default::default()
                }],
                watermark: Some(page.upto.unwrap_or(1)),
                resolved: n + 1,
                ..Default::default()
            })
        })
        .await;
        let c = Client::connect([addr]).await.unwrap();
        let sub = c.subscribe(["a", "b"], SubscribeFrom::Beginning).await;
        let mut sub = sub.unwrap();
        let begun = Instant::now();
        let mut got = Vec::new();
        while got.len() < 6 && begun.elapsed() < Duration::from_secs(10) {
            let next = tokio::time::timeout(Duration::from_millis(20), sub.next());
            if let Ok(e) = next.await {
                got.push(match e.unwrap() {
                    Event::Change(c) => {
                        assert_eq!(c.pk, crate::key![c.keyspace.clone()]);
                        format!("{} {}", c.keyspace, u64::from(c.ts))
                    }
                    Event::Watermark(w) => format!("to {}", u64::from(w.ts)),
                });
            }
        }
        assert_eq!(got, ["a 1", "b 2", "to 1", "a 3", "b 4", "to 2"]);
        assert_eq!(polls.load(Ordering::Relaxed), 4);
    }

    /// The page being read ends with its subscription.
    // spec: R-CDC-1
    #[tokio::test]
    async fn a_page_ends_with_its_subscription() {
        let addr = crate::raw::tests::fake_node(|_| None, |_| true).await;
        let c = Client::connect([addr]).await.unwrap();
        // The page itself could wait for much longer than this test.
        let c = c.with_timeout(Duration::from_secs(3600));
        let sub = c.subscribe(["k"], SubscribeFrom::Beginning).await;
        let mut sub = sub.unwrap();
        let next = tokio::time::timeout(Duration::from_millis(20), sub.next()).await;
        assert!(next.is_err(), "{next:?}");
        assert_eq!(sub.reading.len(), 1, "the page outlives the call");
        let tasks = tokio::runtime::Handle::current().metrics();
        let before = tasks.num_alive_tasks();
        drop(sub);
        let ended = async {
            while tasks.num_alive_tasks() >= before {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let r = tokio::time::timeout(Duration::from_secs(10), ended).await;
        r.expect("the page is still being read");
    }
}
