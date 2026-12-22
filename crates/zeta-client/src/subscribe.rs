//! Following a change feed (R-CDC-1).

use std::collections::VecDeque;
use std::ops::Bound;
use std::time::{Duration, Instant};

use zeta_core::{ChangesFrom, ChangesPage, ChangesRequest, Error, Record, Tuple};

use super::Client;
use super::route::{MAX_RETRY_WAIT, RETRY_PAUSE};

impl Client {
    /// Subscribe to the change feeds of `keyspaces`, within primary-key
    /// bounds `start` and `end` (R-CDC-1). See [`Subscription`]. A cursor
    /// resumes the same keyspaces with the same bounds: it does not record
    /// them, and other bounds would miss what the first left out.
    /// `Now` starts with a watermark at once, which only marks the
    /// position: the consumer holds nothing yet.
    pub async fn subscribe(
        &self,
        keyspaces: &[&str],
        start: Bound<Tuple>,
        end: Bound<Tuple>,
        from: SubscribeFrom,
    ) -> Result<Subscription, Error> {
        let mut names: Vec<String> = keyspaces.iter().map(|k| k.to_string()).collect();
        names.sort();
        names.dedup();
        if names.is_empty() || names.len() != keyspaces.len() || names.len() > u16::MAX as usize {
            return Err(Error::InvalidArgument(
                "subscribe to one or more distinct keyspaces".into(),
            ));
        }
        let froms = match from {
            SubscribeFrom::Beginning => vec![ChangesFrom::Beginning; names.len()],
            SubscribeFrom::Timestamp(t) => vec![ChangesFrom::Timestamp(t); names.len()],
            SubscribeFrom::Now => vec![ChangesFrom::Now; names.len()],
            SubscribeFrom::Cursor(c) => decode_subscription(&c, &names)?,
        };
        let mut sub = Subscription {
            client: self.clone(),
            start,
            end,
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
            target: None,
            emitted: 0,
            next: 0,
            idle: Duration::ZERO,
        };
        // Fix `now` before any event, so that every cursor handed out
        // names a point in time, not "now" again.
        for i in 0..sub.feeds.len() {
            if sub.feeds[i].from == ChangesFrom::Now {
                let page = sub.page(i, None).await?;
                sub.feeds[i].from = ChangesFrom::Cursor(page.cursor);
                sub.feeds[i].watermark = page.watermark;
                sub.feeds[i].resolved = page.resolved;
            }
        }
        Ok(sub)
    }
}

/// Where a subscription starts (R-CDC-1).
#[derive(Clone, Debug, PartialEq)]
pub enum SubscribeFrom {
    /// Every live record, then every change after them.
    Beginning,
    /// Changes from now on.
    Now,
    /// Every record that changed after this commit timestamp.
    Timestamp(u64),
    /// Just after the event or watermark that gave this cursor, for the
    /// same keyspaces (R-CDC-4).
    Cursor(Vec<u8>),
}

/// What a subscription delivers.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A record's latest state, committed at `ts`; `record` is `None`
    /// once deleted (R-CDC-2).
    Change {
        keyspace: String,
        pk: Tuple,
        ts: u64,
        record: Option<Record>,
        cursor: Vec<u8>,
    },
    /// Once every event before it is applied, the subscribed keyspaces
    /// within the bounds are exactly as the database was at `ts`
    /// (R-CDC-3).
    Watermark { ts: u64, cursor: Vec<u8> },
}

impl Event {
    /// Where to resume from just after this event (R-CDC-4).
    pub fn cursor(&self) -> &[u8] {
        match self {
            Event::Change { cursor, .. } | Event::Watermark { cursor, .. } => cursor,
        }
    }
}

/// Feed entries a page visits at most.
const FEED_PAGE: u32 = 256;

/// The longest pause between polls of a feed with nothing new.
const MAX_FEED_POLL: Duration = Duration::from_millis(200);

/// The format of a subscription's cursor.
pub(super) const SUBSCRIPTION_CURSOR: u8 = 1;

/// A stream of change events and watermarks over one or more keyspaces
/// (R-CDC-1..4), read a page at a time from any replica, one keyspace
/// after another. The server keeps no state for it (R-CDC-7): its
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
    pub(super) feeds: Vec<Feed>,
    events: VecDeque<Event>,
    /// Where the current round ends, for every keyspace.
    target: Option<u64>,
    /// The last watermark delivered.
    emitted: u64,
    /// The next keyspace to read a page of.
    next: usize,
    /// The pause before the next poll, while nothing new comes.
    idle: Duration,
}

pub(super) struct Feed {
    keyspace: String,
    pub(super) from: ChangesFrom,
    /// The watermark of its last round.
    pub(super) watermark: Option<u64>,
    /// The resolved timestamp last reported for its range.
    pub(super) resolved: u64,
    /// Whether it finished the current round.
    done: bool,
}

impl Subscription {
    /// The next event; waits for one, polling the feeds. After an error
    /// it can be called again: the subscription is where it was.
    pub async fn next(&mut self) -> Result<Event, Error> {
        loop {
            if let Some(e) = self.events.pop_front() {
                return Ok(e);
            }
            if !self.idle.is_zero() {
                tokio::time::sleep(self.idle).await;
            }
            let found = self.step().await?;
            self.idle = if found {
                Duration::ZERO
            } else {
                (self.idle * 2).clamp(Duration::from_millis(5), MAX_FEED_POLL)
            };
        }
    }

    /// Read one page; whether it brought anything to deliver.
    async fn step(&mut self) -> Result<bool, Error> {
        if self.feeds.iter().all(|f| f.done) {
            self.start_round();
        }
        let n = self.feeds.len();
        let i = (0..n)
            .map(|k| (self.next + k) % n)
            .find(|&k| !self.feeds[k].done)
            .expect("a round has a keyspace left to read");
        self.next = (i + 1) % n;
        let target = self.target;
        let page = self.page(i, target).await?;
        // Idle only when a round ends where the last one did: a page that
        // moved through entries, even ones the bounds left out, is
        // progress.
        let mut found = page
            .watermark
            .is_none_or(|w| self.feeds[i].watermark != Some(w));
        for c in page.changes {
            let cursor = self.cursor_with(i, &ChangesFrom::Cursor(c.cursor));
            self.events.push_back(Event::Change {
                keyspace: self.feeds[i].keyspace.clone(),
                pk: c.pk,
                ts: c.ts,
                record: c.record,
                cursor,
            });
            found = true;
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
            self.events.push_back(Event::Watermark { ts: w, cursor });
            found = true;
        }
        Ok(found)
    }

    /// Start a round in every keyspace. Alone, a keyspace's round ends
    /// where its replica has resolved. Together, at one timestamp: at
    /// least every keyspace's last watermark (a round that outlived the
    /// history may have ended later than asked), and otherwise as far as
    /// all their ranges have resolved.
    fn start_round(&mut self) {
        for f in &mut self.feeds {
            f.done = false;
        }
        self.target = if self.feeds.len() == 1 {
            None
        } else {
            let resolved = self.feeds.iter().map(|f| f.resolved).min().unwrap_or(0);
            let ahead = self.feeds.iter().filter_map(|f| f.watermark).max();
            match ahead {
                // Before any round, each keyspace ends its first where it
                // can; the next brings them together.
                None if resolved == 0 => None,
                a => Some(resolved.max(a.unwrap_or(0))),
            }
        };
    }

    /// One page of keyspace `i`, retried while the servers are busy, for
    /// as long as the client lets a request take.
    pub(super) async fn page(&self, i: usize, upto: Option<u64>) -> Result<ChangesPage, Error> {
        let req = ChangesRequest {
            keyspace: self.feeds[i].keyspace.clone(),
            start: self.start.clone(),
            end: self.end.clone(),
            from: self.feeds[i].from.clone(),
            limit: FEED_PAGE,
            upto,
        };
        let deadline = Instant::now() + self.client.timeout;
        loop {
            let r = self.client.changes(&req).await;
            let wait = match &r {
                // The history moved on as the round continued: again.
                Err(Error::SnapshotExpired) => RETRY_PAUSE,
                Err(Error::Overloaded { retry_after_ms }) => retry_after_ms
                    .map_or(RETRY_PAUSE, |ms| Duration::from_millis(ms.into()))
                    .min(MAX_RETRY_WAIT),
                _ => return r,
            };
            if Instant::now() + wait >= deadline {
                return r;
            }
            tokio::time::sleep(wait).await;
        }
    }

    /// The subscription's cursor, with keyspace `i` at `at`.
    fn cursor_with(&self, i: usize, at: &ChangesFrom) -> Vec<u8> {
        let mut v = vec![SUBSCRIPTION_CURSOR];
        v.extend_from_slice(&(self.feeds.len() as u16).to_be_bytes());
        for (k, f) in self.feeds.iter().enumerate() {
            let from = if k == i { at } else { &f.from };
            v.extend_from_slice(&(f.keyspace.len() as u16).to_be_bytes());
            v.extend_from_slice(f.keyspace.as_bytes());
            match from {
                ChangesFrom::Beginning => v.push(0),
                // Invariant: `subscribe` replaces `now` before any event.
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
        v
    }
}

/// Each keyspace's position in a subscription cursor, in the order of
/// `names` (sorted), which must be the keyspaces it was taken for.
pub(super) fn decode_subscription(c: &[u8], names: &[String]) -> Result<Vec<ChangesFrom>, Error> {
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
    if !r.is_empty() {
        return Err(bad());
    }
    Ok(froms)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A subscription cursor names its keyspaces and their positions; a
    /// cursor for others, or a damaged one, is refused, never misread.
    #[test]
    fn a_subscription_cursor_is_checked() {
        let names = vec!["a".to_string(), "b".to_string()];
        let mut good = vec![SUBSCRIPTION_CURSOR, 0, 2];
        for (n, tail) in [("a", vec![0u8]), ("b", vec![2, 0, 0, 0, 0, 0, 0, 0, 7])] {
            good.extend_from_slice(&(n.len() as u16).to_be_bytes());
            good.extend_from_slice(n.as_bytes());
            good.extend_from_slice(&tail);
        }
        assert_eq!(
            decode_subscription(&good, &names).unwrap(),
            vec![ChangesFrom::Beginning, ChangesFrom::Timestamp(7)]
        );
        let other = vec!["a".to_string(), "c".to_string()];
        assert!(decode_subscription(&good, &other).is_err());
        assert!(decode_subscription(&good, &names[..1]).is_err());
        for cut in 0..good.len() {
            assert!(
                decode_subscription(&good[..cut], &names).is_err(),
                "cut at {cut}"
            );
        }
        let mut longer = good.clone();
        longer.push(0);
        assert!(decode_subscription(&longer, &names).is_err());
        // `now` (1) and unknown tags.
        for tag in [1u8, 4] {
            let mut bad = good.clone();
            bad[6] = tag;
            assert!(decode_subscription(&bad, &names).is_err());
        }
    }
}
