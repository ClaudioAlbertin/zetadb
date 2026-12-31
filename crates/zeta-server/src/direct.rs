//! Writes and transactions of one group that this node leads: most of them.
//! They need no task of their own. The connection hands one to the group's
//! thread, whose answer goes straight into the connection's queue. As soon as
//! there is more to do than that, a task takes over from there: storage cannot
//! take it yet, the group is about to begin or to get another leader, or no
//! answer came in time. So what to do then is written once, in
//! [`crate::order`].

use std::sync::Arc;
use std::time::Instant;

use zeta_core::{Error, TxnOutcome, layout};
use zeta_proto::{self as wire, pb, pb::request::Op};
use zeta_replica::intake::{self, Paced};
use zeta_replica::order::{Id, Message};

use crate::ctx::Ctx;
use crate::net::Asked;
use crate::order::{self, Before, Order, Waiting};
use crate::request::{self, Prepared, moved, prepare, respond};
use crate::trace::{self, Finished};
use crate::usage::{Usage, Used};

/// One that its group has, or is about to get.
pub(crate) struct InHand {
    asked: Asked,
    order: Order,
    id: Id,
    /// Who led its group before it was sent.
    by: (u64, u64),
    /// Whether it came as a transaction.
    txn: bool,
    used: Option<Used>,
}

/// What a task goes on with.
enum From {
    /// Send it, once its turn in the pacer has come.
    Later(Paced),
    /// It was sent, and there is news.
    Sent(Arc<Waiting>),
}

/// The group that has all of a write or transaction, if this node leads it.
fn led_here(ctx: &Ctx, req: &pb::Request) -> Option<u32> {
    let group = match req.op.as_ref()? {
        Op::Txn(t) => {
            let mut all = wire::txn_keyspaces(t).map(|k| ctx.locate(k));
            let first = all.next()??;
            all.all(|g| g == Some(first)).then_some(first)?
        }
        op @ (Op::Put(_)
        | Op::AddKeys(_)
        | Op::RemoveKeys(_)
        | Op::Delete(_)
        | Op::Increment(_)
        | Op::SetTtl(_)) => ctx.locate(wire::request_keyspace(op)?)?,
        _ => return None,
    };
    let plain = req.read.is_none() && req.timeout_ms > 0 && group != layout::META_GROUP;
    (plain && ctx.leads(group)).then_some(group)
}

/// Run it like this if that is possible. Otherwise it is given back, for a task
/// of its own.
pub(crate) fn start(asked: Asked, req: pb::Request) -> Option<(Asked, pb::Request)> {
    let Some(group) = led_here(asked.ctx(), &req) else {
        return Some((asked, req));
    };
    let mut asked = asked;
    match take(&mut asked, req, group) {
        Ok(Some(Taken {
            order,
            txn,
            used,
            wait,
        })) => {
            let ctx = asked.ctx().clone();
            let id = ctx.order.id(ctx.hlc.now());
            let by = ctx.led_by(group);
            let w = InHand {
                asked,
                order,
                id,
                by,
                txn,
                used,
            };
            match wait {
                Some(paced) => Box::new(w).go_on(From::Later(paced)),
                None => ctx.order.send_direct(&ctx, Box::new(w)),
            }
        }
        Ok(None) => asked.again(),
        Err(e) => {
            let done = Finished::of(asked.trace, asked.began, Instant::now(), []);
            asked.finish(Err(e), &done);
        }
    }
    None
}

/// Whether nothing happened and it is to run from the beginning: its shard moved,
/// or this node does not lead its group any more. That way knows where it goes.
fn anew(ctx: &Ctx, r: &Result<(TxnOutcome, u64), Error>) -> bool {
    match r {
        Ok((o, _)) => moved(ctx, o).is_some(),
        Err(Error::KeyspaceNotFound(k)) => ctx.locate(k).is_some(),
        Err(e) => matches!(e, Error::NotLeader { .. }),
    }
}

struct Taken {
    order: Order,
    txn: bool,
    used: Option<Used>,
    wait: Option<Paced>,
}

/// Prepare it, unless a shard has moved since [`led_here`] and it is not all in
/// `group` any more.
pub(crate) fn prepare_here(ctx: &Ctx, group: u32, op: Op) -> Result<Option<Prepared>, Error> {
    let p = prepare(ctx, group, op)?;
    Ok(p.is_all_in(group).then_some(p))
}

fn take(asked: &mut Asked, req: pb::Request, group: u32) -> Result<Option<Taken>, Error> {
    let ctx = asked.ctx().clone();
    let deadline = request::deadline(asked.began, &req);
    // Invariant: it was looked at in `led_here`.
    let op = req.op.expect("an operation");
    let used = Usage::sample(&op);
    let origin = request::origin_of(&ctx, &op, req.origin)?;
    let Some(p) = prepare_here(&ctx, group, op)? else {
        return Ok(None);
    };
    if let Some(over) = p.too_large(&ctx) {
        return Err(Error::LimitExceeded(over));
    }
    let (now, by) = (ctx.since_epoch(asked.began), ctx.since_epoch(deadline));
    let (held, wait) = intake::admit_after(&*ctx, now, group, p.bytes, by)?;
    asked.working.hold(held);
    Ok(Some(Taken {
        txn: p.txn,
        order: Order::new(p, origin, deadline, asked.began),
        used,
        wait,
    }))
}

impl InHand {
    pub(crate) fn id(&self) -> Id {
        self.id
    }

    pub(crate) fn order(&self) -> &Order {
        &self.order
    }

    /// Its group has decided, or refused it.
    pub(crate) fn answer(self: Box<Self>, m: Message) {
        let r = order::outcome(self.asked.ctx(), m);
        self.came_to(r);
    }

    /// Answer with this, or run it from the beginning if it has to be.
    pub(crate) fn came_to(self: Box<Self>, r: Result<(TxnOutcome, u64), Error>) {
        match anew(self.asked.ctx(), &r) {
            true => self.asked.again(),
            false => self.end(r),
        }
    }

    /// Answer with this.
    pub(crate) fn end(self: Box<Self>, r: Result<(TxnOutcome, u64), Error>) {
        let InHand {
            asked,
            order,
            txn,
            used,
            ..
        } = *self;
        let now = Instant::now();
        let r = r.and_then(|(o, ts)| respond(o, ts, txn));
        if let Some(used) = used
            && r.is_ok()
        {
            asked.ctx().usage.count(used);
        }
        let done = Finished::of(asked.trace, asked.began, now, order.stages(now));
        asked.ctx().metrics.record_stages(&done.spent);
        asked.finish(r, &done);
    }

    /// Give it to a task that heard this.
    pub(crate) fn told(self: Box<Self>, waiting: Arc<Waiting>) {
        self.go_on(From::Sent(waiting));
    }

    fn go_on(self: Box<Self>, from: From) {
        tokio::spawn(async move {
            let InHand {
                mut asked,
                mut order,
                id,
                by,
                txn,
                used,
            } = *self;
            let ctx = asked.ctx().clone();
            let (began, trace) = (asked.began, asked.trace);
            let run = Box::pin(async {
                let sent = match from {
                    From::Later(paced) => {
                        intake::turn(&*ctx, paced).await?;
                        order.start_now();
                        None
                    }
                    From::Sent(waiting) => Some(Before {
                        me: ctx.order.registered(id, waiting),
                        by: vec![by],
                    }),
                };
                let r = order.run(&ctx, None, sent).await;
                if anew(&ctx, &r) {
                    return asked.execute().await;
                }
                let (o, ts) = r?;
                let r = respond(o, ts, txn);
                if let Some(used) = used
                    && r.is_ok()
                {
                    ctx.usage.count(used);
                }
                r
            });
            let (r, done) = trace::follow_from(began, &ctx.metrics, trace, run).await;
            asked.finish(r, &done);
        });
    }
}
