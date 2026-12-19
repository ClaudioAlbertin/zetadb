//! A linearizability checker (SPEC R-VER-3), in the style of Wing and Gong
//! with Lowe's memoization, as Porcupine implements it.
//!
//! It is black-box: it sees only what clients saw. Each operation has the
//! time it was called, the time it returned, and its output; an operation
//! whose outcome the client never learned (a timeout, a lost connection)
//! has no return time and no output, and may have taken effect at any point
//! after its call, or never. The checker searches for one total order of
//! the operations that respects real time (an operation that returned
//! before another was called comes first) and in which a sequential model
//! gives every operation exactly the output its client saw.
//!
//! Because it needs nothing but client-side records, the same checker runs
//! on histories from the simulator and from real clusters.

use std::collections::HashSet;
use std::hash::Hash;

/// The sequential specification: what one operation does to a state.
pub trait Model {
    type State: Clone + Eq + Hash;
    type Input;
    type Output;

    /// Apply `input` to `state`. `output` is what the client saw, or `None`
    /// if it never learned. Returns the next state if the model allows that
    /// output, or `None` if it does not.
    fn step(
        &self,
        state: &Self::State,
        input: &Self::Input,
        output: Option<&Self::Output>,
    ) -> Option<Self::State>;

    /// Whether `input`, seen to give `output`, leaves every state as it
    /// found it: a read, or a write whose condition failed. Only such an
    /// operation is placed for good as soon as it can be. One that merely
    /// leaves the current state unchanged, such as a delete of an absent
    /// key, may change a later one, so it answers false (the default).
    fn read_only(&self, _input: &Self::Input, _output: Option<&Self::Output>) -> bool {
        false
    }
}

/// One operation of a history.
#[derive(Clone, Debug)]
pub struct Op<I, O> {
    pub call: u64,
    /// `None` if the client never learned the outcome.
    pub ret: Option<u64>,
    pub input: I,
    pub output: Option<O>,
}

/// The checker's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// A valid order exists.
    Linearizable,
    /// No order exists. `stuck` lists the operations, by position in the
    /// history, that no order could place next at the deepest point the
    /// search reached: a starting point for reading the failure.
    Violation { stuck: Vec<usize> },
    /// The search hit its step budget before deciding.
    Unknown,
}

#[derive(Clone, Copy)]
struct Event {
    op: usize,
    is_call: bool,
    prev: usize,
    next: usize,
}

/// One choice on the search path: the operation placed, the state before
/// it, and the alternatives at that point still to try.
struct Choice<S> {
    op: usize,
    before: S,
    cands: Vec<usize>,
    /// The next alternative to try on backtracking; past the end if the
    /// choice was forced (see [`check`]).
    next: usize,
}

/// Check `history` against `model`, starting from `init`, taking at most
/// `budget` search steps.
///
/// The search places one operation at a time. The candidates at each point
/// are the operations called before the earliest return still open. It
/// tries those with known outcomes first, as unknown ones can usually wait:
/// they stay candidates to the end, and are placed only when a known
/// operation cannot go next without one of them.
///
/// An operation that changes no state at all ([`Model::read_only`]) and
/// leaves this one valid is placed as soon as it can be, and that choice
/// is never undone: in any valid order it could move to this point, since
/// it changes nothing and every operation that must precede it is already
/// placed. A write that only happens to leave this state unchanged gets no
/// such shortcut: placed here for good, it could not come later, where it
/// would change the state. Without this, each such operation doubles the work of every
/// backtrack past it.
pub fn check<M: Model>(
    model: &M,
    init: M::State,
    history: &[Op<M::Input, M::Output>],
    budget: u64,
) -> Verdict {
    let n = history.len();
    for (i, op) in history.iter().enumerate() {
        if let Some(r) = op.ret {
            assert!(r >= op.call, "operation {i} returned before it was called");
        }
    }
    // Known operations: their call and return events, in time order; at
    // equal times calls first, so that an operation returning at the moment
    // another is called counts as concurrent with it (the safe reading).
    let mut order: Vec<(u64, bool, usize)> = Vec::new();
    for (i, op) in history.iter().enumerate() {
        if let Some(r) = op.ret {
            order.push((op.call, true, i));
            order.push((r, false, i));
        }
    }
    order.sort_by_key(|&(t, is_call, i)| (t, !is_call, i));
    // Unknown operations by call time.
    let mut unknown: Vec<usize> = (0..n).filter(|&i| history[i].ret.is_none()).collect();
    unknown.sort_by_key(|&i| (history[i].call, i));

    // A doubly linked list over the known events, with a head sentinel.
    let head = order.len();
    let mut ev: Vec<Event> = order
        .iter()
        .enumerate()
        .map(|(k, &(_, is_call, op))| Event {
            op,
            is_call,
            prev: if k == 0 { head } else { k - 1 },
            next: k + 1,
        })
        .collect();
    ev.push(Event {
        op: usize::MAX,
        is_call: false,
        prev: head.checked_sub(1).unwrap_or(head),
        next: if order.is_empty() { head } else { 0 },
    });
    let mut call_of = vec![usize::MAX; n];
    let mut ret_of = vec![usize::MAX; n];
    for (k, &(_, is_call, op)) in order.iter().enumerate() {
        if is_call {
            call_of[op] = k;
        } else {
            ret_of[op] = k;
        }
    }
    let known = n - unknown.len();

    let words = n.div_ceil(64);
    let mut done = vec![0u64; words];
    let is_done = |done: &[u64], i: usize| done[i / 64] & (1 << (i % 64)) != 0;
    let flip = |done: &mut [u64], i: usize| done[i / 64] ^= 1 << (i % 64);

    // The candidates at the current point: known calls before the first
    // open return, then unknown operations called before that return.
    let candidates = |ev: &[Event], done: &[u64]| -> Vec<usize> {
        let mut out = Vec::new();
        let mut k = ev[head].next;
        while k != head && ev[k].is_call {
            out.push(ev[k].op);
            k = ev[k].next;
        }
        let until = if k == head {
            u64::MAX
        } else {
            history[ev[k].op].ret.unwrap_or(u64::MAX)
        };
        for &u in &unknown {
            if history[u].call > until {
                break;
            }
            if !is_done(done, u) {
                out.push(u);
            }
        }
        out
    };

    let mut cache: HashSet<(Vec<u64>, M::State)> = HashSet::new();
    let mut path: Vec<Choice<M::State>> = Vec::new();
    let mut state = init;
    let mut placed_known = 0usize;
    let mut cands = candidates(&ev, &done);
    let mut next = 0usize;
    let mut steps = 0u64;
    let mut deepest: (usize, Vec<usize>) = (0, Vec::new());
    loop {
        if placed_known == known {
            return Verdict::Linearizable;
        }
        steps += 1;
        if steps > budget {
            return Verdict::Unknown;
        }
        if next < cands.len() {
            let i = cands[next];
            next += 1;
            let op = &history[i];
            let Some(after) = model.step(&state, &op.input, op.output.as_ref()) else {
                continue;
            };
            let forced = after == state && model.read_only(&op.input, op.output.as_ref());
            flip(&mut done, i);
            if !cache.insert((done.clone(), after.clone())) {
                flip(&mut done, i);
                continue;
            }
            if op.ret.is_some() {
                placed_known += 1;
                lift(&mut ev, call_of[i]);
                lift(&mut ev, ret_of[i]);
            }
            let before = std::mem::replace(&mut state, after);
            let rest = std::mem::replace(&mut cands, candidates(&ev, &done));
            path.push(Choice {
                op: i,
                before,
                cands: rest,
                next: if forced { usize::MAX } else { next },
            });
            next = 0;
        } else {
            // Nothing can go next here: undo the last choice.
            if path.len() >= deepest.0 {
                deepest = (path.len(), cands.clone());
            }
            let Some(c) = path.pop() else {
                return Verdict::Violation { stuck: deepest.1 };
            };
            state = c.before;
            flip(&mut done, c.op);
            if history[c.op].ret.is_some() {
                placed_known -= 1;
                unlift(&mut ev, ret_of[c.op]);
                unlift(&mut ev, call_of[c.op]);
            }
            cands = c.cands;
            next = c.next;
        }
    }
}

fn lift(ev: &mut [Event], k: usize) {
    let (p, nx) = (ev[k].prev, ev[k].next);
    ev[p].next = nx;
    ev[nx].prev = p;
}

fn unlift(ev: &mut [Event], k: usize) {
    let (p, nx) = (ev[k].prev, ev[k].next);
    ev[p].next = k;
    ev[nx].prev = k;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A register: write a value, or read one.
    struct Register;

    #[derive(Clone, Debug)]
    enum In {
        Write(u32),
        Read,
    }

    impl Model for Register {
        type State = u32;
        type Input = In;
        type Output = u32;
        fn step(&self, s: &u32, i: &In, o: Option<&u32>) -> Option<u32> {
            match i {
                In::Write(v) => Some(*v),
                In::Read => match o {
                    Some(o) if o != s => None,
                    _ => Some(*s),
                },
            }
        }
        fn read_only(&self, i: &In, _: Option<&u32>) -> bool {
            matches!(i, In::Read)
        }
    }

    /// A write that leaves the state as it is now may still have to come
    /// later, where it changes it: the checker once fixed it at the first
    /// point it fitted (found with deletes in the range simulator, seed
    /// 318).
    // spec: R-VER-3
    #[test]
    fn a_write_that_changes_nothing_yet_can_come_later() {
        let h = [
            Op {
                call: 1,
                ret: None,
                input: In::Write(7),
                output: None,
            },
            op(10, 20, In::Write(0), 0),
            op(11, 11, In::Read, 7),
            op(12, 30, In::Write(9), 0),
            op(21, 21, In::Read, 0),
        ];
        assert_eq!(check_reg(&h), Verdict::Linearizable);
    }

    fn op(call: u64, ret: u64, input: In, output: u32) -> Op<In, u32> {
        Op {
            call,
            ret: Some(ret),
            input,
            output: Some(output),
        }
    }

    fn check_reg(h: &[Op<In, u32>]) -> Verdict {
        check(&Register, 0, h, 1_000_000)
    }

    // spec: R-VER-3
    #[test]
    fn sequential_and_concurrent_histories_pass() {
        assert_eq!(check_reg(&[]), Verdict::Linearizable);
        let h = [
            op(0, 1, In::Write(1), 0),
            op(2, 3, In::Read, 1),
            // Concurrent with the write of 2: may see either value.
            op(4, 8, In::Write(2), 0),
            op(5, 6, In::Read, 1),
            op(7, 9, In::Read, 2),
        ];
        assert_eq!(check_reg(&h), Verdict::Linearizable);
    }

    /// A read that returns an older value after a newer write completed.
    // spec: R-VER-3, R-CONS-1
    #[test]
    fn a_stale_read_is_a_violation() {
        let h = [
            op(0, 1, In::Write(1), 0),
            op(2, 3, In::Write(2), 0),
            op(4, 5, In::Read, 1),
        ];
        assert!(matches!(check_reg(&h), Verdict::Violation { .. }));
    }

    /// Two reads concurrent with one write must not see it out of order:
    /// once one read has returned the new value, a later read may not
    /// return the old one.
    // spec: R-VER-3
    #[test]
    fn a_new_then_old_read_is_a_violation() {
        let h = [
            op(0, 10, In::Write(1), 0),
            op(1, 2, In::Read, 1),
            op(3, 4, In::Read, 0),
        ];
        assert!(matches!(check_reg(&h), Verdict::Violation { .. }));
    }

    /// A write whose outcome is unknown may have happened or not, and at
    /// any time after its call, but not before it.
    // spec: R-VER-3, R-API-5
    #[test]
    fn unknown_outcomes_may_or_may_not_happen() {
        let unknown = |call, v| Op {
            call,
            ret: None,
            input: In::Write(v),
            output: None,
        };
        // Never seen: fine.
        let h = [unknown(0, 7), op(1, 2, In::Read, 0)];
        assert_eq!(check_reg(&h), Verdict::Linearizable);
        // Seen late: fine.
        let h = [unknown(0, 7), op(1, 2, In::Read, 0), op(5, 6, In::Read, 7)];
        assert_eq!(check_reg(&h), Verdict::Linearizable);
        // Seen before it was called: a violation.
        let h = [op(0, 1, In::Read, 7), unknown(2, 7)];
        assert!(matches!(check_reg(&h), Verdict::Violation { .. }));
    }

    /// A write that is lost after it was acknowledged is a violation.
    // spec: R-VER-3, R-HA-1
    #[test]
    fn a_lost_write_is_a_violation() {
        let h = [op(0, 1, In::Write(5), 0), op(2, 3, In::Read, 0)];
        assert!(matches!(check_reg(&h), Verdict::Violation { .. }));
    }

    /// Many concurrent operations: the memoization keeps the search small.
    // spec: R-VER-3
    #[test]
    fn wide_concurrency_stays_cheap() {
        let mut h = Vec::new();
        for i in 0..2000u32 {
            let t = i as u64 * 10;
            h.push(op(t, t + 25, In::Write(i), 0));
            h.push(op(t + 1, t + 30, In::Read, i.saturating_sub(1)));
        }
        assert_eq!(check(&Register, 0, &h, 1_000_000), Verdict::Linearizable);
    }
}
