/* What the diagram tells: one request at a time, step by step. Nothing here is simulated. Each step is a function of
   its own progress, so that a reader can go back and forth; cluster-view.js draws what it describes. It follows
   ARCHITECTURE.md: change it when a request takes another way there.

   Each story has three levels of detail: `brief`, the big picture; `steps`, inside the sites; and `deeper`, steps that
   show the lowest level of the step that they belong to. */
(function (root) {
'use strict';

const NAMES = ['orders', 'users', 'events'], A = 0, B = 1, C = 2, ORDERS = 0, USERS = 1;
const PEOPLE = 'ana ben cleo dan eva finn gil hana ian jo kim lea mia noa oli pia quin rosa sam tom uma vera wim xia yara zoe'.split(' ');
const key = (g, i) => g === USERS ? PEOPLE[i] : g === ORDERS ? String(1000 + i * 37) : 'e' + (100 + i * 7);
const where = i => (i + .5) / PEOPLE.length;                                          // a key's place among those of its group
const tree = k => ([...k].reduce((a, c) => (a * 31 + c.charCodeAt(0)) % 1009, 1001) >> 3) % 4; // which of a group's four trees has it, by a hash
const MIA = 12, HANA = 7;

// ---- what every site has before a story begins ----
const IN_MEMORY = [[1, 4, 9, 14, 19, 22], [1, 3, 6, 9, 13, 17, 21], [2, 5, 8, 13, 17, 20, 24]];
const LOGGED = [[1, 'ben'], [0, '1148'], [2, 'e114'], [1, 'gil'], [0, '1518'], [2, 'e156'], [1, 'noa'], [1, 'jo'], [2, 'e191']];
function world() {
  return [A, B, C].map(s => {
    const n = [76, 37, 11], mem = Array.from({ length: 12 }, () => []);
    IN_MEMORY.forEach((l, g) => l.forEach(i => put(mem, g, i)));
    return {
      s, up: true, lead: [0, 1, 2].map(g => g === s ? 1 : 0), vote: [0, 0, 0], queue: [0, 0, 0], busy: [0, 0, 0], writer: 0, storage: [0, 0, 0], tasks: [0, 0, 0],
      mem, log: LOGGED.map(([g, k]) => ({ g, n: ++n[g], op: k, synced: 1, kept: true, p: 1 })), sync: 0,
      l0: [{ slot: 0, share: [9, 11, 8], id: 3 }, { slot: 1, share: [10, 8, 10], id: 8 }], l1: [0, 1, 2, 3].map(i => ({ a: i / 4, b: (i + 1) / 4 })),
      l2: Array.from({ length: 9 }, (_, i) => ({ a: i / 9, b: (i + 1) / 9 })), blobs: [.7, .9, .6, 1, .8, .75].map(size => ({ size, p: 1 })), merge: null
    };
  });
}
function put(mem, g, i, more) { const k = key(g, i), t = mem[g * 4 + tree(k)], row = Object.assign({ k, i, p: 1, hot: 0 }, more); t.push(row); t.sort((a, b) => a.i - b.i); return row; }
function log(w, g, n, op, p, synced) { if (p > 0) w.log.push({ g, n, op, synced, kept: true, p }); }

// ---- where the camera looks ----
const X = s => (s - 1) * 13;
const ALL = { at: [-1, 8.9, .5], w: 38.5, h: 19 }, TALK = { at: [-1, 10, -1.5], w: 38.5, h: 14 };
const DOOR = s => ({ at: [X(s), 11.3, -3.1], w: 13, h: 9 }), THREADS = s => ({ at: [X(s), 8.8, -2.3], w: 11.5, h: 6.6 });
const BESIDE = (s, y, z, h) => ({ at: [X(s) - 1.5, y, z], w: 13.4, h, pitch: .72 }); // the log lies beside the memtable
const DOWN = (s, y, z, h) => ({ at: [X(s), y, z], w: 11, h: h || 6.4, pitch: .72 }), CLOSE = (s, x, y, z, w) => ({ at: [X(s) + x, y, z], w, h: w * .56, pitch: .95 });

const STORIES = {
  write: { name: 'A write', steps: [
    { t: 'Straight to the right site', p: 'We store one record: users/mia. Your client already knows which site leads “users”, and has a connection open to it.', on: 'app B.net', cam: DOOR(B), dur: 3,
      draw: c => { c.fly(.1, .85, c.pod(2), c.client(B, 0), USERS, 'put users/mia'); c.W[B].tasks[0] = c.pr(0, .85, 1); } },
    { t: 'Into a thread’s queue', p: 'The connection’s task reads the request, and puts it into the queue of the thread that handles “users”. Two other writes already wait there.', on: 'B.net B.cpu', cam: THREADS(B), dur: 3.4,
      draw: c => { c.W[B].tasks[0] = 1 - c.pr(1, .5, .8); c.fly(.15, .7, c.client(B, 0), c.queue(B, USERS, 2), USERS, 'users/mia', { rise: .5 }); c.note(.72, 1, c.queue(B, USERS, 1), 'three wait'); } },
    { t: 'Three writes, one entry', p: 'The thread takes all that waits, puts it in order, and makes one log entry of it. Then it does two things at once: it gives the entry to the log writer, and sends it to the other sites.', on: 'B.net B.cpu B.log', cam: BESIDE(B, 8.2, -2, 9), dur: 4.6,
      draw: c => {
        c.fly(.42, .62, c.thread(B, USERS), c.writer(B), USERS, 'entry 42', { rise: .3 }); c.fly(.64, .8, c.writer(B), c.card(B), USERS, '', { rise: .3 });
        c.fly(.42, .7, c.thread(B, USERS), c.link(B, A), USERS, 'entry 42', { rise: .5 }); c.fly(.42, .7, c.thread(B, USERS), c.link(B, C), USERS, 'entry 42', { rise: .5 });
        c.note(.18, .42, c.thread(B, USERS), 'entry 42: 3 writes');
      } },
    { t: 'To disk, at all sites', p: 'Each site’s log writer adds the entry at the end of its log, and tells the disk to keep it. White means: not safe on disk yet.', on: 'A.net A.cpu A.log B.net B.cpu B.log C.net C.cpu C.log', cam: ALL, dur: 5,
      draw: c => { for (const s of [A, C]) { c.fly(0, .35, c.link(B, s), c.link(s, B), USERS, 'entry 42'); c.fly(.37, .5, c.link(s, B), c.writer(s), USERS, '', { rise: .3 }); c.fly(.5, .6, c.writer(s), c.card(s), USERS, '', { rise: .3 }); } c.note(.55, 1, c.card(B), 'on disk', 'good'); c.note(.85, 1, c.card(A), 'on disk', 'good'); } },
    { t: 'Two of three: decided', p: 'Site A reports that it has the entry. That makes two disks, a majority, so no single outage can undo the write. Nobody waits for site C, which is slower today.', on: 'A.net A.cpu A.log B.net B.cpu B.log C.log', cam: ALL, dur: 4.4,
      draw: c => { c.fly(.05, .45, c.link(A, B), c.link(B, A), USERS, 'on disk'); c.fly(.45, .6, c.link(B, A), c.thread(B, USERS), USERS, '', { rise: .3 }); c.note(.62, 1, c.thread(B, USERS), 'entry 42 is decided', 'good'); c.note(.9, 1, c.card(C), 'on disk', 'good'); } },
    { t: 'Into the memtable', p: 'Only now does the thread run the write: it puts the record into the sorted table in memory, where every read looks first.', on: 'B.cpu B.mem', cam: DOWN(B, 7.1, -1.1, 7), dur: 3.2,
      draw: c => { c.fly(.1, .65, c.thread(B, USERS), c.row(B, USERS, MIA), USERS, 'mia', { rise: .4 }); c.note(.7, 1, c.row(B, USERS, MIA), 'mia, in its place by key'); } },
    { t: 'Confirmed', p: 'The answer goes back over the same connection. It took one round trip between sites and one disk sync.', on: 'app B.net B.cpu', cam: DOOR(B), dur: 3.2,
      draw: c => { c.fly(.05, .35, c.thread(B, USERS), c.client(B, 0), USERS, '', { rise: .4 }); c.fly(.35, .95, c.client(B, 0), c.pod(2), USERS, 'confirmed'); } },
    { t: 'The copies follow', p: 'With its next message the leader says how far the log is decided. The other sites then run the same entry, in the same order, so all copies are equal.', on: 'A.net A.cpu A.mem B.net B.cpu B.mem C.net C.cpu C.mem', cam: { at: [-1, 8, -.3], w: 38.5, h: 15 }, dur: 4.4,
      draw: c => { for (const s of [A, C]) { c.fly(0, .4, c.link(B, s), c.link(s, B), USERS, 'decided up to 42'); c.fly(.45, .75, c.thread(s, USERS), c.row(s, USERS, MIA), USERS, '', { rise: .3 }); c.note(.78, 1, c.row(s, USERS, MIA), 'mia', 'good'); } } }
  ], state(c) {
    const W = c.W, b = W[B]; b.queue[USERS] = 2 + (c.pr(1, .7, .72) ? 1 : 0); if (c.pr(2, .15, .16)) b.queue[USERS] = 0;
    b.busy[USERS] = c.pulse(2, .1, .5) + c.pulse(4, .55, .8) + c.pulse(5, 0, .4);
    const synced = [c.pr(3, .8, .84), c.pr(3, .5, .54), c.pr(4, .85, .9)], came = [c.pr(3, .5, .56), c.pr(2, .7, .8), c.pr(3, .5, .56)];
    for (const s of [A, B, C]) { log(W[s], USERS, 42, '3 puts', came[s], synced[s]); W[s].writer = came[s] && !synced[s] ? 1 : 0; const p = s === B ? c.pr(5, .62, .72) : c.pr(7, .72, .8); if (p) put(W[s].mem, USERS, MIA, { p, hot: 1 }); }
  } },

  read: { name: 'A read', steps: [
    { t: 'To the leader', p: 'We ask for users/hana. The site that leads “users” has run every confirmed write, so it knows the latest value.', on: 'app B.net', cam: DOOR(B), dur: 2.8,
      draw: c => { c.fly(.1, .85, c.pod(2), c.client(B, 1), USERS, 'get users/hana'); } },
    { t: 'No queue, no questions', p: 'The other sites have promised not to elect another leader for now. While this lease runs, the site can answer alone. The read goes past the threads’ queues and runs by itself.', on: 'B.net B.cpu', cam: THREADS(B), dur: 3.4,
      draw: c => { c.fly(.1, .45, c.client(B, 1), c.up(c.thread(B, USERS), .7), USERS, 'still the leader?', { rise: .3 }); c.note(.5, 1, c.thread(B, USERS), 'lease valid', 'good'); } },
    { t: 'First, memory', p: 'The newest records are here. The key says which of the four trees to look in. It is sorted, so a few comparisons are enough: hana is not in it.', on: 'B.mem', cam: DOWN(B, 6.1, -.5, 5.6), dur: 3.2,
      draw: c => { c.fly(0, .4, c.up(c.thread(B, USERS), .3), c.up(c.trees(B, USERS, tree('hana')), .5), USERS, 'hana?', { rise: .1 }); c.frame(.4, 1, c.treeBox(B, USERS, tree('hana'))); c.note(.5, 1, c.up(c.trees(B, USERS, tree('hana')), .4), 'not here'); } },
    { t: 'Level 0: ask the filters', p: 'Each of these files may hold any key. But each has a small filter in memory that can say “certainly not here”. Both do, so neither is opened.', on: 'B.l0', cam: DOWN(B, 4.6, .8, 5.4), dur: 3.4,
      draw: c => { for (const i of [0, 1]) { const m = c.meta(B, 'l0', c.W[B].l0[i], 1); c.frame(.1 + i * .35, 1, m, 'hot'); c.note(.18 + i * .35, 1, c.top(m), 'not here'); } } },
    { t: 'Level 1: one file, one block', p: 'Here files don’t overlap: only one can hold hana. Its filter says “perhaps”. Its index, also in memory, names the one block of 4 KiB to read.', on: 'B.l1', cam: DOWN(B, 3.1, 1.7, 5), dur: 4.4,
      draw: c => { const f = c.W[B].l1[1]; c.frame(.05, 1, c.file(B, 'l1', f)); c.frame(.25, 1, c.meta(B, 'l1', f, 1), 'hot'); c.note(.28, .55, c.top(c.meta(B, 'l1', f, 1)), 'perhaps'); c.frame(.5, 1, c.meta(B, 'l1', f, 0), 'hot'); c.note(.55, .8, c.top(c.meta(B, 'l1', f, 0)), 'this block'); c.frame(.78, 1, c.block(B, 'l1', f, USERS, HANA), 'good'); } },
    { t: 'The record', p: 'The block holds its records in key order. This is the newest version of hana, as everything above was newer and didn’t have it. No deeper level has to be asked.', on: 'B.l1', cam: { at: [X(B) - .3, 2.6, 3.9], w: 9, h: 6, pitch: .9 }, dur: 3,
      draw: c => { const b = c.block(B, 'l1', c.W[B].l1[1], USERS, HANA); c.frame(0, 1, b, 'good'); c.open(.05, .4, b, [X(B) - .5, 2.2, 5.3], 'one block', b.rows, b.hi); } },
    { t: 'Answered', p: 'One look into memory, three filters, one block. If the block is in the cache already, no disk is involved at all.', on: 'app B.net', cam: DOOR(B), dur: 2.8,
      draw: c => { c.fly(.1, .85, c.client(B, 1), c.pod(2), USERS, 'hana = Bern'); } }
  ], state(c) { c.W[B].tasks[1] = c.k < 6 && (c.k > 0 || c.u > .85) ? 1 : 0; } },

  scan: { name: 'A scan', steps: [
    { t: 'To any site', p: 'A scan reads many records, here users/ana to users/eva. That is heavy, so clients spread scans over all sites. This one goes to site C, which only has a copy of “users”.', on: 'app C.net', cam: { at: [X(C) * .6, 11.3, -3.1], w: 20, h: 10 }, dur: 3,
      draw: c => { c.fly(.1, .85, c.pod(3), c.client(C, 0), USERS, 'scan users ana…eva'); } },
    { t: 'As of when?', p: 'A copy can be a moment behind. So the site asks the leader one small question: how far must I be? The answer is a time and a place in the log.', on: 'B.net B.cpu C.net C.cpu', cam: { at: [X(C) / 2, 9.4, -2.3], w: 25, h: 11 }, dur: 4.4,
      draw: c => { c.fly(.02, .42, c.link(C, B), c.link(B, C), USERS, 'as of when?'); c.note(.44, .56, c.thread(B, USERS), 'lease valid', 'good'); c.fly(.55, .95, c.link(B, C), c.link(C, B), USERS, 'now, up to entry 42'); } },
    { t: 'Catching up', p: 'Site C has run its log only up to entry 41. It waits until it has run 42 too. Now its copy has every write that was confirmed before the scan began.', on: 'C.cpu C.log C.mem', cam: BESIDE(C, 6.8, -1, 8.6), dur: 3.6,
      draw: c => { c.note(0, .4, c.card(C), 'not run yet'); c.fly(.4, .75, c.up(c.card(C), .2), c.row(C, USERS, 2), USERS, 'cleo', { rise: .5 }); c.note(.8, 1, c.row(C, USERS, 2), 'up to date', 'good'); } },
    { t: 'All layers at once', p: 'The records it wants lie in several layers, each in key order. The scan walks through all of them side by side, and takes the next key from whichever has it. If two have the same key, the upper one is newer.', on: 'C.mem C.l0 C.l1 C.l2', cam: { at: [X(C), 3.1, 3], w: 12, h: 14.4 }, dur: 7,
      draw: c => { c.sweep(.05, .9, C, USERS, 0, 5); c.list(.05, .9, [X(C) - .4, 0, 7.4], 'the answer', [['ana', 'level 2'], ['ben', 'memtable'], ['cleo', 'memtable'], ['dan', 'memtable'], ['eva', 'level 1']]); } },
    { t: 'Answered', p: 'The client has the same records that the leader would have sent. The leader only answered one small question.', on: 'app C.net', cam: { at: [X(C) * .6, 11.3, -3.1], w: 20, h: 10 }, dur: 2.8,
      draw: c => { c.fly(.1, .85, c.client(C, 0), c.pod(3), USERS, '5 records'); } }
  ], state(c) {
    for (const s of [A, B, C]) { log(c.W[s], USERS, 42, 'cleo', 1, 1); const p = s === C ? c.pr(2, .75, .85) : 1; if (p) put(c.W[s].mem, USERS, 2, { p, hot: c.k === 2 ? 1 : 0 }); }
  } },

  txn: { name: 'A transaction', steps: [
    { t: 'All or nothing', p: 'One transaction changes an order and a user. Both changes must happen, or neither. It goes to one site as a whole.', on: 'app B.net', cam: DOOR(B), dur: 3,
      draw: c => { c.fly(.1, .85, c.pod(2), c.client(B, 0), USERS, 'orders/1444 + users/mia'); } },
    { t: 'Each leader gets its part', p: '“orders” is led by site A and “users” by site B, so the transaction is cut in two. Nothing gets locked.', on: 'A.net A.cpu B.net B.cpu', cam: { at: [X(A) / 2, 9.4, -2.3], w: 25, h: 11 }, dur: 3.6,
      draw: c => { c.fly(.05, .4, c.client(B, 0), c.thread(B, USERS), USERS, 'users/mia', { rise: .4 }); c.fly(.05, .6, c.client(B, 0), c.link(A, B), ORDERS, 'orders/1444'); c.fly(.6, .85, c.link(A, B), c.thread(A, ORDERS), ORDERS, '', { rise: .3 }); } },
    { t: 'They agree on a time', p: 'Each leader offers a time from its clock and tells the other. The later one counts, for both. This is the transaction’s place among all others, at every site.', on: 'A.net A.cpu B.net B.cpu', cam: { at: [X(A) / 2, 9.4, -2.3], w: 25, h: 11 }, dur: 4.4,
      draw: c => { c.note(0, .2, c.thread(A, ORDERS), 'I offer 100'); c.note(0, .2, c.thread(B, USERS), 'I offer 104'); c.fly(.2, .65, c.link(A, B), c.link(B, A), ORDERS, '100'); c.fly(.2, .65, c.link(B, A), c.link(A, B), USERS, '104'); c.note(.7, 1, c.thread(A, ORDERS), 'place 104', 'good'); c.note(.7, 1, c.thread(B, USERS), 'place 104', 'good'); } },
    { t: 'Both parts are logged', p: 'Each leader logs its part with the place, like any write: it counts once two of three disks have it. Both do this at the same time.', on: 'A.net A.cpu A.log B.net B.cpu B.log C.net C.cpu C.log', cam: ALL, dur: 5,
      draw: c => { c.fly(.05, .4, c.link(A, B), c.link(B, A), ORDERS, 'log this'); c.fly(.05, .4, c.link(B, A), c.link(A, B), USERS, 'log this'); c.fly(.05, .4, c.link(B, C), c.link(C, B), USERS, 'log this'); c.fly(.05, .4, c.link(A, C), c.link(C, A), ORDERS, 'log this'); for (const s of [A, B, C]) c.note(.72, 1, c.card(s), 'both on disk', 'good'); } },
    { t: 'Can you do yours?', p: 'Each leader tries its part, without showing it to anyone, and tells the other. Two times yes: it happens. One no, and neither part does anything.', on: 'A.net A.cpu B.net B.cpu', cam: { at: [X(A) / 2, 9.4, -2.3], w: 25, h: 11 }, dur: 4,
      draw: c => { c.fly(.15, .65, c.link(A, B), c.link(B, A), ORDERS, 'yes'); c.fly(.15, .65, c.link(B, A), c.link(A, B), USERS, 'yes'); c.note(.7, 1, c.thread(A, ORDERS), 'both: yes', 'good'); c.note(.7, 1, c.thread(B, USERS), 'both: yes', 'good'); } },
    { t: 'Both take effect', p: 'Both changes appear at time 104. A read as of 103 sees neither, a read as of 104 sees both. Never one without the other.', on: 'A.cpu A.mem B.cpu B.mem', cam: { at: [X(A) / 2, 7.3, -1.1], w: 25, h: 11 }, dur: 3.4,
      draw: c => { c.fly(.1, .55, c.thread(A, ORDERS), c.row(A, ORDERS, 12), ORDERS, '1444', { rise: .3 }); c.fly(.1, .55, c.thread(B, USERS), c.row(B, USERS, MIA), USERS, 'mia', { rise: .3 }); c.note(.62, 1, c.row(A, ORDERS, 12), 'at 104', 'good'); c.note(.62, 1, c.row(B, USERS, MIA), 'at 104', 'good'); } },
    { t: 'Confirmed', p: 'Site A reports its part as done, and the client gets one answer for the whole transaction.', on: 'app A.net B.net', cam: { at: [X(A) / 2, 11, -2.9], w: 25, h: 11 }, dur: 3.4,
      draw: c => { c.fly(.05, .45, c.link(A, B), c.link(B, A), ORDERS, 'done'); c.fly(.5, .95, c.client(B, 0), c.pod(2), USERS, 'confirmed'); } }
  ], state(c) {
    const W = c.W; W[B].tasks[0] = c.k > 0 && c.k < 6 || c.k === 0 && c.u > .85 ? 1 : 0;
    for (const s of [A, B, C]) {
      const p = c.pr(3, .42, .48), y = c.pr(3, .66, .7); log(W[s], ORDERS, 79, '1444', p, y); log(W[s], USERS, 42, 'mia', p, y); W[s].writer = p && !y ? 1 : 0;
      if (s === C) continue; const g = s === A ? ORDERS : USERS, q = c.pr(5, .55, .65); W[s].busy[g] = c.pulse(2, 0, .2) + c.pulse(4, 0, .2); if (q) put(W[s].mem, g, MIA, { p: q, hot: 1 });
    }
  } },

  outage: { name: 'An outage', steps: [
    { t: 'A site goes dark', p: 'Site B is gone, and it led “users”. For a moment writes there reach nobody, so the client tries again. “orders” and “events” carry on, as their leaders are elsewhere.', on: 'app A.net A.cpu C.net C.cpu B.cpu', cam: ALL, dur: 4,
      draw: c => { c.fly(.15, .45, c.pod(2), c.client(B, 0), USERS, 'put users/mia', { fail: 'nobody there' }); c.fly(.3, .6, c.link(A, B), c.link(B, A), ORDERS, 'log this', { fail: 'no answer' }); c.note(.3, 1, c.thread(A, ORDERS), 'carries on'); c.note(.3, 1, c.thread(C, 2), 'carries on'); } },
    { t: 'Silence', p: 'A leader is heard from all the time. When that stops, the others wait a second or two: long enough that the old leader, if it still runs, knows that its lease is over.', on: 'A.net A.cpu C.net C.cpu', cam: TALK, dur: 3,
      draw: c => { c.note(.15, 1, c.thread(A, USERS), 'no word from B'); c.note(.35, 1, c.thread(C, USERS), 'no word from B'); } },
    { t: 'A vote', p: 'Site A asks to lead “users”. Site C agrees only if A’s log is at least as complete as its own. So whoever wins has every confirmed write.', on: 'A.net A.cpu A.log C.net C.cpu C.log', cam: TALK, dur: 4.4,
      draw: c => { c.fly(.05, .42, c.link(A, C), c.link(C, A), USERS, 'vote for me? I have up to 41', { vote: 1 }); c.fly(.05, .3, c.link(A, B), c.link(B, A), USERS, '', { vote: 1, fail: 'no answer' }); c.fly(.5, .87, c.link(C, A), c.link(A, C), USERS, 'yes', { vote: 1 }); c.note(.9, 1, c.thread(A, USERS), 'leads users', 'good'); } },
    { t: 'Writes go on', p: 'Site A leads “users” now. Two sites are still a majority, so a write needs both of their disks, and is as safe as before.', on: 'app A.net A.cpu A.log C.net C.cpu C.log', cam: ALL, dur: 5.4,
      draw: c => { c.fly(0, .25, c.pod(1), c.client(A, 0), USERS, 'put users/mia'); c.fly(.28, .5, c.link(A, C), c.link(C, A), USERS, 'entry 42'); c.fly(.28, .42, c.link(A, B), c.link(B, A), USERS, '', { fail: 'no answer' }); c.note(.6, .75, c.card(C), 'on disk', 'good'); c.fly(.6, .78, c.link(C, A), c.link(A, C), USERS, 'on disk'); c.fly(.8, 1, c.client(A, 0), c.pod(1), USERS, 'confirmed'); } },
    { t: 'Back again', p: 'Site B restarts. What was only in its memory is gone, but its log is not: it runs that again, and gets the entry it missed from the new leader.', on: 'A.net A.cpu A.log B.net B.cpu B.log B.mem', cam: { at: [X(A) / 2, 7.2, -.7], w: 27, h: 14 }, dur: 5,
      draw: c => { c.note(.05, .45, c.up(c.trees(B, USERS, 1), .4), 'running its log again'); c.fly(.45, .75, c.link(A, B), c.link(B, A), USERS, 'you missed entry 42'); c.note(.85, 1, c.card(B), 'on disk', 'good'); } },
    { t: 'As before', p: 'Once site B has everything, site A hands “users” back, so that all sites share the work again.', on: 'A.net A.cpu B.net B.cpu', cam: { at: [X(A) / 2, 9.4, -2.3], w: 25, h: 11 }, dur: 3.4,
      draw: c => { c.fly(.1, .6, c.link(A, B), c.link(B, A), USERS, 'lead “users” again', { vote: 1 }); c.note(.7, 1, c.thread(B, USERS), 'leads users', 'good'); } }
  ], state(c) {
    const W = c.W, b = W[B], up = c.k > 3, a = c.pr(2, .87, .95), back = c.pr(5, .62, .72), again = c.pr(4, .05, .45), y = c.pr(3, .5, .54), d = c.pr(3, .56, .6), e = c.pr(4, .76, .8), f = c.pr(4, .84, .86);
    b.up = up || c.k === 0 && c.u < .12; W[A].lead[USERS] = a * (1 - back); b.lead[USERS] = b.up && !up ? 1 : back; W[A].vote[USERS] = c.k === 2 && a < .5 ? 1 : 0;
    if (!b.up || up) for (const t of b.mem) t.forEach((r, i) => { r.p = up ? Math.max(0, Math.min(1, again * 6 - i)) : 0; });
    log(W[A], USERS, 42, 'mia', y, d); log(W[C], USERS, 42, 'mia', y, d); log(b, USERS, 42, 'mia', e, f); W[A].writer = W[C].writer = y && !d ? 1 : 0; b.writer = e && !f ? 1 : 0;
  } },

  node: { name: 'Threads and network', steps: [
    { t: 'One connection, many requests', p: 'A client keeps a single connection to each site. Every request has a number, so many can be under way at once, and answers may come back in any order: here 3 before 2.', on: 'app B.net', cam: DOOR(B), dur: 5.6,
      draw: c => { const P = c.pod(2), N = c.client(B, 0); c.fly(0, .3, P, N, USERS, '1 put'); c.fly(.12, .42, P, N, 0, '2 scan'); c.fly(.24, .54, P, N, 2, '3 get'); c.fly(.45, .7, N, P, USERS, '1 done', { back: 1 }); c.fly(.58, .83, N, P, 2, '3 done', { back: 1 }); c.fly(.75, 1, N, P, 0, '2 done', { back: 1 }); } },
    { t: 'Each group has its thread', p: 'Data is divided into groups. Each belongs to one thread, so its writes have one clear order. A thread has one queue, and may look after several groups. There is normally one per core, up to eight.', on: 'B.net B.cpu', cam: THREADS(B), dur: 5,
      draw: c => { for (const g of [0, 1, 2]) c.fly(.05 + g * .2, .35 + g * .2, c.client(B, g), c.queue(B, g, 0), g, 'write', { rise: .5 }); c.note(.8, 1, c.thread(B, 0), 'thread 1'); c.note(.8, 1, c.thread(B, 1), 'thread 2'); c.note(.8, 1, c.thread(B, 2), 'thread 3'); } },
    { t: 'Reads go past them', p: 'A read needs no place in the order. It runs next to the others, on a snapshot of the data, so reads hardly ever wait for writes, and writes never for reads.', on: 'B.net B.cpu B.mem', cam: DOWN(B, 8.2, -1.9, 8.8), dur: 4,
      draw: c => { [[0, 0], [1, 2], [2, 1]].forEach(([i, g], n) => { const T = c.up(c.trees(B, g, 1 + n), .3); c.fly(.05 + n * .18, .45 + n * .18, c.client(B, i), T, g, 'read', { rise: .9 }); }); } },
    { t: 'One writer for the disk', p: 'A disk sync takes a while. One thread writes the log for all groups: whatever arrives during one sync shares the next. More load means more writes per sync, not more syncs.', on: 'B.cpu B.log', cam: BESIDE(B, 7.2, -1.3, 8.4), dur: 6,
      draw: c => { [[.02, 0], [.3, 1], [.38, 2], [.46, 1]].forEach(([t, g]) => c.fly(t, t + .14, c.thread(B, g), c.writer(B), g, '', { rise: .3 })); c.fly(.16, .24, c.writer(B), c.card(B), 0, '', { rise: .3 }); if (c.u > .68) c.fly(.68, .8, c.writer(B), c.card(B), USERS, '', { rise: .3 }); c.note(.2, .66, c.writer(B), 'first sync: 1 entry'); c.note(.68, 1, c.writer(B), 'second sync: 3 entries'); } },
    { t: 'Links to the other sites', p: 'One more connection leads to every other site. All groups share it: log entries go out, “on disk” comes back, and leaders make themselves heard several times a second.', on: 'A.net B.net C.net', cam: TALK, dur: 5,
      draw: c => { c.fly(0, .4, c.link(B, A), c.link(A, B), USERS, 'log this'); c.fly(0, .4, c.link(B, C), c.link(C, B), USERS, 'log this'); c.fly(.2, .6, c.link(C, B), c.link(B, C), 2, 'log this'); c.fly(.45, .85, c.link(A, B), c.link(B, A), USERS, 'on disk', { back: 1 }); c.fly(.5, .9, c.link(C, B), c.link(B, C), USERS, 'on disk', { back: 1 }); c.fly(.6, 1, c.link(A, C), c.link(C, A), 0, 'still here'); } },
    { t: 'Work in the background', p: 'Three more threads write full memtables to files and merge files. Requests don’t do this work. If it falls behind, new writes are slowed down a little, long before anything is full.', on: 'B.cpu B.mem B.l0 B.l1', cam: { at: [X(B), 5.6, -.1], w: 12, h: 11.4 }, dur: 6,
      draw: c => { c.note(0, 1, c.store(B, 1), 'merges level 0 into 1'); c.note(0, .85, c.store(B, 0), 'waits for a full memtable'); } }
  ], state(c) {
    const b = c.W[B], q = g => c.k === 1 && c.u > .35 + g * .2 && c.u < .5 + g * .2 ? 1 : 0; b.queue = [q(0), q(1), q(2)]; for (const g of [0, 1, 2]) b.busy[g] = c.pulse(1, .48 + g * .2, .8 + g * .2);
    if (c.k === 3) { [[0, 79, '1444', .16, .66], [1, 42, 'mia', .44, .9], [2, 15, 'e184', .52, .9], [1, 43, 'eva', .6, .9]].forEach(([g, n, op, t, y]) => log(b, g, n, op, c.pr(3, t, t + .05), c.pr(3, y, y + .03))); b.writer = c.u > .16 && c.u < .92 ? 1 : 0; }
    if (c.k === 5) { b.l0.push({ slot: 2, share: [8, 9, 11], id: 12 }, { slot: 3, share: [9, 10, 9], id: 17 }); b.merge = { level: 0, inputs: b.l0.slice(), a: 0, b: 1, e: c.u, out: [0, 1, 2, 3, 4].map(i => ({ a: i / 5, b: (i + 1) / 5 })) }; b.storage[1] = 1; }
  } },

  data: { name: 'How data is stored', steps: [
    { t: 'The log: in order of arrival', p: 'A new record starts here. All groups share one log, so their entries lie mixed. Each has its group, its number in that group, and what to do. Good for writing, useless for finding a key.', on: 'B.log', cam: CLOSE(B, -5, 6.5, -1.1, 8.4), dur: 3.4,
      draw: c => { c.note(.45, 1, c.card(B), 'new: users, number 42, put mia'); } },
    { t: 'The memtable: in order of keys', p: 'The same record, now in memory, as soon as two sites have it on disk. Each group has four sorted trees, so that several cores can write at once. A hash of the key picks the tree. Older versions stay for a while, for reads that began earlier.', on: 'B.mem', cam: CLOSE(B, -.2, 6.5, -.8, 8.2), dur: 3.4,
      draw: c => { c.fly(.05, .4, c.up(c.row(B, USERS, MIA), 1.4), c.row(B, USERS, MIA), USERS, 'mia', { rise: 0 }); c.frame(.5, 1, c.treeBox(B, USERS, tree('mia'))); c.note(.55, 1, c.row(B, USERS, MIA), 'one tree of four'); } },
    { t: 'Full: written to a file', p: 'A full memtable never changes again. All its trees are merged into one sorted file in level 0, its large values go to a blob file, and a new, empty memtable takes over. The log no longer needs those entries, unless another site still does.', on: 'B.mem B.l0 B.blob', cam: { at: [X(B) - 1.5, 5.2, .5], w: 14, h: 8.6 }, dur: 4.4,
      draw: c => { c.note(0, .3, c.up(c.trees(B, USERS, 1), .5), 'full'); c.note(.85, 1, c.top(c.file(B, 'l0', { slot: 3, a: 0, b: 1 })), 'a new file', 'good'); c.note(.85, 1, c.blob(B, 6), 'large values', 'good'); } },
    { t: 'Inside a file', p: 'Records lie in blocks of 4 KiB, in key order. The index has the first key of each block. The filter has ten bits per key, and tells whether a key can be in the file at all. Both stay in memory.', on: 'B.l0', cam: { at: [X(B), 3.8, 2.6], w: 10, h: 7, pitch: .9 }, dur: 4,
      draw: c => { const f = c.W[B].l0[3], b = c.block(B, 'l0', f, USERS, MIA); c.frame(.35, 1, c.meta(B, 'l0', f, 0), 'hot'); c.note(.35, 1, c.top(c.meta(B, 'l0', f, 0)), 'index'); c.frame(.6, 1, c.meta(B, 'l0', f, 1), 'hot'); c.note(.6, 1, c.up(c.top(c.meta(B, 'l0', f, 1)), .5), 'filter'); c.frame(0, 1, b, 'good'); c.open(.02, .3, b, [X(B) - .9, 3.6, 4.7], 'one block', b.rows, b.hi); } },
    { t: 'Large values live apart', p: 'Values of 512 bytes or more lie in blob files, beside the levels. The record keeps only a pointer: which file, where, and how long. As it moves down the levels, the value stays where it is.', on: 'B.l0 B.l1 B.l2 B.blob', cam: { at: [X(B) - 1.5, 3.2, 1.9], w: 14, h: 8.6 }, dur: 4,
      draw: c => { const f = c.W[B].l0[3], b = c.block(B, 'l0', f, USERS, 13); c.frame(0, 1, b, 'good'); c.note(.02, .4, c.top(b), 'noa: a pointer'); c.fly(.15, .7, c.top(b), c.blob(B, 6), USERS, '', { rise: .4 }); c.note(.72, 1, c.blob(B, 6), 'noa’s photo, 80 KB'); } },
    { t: 'Level 0 is merged into level 1', p: 'Files in level 0 all overlap, so a read may have to ask each of them. Once there are enough, they are merged with level 1: one pass through all keys, from left to right. Versions that nobody can read any more are left out.', on: 'B.l0 B.l1', cam: DOWN(B, 3.9, 1.2, 7), dur: 6,
      draw: c => { c.note(.9, 1, c.top(c.file(B, 'l1', { a: .4, b: .6 })), 'each key is in one file only', 'good'); } },
    { t: 'And on to level 2', p: 'Level 1 has a size limit. What is too much is pushed down, one file at a time, into a level many times larger. Most data ends up here. So below level 0, a read asks at most one file per level.', on: 'B.l1 B.l2', cam: DOWN(B, 2.3, 2.5, 7), dur: 5.4,
      draw: c => { c.note(0, .2, c.top(c.file(B, 'l1', { a: .4, b: .6 })), 'this one goes down'); } }
  ], state(c) {
    const b = c.W[B], n = c.k === 0 ? c.pr(0, .1, .4) : 1; b.l0.push({ slot: 2, share: [8, 9, 11], id: 17 }); log(b, USERS, 42, 'mia', n, c.pr(0, .75, .8)); b.writer = 0;
    const m = c.pr(1, .4, .5); if (m && c.k < 3) put(b.mem, USERS, MIA, { p: m, hot: c.k === 1 ? 1 : 0 });
    const e = c.pr(2, .25, .85), file = { slot: 3, share: [9, 12, 10], id: 12, grow: e };
    if (c.k > 1) { if (c.k > 2 || c.u > .25) { b.fall = c.k === 2 ? { mem: b.mem, e, slot: 3 } : null; b.mem = b.mem.map(() => []); b.storage[0] = c.k === 2 && e < 1 ? 1 : 0; for (const x of b.log) x.kept = c.k === 2 && e < 1; } b.l0.push(file); if (e > .5) b.blobs.push({ size: .9, p: Math.min(1, e * 2 - 1) }); }
    const out = [0, 1, 2, 3, 4].map(i => ({ a: i / 5, b: (i + 1) / 5 }));
    if (c.k === 5) b.merge = { level: 0, inputs: b.l0.slice(), a: 0, b: 1, e: c.pr(5, .1, .85), out };
    if (c.k > 5) { b.l0 = []; b.l1 = out; const under = b.l2.filter(x => x.b > .4 + 1e-6 && x.a < .6 - 1e-6), a = under[0].a, z = under[under.length - 1].b, k = under.length + 1; b.merge = { level: 1, inputs: [out[2]], a, b: z, e: c.pr(6, .2, .95), out: Array.from({ length: k }, (_, i) => ({ a: a + (z - a) * i / k, b: a + (z - a) * (i + 1) / k })) }; }
  } }
};

// ---- the big picture: every site is closed, and only what matters to a user happens -------------------------------------
// `of` is the step that shows the same moment from the inside. Sites are in the state of that step, or of the step `like`.
const FAR = { at: [0, 4.2, 0], w: 36, h: 15 };
const BRIEF = {
  write: [
    { t: 'You write a record', p: 'Your data is at three sites. For each part of it one site leads, and takes its writes. “users” is led by site B.', on: 'app B', dur: 2.6, draw: c => { c.fly(.1, .85, c.pod(2), c.front(B, USERS), USERS, 'put users/mia'); } },
    { t: 'The others get it at once', p: 'While site B saves the record on its own disk, it already sends it to the other two.', of: 2, on: 'A B C', dur: 3.4, draw: c => { for (const s of [A, C]) c.fly(.05, .6, c.front(B, USERS), c.front(s, USERS), USERS, 'save this'); c.note(.4, 1, c.front(B, USERS), 'saved', 'good'); c.note(.75, 1, c.front(A, USERS), 'saved', 'good'); } },
    { t: 'Saved twice: confirmed', p: 'As soon as two of three sites have it on disk, you get your answer. From then on, no single outage can lose it. Nobody waits for the slowest site.', of: 4, on: 'app A B C', dur: 4, draw: c => { c.fly(0, .4, c.front(A, USERS), c.front(B, USERS), USERS, 'saved'); c.fly(.45, .9, c.front(B, USERS), c.pod(2), USERS, 'confirmed'); c.note(.75, 1, c.front(C, USERS), 'saved', 'good'); } }],
  read: [
    { t: 'You ask the leader', p: 'All writes to “users” go through site B, so it always knows the latest value.', on: 'app B', dur: 2.6, draw: c => { c.fly(.1, .85, c.pod(2), c.front(B, USERS), USERS, 'get users/hana'); } },
    { t: 'It answers alone', p: 'It has no need to ask the other sites. A read takes one trip to one site, and never returns old data.', of: 3, on: 'app B', dur: 2.6, draw: c => { c.fly(.1, .85, c.front(B, USERS), c.pod(2), USERS, 'hana = Bern'); } }],
  scan: [
    { t: 'Large reads go anywhere', p: 'A scan reads many records. Any site can do it, so the work is spread over all of them. This one goes to site C.', on: 'app C', dur: 2.8, draw: c => { c.fly(.1, .85, c.pod(3), c.front(C, USERS), USERS, 'scan users ana…eva'); } },
    { t: 'One small question', p: 'Site C asks the leader how recent its copy has to be, and waits until it is.', of: 1, on: 'B C', dur: 4, draw: c => { c.fly(.02, .42, c.front(C, USERS), c.front(B, USERS), USERS, 'as of when?'); c.fly(.5, .9, c.front(B, USERS), c.front(C, USERS), USERS, 'up to now'); } },
    { t: 'Nothing is missing', p: 'The answer has every write that was confirmed before you asked, though it comes from a copy.', of: 4, on: 'app C', dur: 2.8, draw: c => { c.fly(.1, .85, c.front(C, USERS), c.pod(3), USERS, '5 records'); } }],
  txn: [
    { t: 'Two changes, one request', p: 'An order and a user have to change together, but different sites lead them.', on: 'app B', dur: 2.6, draw: c => { c.fly(.1, .85, c.pod(2), c.front(B, USERS), USERS, 'orders/1444 + users/mia'); } },
    { t: 'They agree on one moment', p: 'The two leaders settle on the time at which both changes happen. Nothing is locked, so nothing gets stuck.', of: 2, on: 'A B', dur: 4, draw: c => { c.fly(.05, .45, c.front(B, USERS), c.front(A, ORDERS), USERS, 'at 104?'); c.fly(.5, .9, c.front(A, ORDERS), c.front(B, USERS), ORDERS, 'at 104'); } },
    { t: 'Both are saved twice', p: 'Each change is stored at two sites or more, just like a single write.', of: 3, on: 'A B C', dur: 3.4, draw: c => { c.fly(.05, .5, c.front(A, ORDERS), c.front(C, ORDERS), ORDERS, 'save this'); c.fly(.05, .5, c.front(B, USERS), c.front(A, USERS), USERS, 'save this'); c.note(.6, 1, c.front(C, ORDERS), 'saved', 'good'); c.note(.6, 1, c.front(A, USERS), 'saved', 'good'); } },
    { t: 'Both or neither', p: 'You get one answer. Nobody ever sees one change without the other.', of: 6, on: 'app B', dur: 2.6, draw: c => { c.fly(.1, .85, c.front(B, USERS), c.pod(2), USERS, 'confirmed'); } }],
  outage: [
    { t: 'A site goes dark', p: 'Site B is gone, and it led “users”. Writes there have to wait a moment, and your client keeps trying. No confirmed one is lost: each is at one of the other two sites, or at both.', on: 'app A B C', dur: 3, draw: c => { c.fly(.2, .65, c.pod(2), c.front(B, USERS), USERS, 'put users/mia', { fail: 'nobody there' }); } },
    { t: 'The others choose a new leader', p: 'After a second or two of silence, they vote. Nobody has to be woken up.', of: 1, like: 2, on: 'A C', dur: 3.8, draw: c => { c.fly(.05, .42, c.front(A, USERS), c.front(C, USERS), USERS, 'shall I lead “users”?', { vote: 1 }); c.fly(.5, .87, c.front(C, USERS), c.front(A, USERS), USERS, 'yes', { vote: 1 }); c.note(.9, 1, c.front(A, USERS), 'leads now', 'good'); } },
    { t: 'Your application goes on', p: 'Writes go to the new leader, and are still saved at two sites before they are confirmed.', of: 3, on: 'app A C', dur: 4.4, draw: c => { c.fly(0, .3, c.pod(1), c.front(A, USERS), USERS, 'put users/mia'); c.fly(.32, .6, c.front(A, USERS), c.front(C, USERS), USERS, 'save this'); c.fly(.7, 1, c.front(A, USERS), c.pod(1), USERS, 'confirmed'); } },
    { t: 'It heals by itself', p: 'When site B comes back, it gets what it missed, and then leads its part again.', of: 4, like: 5, on: 'A B C', dur: 3.8, draw: c => { c.fly(.1, .55, c.front(A, USERS), c.front(B, USERS), USERS, 'what you missed'); c.note(.75, 1, c.front(B, USERS), 'leads again', 'good'); } }],
  node: [
    { t: 'One program at each site', p: 'Every site runs the same single program. There is nothing else to install, and no special site.', on: 'B', cam: { at: [0, 2.4, 0], w: 15, h: 9 }, dur: 1.4, draw: () => {} },
    { t: 'At the top: who does the work', p: 'Connections bring requests in. A few threads put writes in order, and write them to disk. Others tidy up in the background.', of: 0, e: 1, on: 'B.net B.cpu', cam: { at: [0, 9, -2.7], w: 13, h: 7.4 }, dur: 1.6, draw: () => {} },
    { t: 'Below: where data is', p: 'New data is in two places at once: in a log on disk, to be safe, and in memory, to be found. When the memory is full, it moves down into files, level by level.', of: 5, e: 1, on: 'B.mem B.log B.l0 B.l1 B.l2 B.blob', cam: { at: [-1.4, 3.9, 1], w: 14.5, h: 11.6 }, dur: 1.6, draw: () => {} }],
  data: [
    { t: 'First written down', p: 'A new record goes to the end of a log on disk, so that it can’t get lost, and into memory, where it is found quickly.', e: 1, on: 'B.mem B.log', cam: { at: [X(B) - 1.5, 6.3, -.8], w: 13.6, h: 7 }, dur: 2, draw: () => {} },
    { t: 'Then into a file', p: 'When memory is full, everything in it is written to a file, in order of the keys, and large values to a second one.', of: 2, e: 1, on: 'B.mem B.l0 B.blob', cam: { at: [X(B) - 1.5, 5.2, .5], w: 14, h: 8.6 }, dur: 4, draw: () => {} },
    { t: 'Tidied up in the background', p: 'Files are merged into fewer, larger ones. So a read only has to look into a few places, however much data there is.', of: 5, e: 1, on: 'B.l0 B.l1 B.l2', cam: { at: [X(B), 3.1, 1.9], w: 12, h: 8 }, dur: 5, draw: () => {} }]
};

// ---- under the hood: what the bytes look like, added to the step of the same number -----------------------------------------
const OVER = { net: [10, -4.1], cpu: [8.3, -2.3], mem: [6.5, -.4], log: [6.5, -1.15], l0: [4.6, .85], l1: [3, 2], l2: [1.4, 3.1], blob: [3.6, 1.9] };
const deep = (s, layer, t, p, draw) => { const [y, z] = OVER[layer], x = X(s) - (layer === 'log' || layer === 'blob' ? 3.4 : 0); return { t, p, on: 'ABC'[s] + '.' + layer, cam: { at: [x, y + .7, z + .9], w: 11, h: 6.4, pitch: .8 }, dur: 1.6, draw: c => draw(c, [x, y + 1.2, z + 1.5]) }; };
const TIME = s => deep(s, 'cpu', 'A time for every write', 'Before it logs a write, the leader gives it a time: milliseconds, then a counter whose last bits are the group’s number. So no two writes share one, and all sites run the writes to a record in this order.', (c, p) => c.strip(p, 'a time, 64 bits', [['milliseconds', '1798657490553'], ['counter', '00017'], ['group', 'users']], 2));
const RECORD = (s, what) => deep(s, 'log', 'One log record', 'It says what to do, not what comes out: every site runs the same operations in the same order, and gets the same result. The checksum exposes a record that a crash left half written.', (c, p) => c.strip(p, 'a record of the log', [['length', '212'], ['checksum', '9C41E07B'], ['kind', 'entries'], ['group', 'users'], ['entry', '42'], ['term', '3'], ['what to do', what]], 6));
const SYNC = (s, ...e) => deep(s, 'log', 'One sync for many', 'The writer adds up to 256 jobs to the file, then asks the disk once to keep them all. The file has zeros up to 1 MiB ahead, so a sync need not record a new file size as well.', (c, p) => c.strip(p, 'the end of the file', [...e.map(x => ['record', x]), ['zeros', '00 00 00 00 00 00']], 2));
const ROW = s => deep(s, 'mem', 'One row in memory', 'The first 16 bytes of a key lie in the tree as a number, so most comparisons end there. Each version has its time. A reader takes the newest one up to its own time, so writers never disturb it.', (c, p) => c.strip(p, 'an entry of the tree', [['first 16 bytes', 'users/mia'], ['time', '204'], ['value', 'Bern'], ['older version', '171: Basel']], 0));
const BLOOM = s => deep(s, 'l0', 'Seven bits decide', 'A filter has ten bits per key. A hash of the key picks seven, all in the same 64 bytes, so one look into memory is enough. All seven would have to be 1. One is 0: the key is not in this file. The filter may say “perhaps” in vain, but never “no”.', (c, p) => c.bits(p, 'part of a filter, and the seven bits of hana', '1011010011010110100101101101001101', [2, 5, 11, 16, 22, 27, 33], 16));
const INDEX = (s, layer, file, i, first, next) => deep(s, layer, 'Finding the block', `The index has the first key of each block, side by side in memory. One of them begins with ${first}, and the next with ${next}. So ${PEOPLE[i]} can only be in the first of these two.`, (c, p) => { const x = c.index(layer, c.W[s][layer][file], USERS, i); c.table(p, 'index of the file', x.rows, x.hi); });
const BLOCK = (s, l) => deep(s, l, 'Inside a block', 'A block is used as it lies on disk, without unpacking. What all its keys begin with is stored once. The heads, the four bytes that follow, lead the search to the right key. A checksum exposes damaged data.', (c, p) => c.strip(p, 'one block, 4 KiB', [['heads', '4 B each'], ['ends', '2 B each'], ['lengths', '2 B each'], ['times', 'small'], ['shared', 'users/'], ['keys, values', 'hana Bern ...'], ['checksum', '4 B']], 0));
const DEEP = {
  write: { 0: [deep(B, 'net', 'On the wire', 'A frame is a tag, a length and a message in Protocol Buffers. The answer carries the same request number. If it gets lost, the client sends the write again with the same session number, and the site knows that it has already run it.', (c, p) => c.strip(p, 'one frame', [['tag', '0A'], ['length', '58'], ['request', '7'], ['what', 'put'], ['key', 'users/mia'], ['value', 'Bern'], ['session', '3F, 19']], 6))],
    1: [TIME(B)], 2: [RECORD(B, '3 puts')], 3: [SYNC(B, 'users 41', 'events 14', 'users 42')],
    4: [deep(B, 'cpu', 'How a majority is counted', 'The leader notes how far each disk is. Put in order, the middle number is on at least two disks. Everything up to there is decided. A new leader counts only entries of its own term, as older ones could still be replaced.', (c, p) => c.table(p, 'on disk up to entry', [['site A', '42'], ['site B', '42'], ['site C', '41']], 1))], 5: [ROW(B)] },
  read: { 1: [deep(B, 'cpu', 'The gate for reads', 'The thread publishes these numbers, and reads compare them without asking it. After reading, they look at the lease once more. Should it have run out, the result is dropped, and the leader first makes sure that it still leads.', (c, p) => c.table(p, 'published for users', [['lease', 'still runs'], ['decided', 'up to 42'], ['run', 'up to 42']], 0))],
    2: [deep(B, 'mem', 'Not even a look into the tree', 'The memtable has a small filter too, with two bits for each key. If one of them is 0, the key is not here, and the read needs neither the tree nor its lock.', (c, p) => c.bits(p, 'part of the filter, and the two bits of hana', '0010110100110010', [4, 9], 9, '0: not in memory'))], 3: [BLOOM(B)], 4: [INDEX(B, 'l1', 1, HANA, 'gil', 'ian')], 5: [BLOCK(B, 'l1')] },
  scan: { 1: [deep(C, 'cpu', 'What “now” means', 'The leader takes a time from its clock, just as if it were to read by itself, and adds the last entry it has run. Once site C has run that entry too, and no transaction before that time is open, its copy is complete as of then.', (c, p) => c.table(p, "the leader's answer", [['as of', '105'], ['needs entry', '42']], 0))],
    3: [deep(C, 'l0', 'One cursor for each source', 'Each file in level 0 has its own, a deeper level needs only one. A cursor stands on its next key. The smallest of these keys is next, and only its cursor moves on. Files are read ahead, one block at first and then twice as many each time, up to 256 KiB.', (c, p) => c.table(p, 'next key', [['memtable', 'dan'], ['level 0', 'gil'], ['level 1', 'eva'], ['level 2', 'finn']], 0))] },
  txn: { 2: [TIME(B)], 3: [deep(B, 'cpu', 'A line for every record', 'Transactions on the same record wait in line, in the order of their times. Others don’t wait at all. This takes the place of locks: as every site goes by the same times, two transactions can never wait for each other.', (c, p) => c.table(p, 'in line for users/mia', [['103', 'done'], ['104', 'this one'], ['107', 'waits']], 1))],
    4: [deep(B, 'cpu', 'When someone doesn’t answer', 'Nothing depends on a single message. All of this can be repeated, and does no harm if it arrives twice. A leader that takes over finds the parts in its log, and finishes them.', (c, p) => c.table(p, 'without an answer', [['after 100 ms', 'ask the other leader'], ['after 500 ms', 'send parts again']], 0))] },
  outage: { 1: [deep(A, 'cpu', 'How long is too long?', 'Time is counted in ticks. Each site picks its waiting time at random, so that usually just one asks for votes. The old leader’s lease always ends before the shortest wait does, so there are never two that answer reads.', (c, p) => c.table(p, 'waiting for the leader', [['one tick', '100 ms'], ['wait', '10 to 20 ticks']], 1))],
    2: [deep(A, 'cpu', 'First a trial vote', 'Before it starts an election, a site asks whether it could win one. So a site that was merely cut off for a while can’t disturb a leader that works.', (c, p) => c.table(p, 'last entry in the log', [['site A', 'term 3, entry 41'], ['site C', 'term 3, entry 41']], 0))],
    4: [deep(B, 'log', 'And after a long outage?', 'The log isn’t kept forever. If the entries that a site missed are gone, the leader sends it the data as it is now, in chunks of about 1 MiB. After that, the log goes on.', (c, p) => c.table(p, 'what a site gets', [['short outage', 'log entries'], ['long outage', 'all data']], 0))] },
  node: { 0: [deep(B, 'net', 'Everything has a limit', 'A site with too much to do says so at once, instead of getting slower and slower, or running out of memory. Your application is told, sometimes with how long to wait, and can try again.', (c, p) => c.table(p, 'at most, unless set otherwise', [['connections', '4,096'], ['waiting requests', '16,384']], 1))],
    1: [deep(B, 'cpu', 'One round of a thread', 'A thread goes round and round. The more there is to do, the more it does per round, so each write costs less.', (c, p) => c.table(p, 'in each round', [['1', 'take all that waits'], ['2', 'make log entries'], ['3', 'run what is decided'], ['4', 'send and answer']], 0))], 3: [SYNC(B, 'users 42', 'events 15', 'users 43')],
    4: [deep(B, 'net', 'A message between sites', 'Messages for all groups share the link, so each names its group. It also carries the sender’s clock: from then on, the receiver only gives out later times.', (c, p) => c.strip(p, 'one frame', [['tag', '0A'], ['length', '241'], ['group', 'users'], ['clock', '204'], ['message', 'log entry 42']], 3))],
    5: [deep(B, 'cpu', 'Who does what', 'Only one merge runs at a time, so a thread is always free when a memtable is full. Files are synced every 8 MiB, so that the log never waits behind one large write.', (c, p) => c.table(p, 'storage threads', [['storage 1', 'free'], ['storage 2', 'merges files'], ['storage 3', 'free']], 1))] },
  data: { 0: [RECORD(B, 'put mia')], 1: [ROW(B)], 3: [INDEX(B, 'l0', 3, MIA, 'mia', 'rosa'), BLOCK(B, 'l0'), BLOOM(B)],
    4: [deep(B, 'blob', 'The pointer', 'It takes 24 bytes. The checksum is that of the value, so damage in the blob file is noticed as well. Once half of a blob file is no longer needed, the values that are still in use move to a new one.', (c, p) => c.strip(p, 'what stays in the record', [['kind', 'blob'], ['file', '6'], ['position', '81920'], ['length', '80112'], ['checksum', '5D20A9F1']], 1))],
    5: [deep(B, 'l1', 'What a merge keeps', 'Reads may look back 30 seconds. So a merge keeps the versions of that time, and the one that was valid when it began. All older ones go.', (c, p) => c.table(p, 'versions of users/mia', [['204', '2 s old: stays'], ['171', '40 s old: stays'], ['90', '3 h old: goes']], 0))],
    6: [deep(B, 'l2', 'Which files count', 'One small file, the manifest, lists all others. A merge first writes its new files, and then the new list, in one step. After a crash either the old files count or the new ones, never a mix.', (c, p) => c.table(p, 'manifest', [['level 1', '4 files'], ['level 2', '10 files'], ['blobs', '7 files']], 0))] }
};
for (const v of Object.keys(STORIES)) { STORIES[v].brief = BRIEF[v].map(s => Object.assign({ of: 0, e: 0, cam: FAR }, s)); STORIES[v].steps.forEach((s, i) => { s.deeper = (DEEP[v] || {})[i] || []; }); }

root.ZetaStories = { STORIES, NAMES, PEOPLE, world, where, key, tree, IN_MEMORY };
})(typeof self !== 'undefined' ? self : this);
