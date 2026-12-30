/* A small model of a Zeta cluster, for the picture on the website. It draws nothing and touches no page:
   cluster-view.js shows it. It follows ARCHITECTURE.md: three sites, three groups with a leader each, one Raft log
   and one storage engine per site. Everything random comes from one seed and all time is its own, so a seed always
   gives the same run.

   Left out: the meta group, membership, conditions, pacing, snapshots between sites. Times are chosen to be watched:
   steps that take a millisecond take about a second here, and an election, really a second or two, takes a few more. */
(function (root) {
'use strict';

const SITES = 3, GROUPS = 3, CELLS = 6;
const T = {
  client: .8, peer: .75, local: .05, handle: .3, batch: .2, fsync: .45, heartbeat: .9, lease: 3,
  electMin: 3.3, electMax: 4.6, resend: 7, resendLong: 14, again: 1.4, // an election has to take longer than a heartbeat and its answer
  get: 1.5, scan: 2.2, flush: 2.6, merge: 3.6, push: 2.6
};
const MEMTABLE = 26, L0_RUNS = 4, L1_RUNS = 4, L2_RUNS = 12, BLOBS = 8;

function random(seed) { // mulberry32
  let a = seed >>> 0;
  return () => { a = a + 0x6D2B79F5 | 0; let t = Math.imul(a ^ a >>> 15, 1 | a); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; };
}

class Replica {
  constructor(site, g) {
    this.site = site; this.g = g; this.term = 1; this.vote = -1; this.role = 'follower'; this.lead = -1;
    this.log = []; this.base = 0; this.baseTerm = 0;   // the entries before `base` are flushed at every site
    this.durable = 0; this.checked = 0;                // on this disk; known to be as the leader has it
    this.commit = 0; this.applied = 0; this.flushed = 0;
    this.seen = new Map();                             // operation -> the memtable that holds its effect
    this.waiting = new Map(); this.flushedWaiting = new Map(); // parts of transactions, logged but not decided
    this.heard = -9; this.electAt = 0; this.votes = null;
    this.next = []; this.match = []; this.acked = []; this.txs = new Map(); this.batch = []; this.batching = false; this.ledSince = 0; this.handing = 0;
  }
  get last() { return this.base + this.log.length; }
  entry(i) { return this.log[i - this.base - 1]; }
  termAt(i) { return i === this.base ? this.baseTerm : i > this.base && i <= this.last ? this.entry(i).term : -1; }
}

const newTrees = () => Array.from({ length: GROUPS * 4 }, () => new Uint8Array(CELLS));

class Site {
  constructor(i) {
    this.i = i; this.up = true; this.epoch = 0; this.groups = Array.from({ length: GROUPS }, (_, g) => new Replica(i, g));
    this.wal = []; this.lsn = 0; this.synced = 0; this.released = 0; this.queue = []; this.sync = null;
    this.gen = 1; this.mem = newTrees(); this.memCount = 0; this.frozen = [];
    this.l0 = []; this.l1 = []; this.l2 = []; this.blobs = []; this.merge = null; this.cursor = 0;
    this.reads = []; this.coord = new Map();
  }
}

class Cluster {
  constructor(seed) {
    this.seed = seed; this.rand = random(seed); this.now = 0; this.heap = []; this.seq = 0;
    this.sites = Array.from({ length: SITES }, (_, i) => new Site(i));
    this.msgs = []; this.ops = new Map(); this.nextOp = 1; this.nextFile = 1; this.turn = 0;
    this.confirmed = []; this.stats = { writes: 0, reads: 0, scans: 0, txns: 0 };
    this.rates = { put: 0, get: 0, scan: 0, txn: 0 }; this.listener = null; this.route = [0, 1, 2];
    for (const s of this.sites) for (const r of s.groups) this.timer(r);
    for (let g = 0; g < GROUPS; g++) this.elected(this.sites[g].groups[g]);
    this.tick();
  }

  // ---- time -------------------------------------------------------------------------------------------------------
  at(delay, fn, site) { // what a site was about to do is gone if it crashes meanwhile
    const epoch = site ? site.epoch : 0, e = { t: this.now + delay, n: this.seq++, fn: site ? () => { if (site.up && site.epoch === epoch) fn(); } : fn };
    const h = this.heap; let i = h.length; h.push(e);
    while (i && before(e, h[i - 1 >> 1])) { h[i] = h[i - 1 >> 1]; i = i - 1 >> 1; }
    h[i] = e;
  }
  pop() {
    const h = this.heap, top = h[0], e = h.pop(); if (!h.length) return top;
    let i = 0;
    for (;;) { let c = 2 * i + 1; if (c >= h.length) break; if (c + 1 < h.length && before(h[c + 1], h[c])) c++; if (!before(h[c], e)) break; h[i] = h[c]; i = c; }
    h[i] = e; return top;
  }
  advance(dt) {
    const end = this.now + dt;
    while (this.heap.length && this.heap[0].t <= end) { const e = this.pop(); this.now = e.t; e.fn(); }
    this.now = end;
  }
  emit(type, data) { if (this.listener) this.listener(type, data); }
  step(op, i) { if (op && op.follow && !(op.step >= i)) { op.step = i; this.emit('step', { op, i }); } }
  vary(x) { return x * (.88 + .24 * this.rand()); }

  // ---- network ---------------------------------------------------------------------------------------------------
  // A place is a site's number, or -1 - n for the nth instance of the application.
  send(from, to, kind, g, data, op) {
    const local = from === to, t = this.vary(local ? T.local : from < 0 || to < 0 ? T.client : T.peer);
    const m = { id: this.seq, from, to, kind, g, op, data, t0: this.now, t1: this.now + t, size: data && data.entries ? data.entries.length : 0 };
    const n = op && op.tried; if (!local) this.msgs.push(m);
    this.at(t, () => {
      if (!local) this.msgs.splice(this.msgs.indexOf(m), 1);
      if (to < 0) return this.answered(m);
      const s = this.sites[to];
      if (!s.up) { if (!local) this.emit('lost', m); if (from < 0) this.at(T.again, () => { if (!op.done && op.tried === n) this.try(op); }); return; } // the client tries again
      if (!local) this.emit('arrive', m);
      this['on_' + kind](s, s.groups[g], m, data);
    });
  }
  leader(g) { let best = null; for (const s of this.sites) { const r = s.groups[g]; if (s.up && r.role === 'leader' && (!best || r.term > best.term)) best = r; } return best; }
  toLeader(from, g, kind, data, op) { const l = this.leader(g); if (l) this.send(from, l.site, kind, g, data, op); }

  // ---- Raft: elections --------------------------------------------------------------------------------------------
  timer(r) { r.electAt = this.now + T.electMin + (T.electMax - T.electMin) * this.rand(); }
  tick() {
    for (const s of this.sites) if (s.up) for (const r of s.groups) {
      if (r.role === 'leader') this.leading(r); else if (this.now >= r.electAt) this.campaign(r, true);
    }
    this.at(.2, () => this.tick());
  }
  leading(r) {
    const s = this.sites[r.site];
    if (this.now - this.quorumAck(r) > T.electMin && this.now - r.ledSince > T.electMin) return this.follow(r, r.term, -1); // hears no majority
    if (this.now - r.beat >= T.heartbeat) this.append(r);
    if (r.handing && this.now - r.handing > 2.5) r.handing = 0;
    const home = r.g % SITES; // each group has a site it prefers to be led from
    if (home !== r.site && !r.handing && !r.batch.length && this.now - r.ledSince > 4 && this.sites[home].up && r.match[home] === r.last && this.now - r.acked[home] < T.heartbeat * 2) {
      r.handing = this.now; this.send(r.site, home, 'handover', r.g, { term: r.term });
    }
    for (const w of r.waiting.values()) if (this.now - w.asked > 3) { w.asked = this.now; this.toLeader(s.i, other(w.op, r.g), 'yes', { place: w.place, ask: true }, w.op); }
  }
  campaign(r, pre) { // `pre` only asks whether a real election could be won, so that a site that comes back disturbs nobody
    this.timer(r);
    if (!pre) { r.term++; r.vote = r.site; r.role = 'candidate'; r.lead = -1; } else r.role = 'candidate';
    r.votes = new Set([r.site]); r.pre = pre;
    this.emit('campaign', { site: r.site, g: r.g });
    for (let to = 0; to < SITES; to++) if (to !== r.site) this.send(r.site, to, 'vote', r.g, { term: r.term + (pre ? 1 : 0), pre, force: r.forced, last: r.last, lastTerm: r.termAt(r.last) });
  }
  on_vote(s, r, m, d) {
    const led = r.role === 'leader' || this.now - r.heard < T.electMin - .1;
    if (led && !d.force) return this.send(s.i, m.from, 'voted', r.g, { term: r.term, pre: d.pre, yes: false });
    if (!d.pre && d.term > r.term) this.follow(r, d.term, -1);
    const mine = r.termAt(r.last), fresh = d.lastTerm > mine || d.lastTerm === mine && d.last >= r.last;
    if (d.pre && r.role === 'candidate' && r.pre && m.from > r.site && r.last === d.last && mine === d.lastTerm) return this.send(s.i, m.from, 'voted', r.g, { term: r.term, pre: true, yes: false }); // two that ask at once: the lower number goes first, as a vote takes long here
    const yes = fresh && (d.pre ? d.term > r.term : d.term === r.term && (r.vote < 0 || r.vote === m.from));
    if (yes && !d.pre) { r.vote = m.from; this.timer(r); }
    this.send(s.i, m.from, 'voted', r.g, { term: d.pre && yes ? d.term : r.term, pre: d.pre, yes });
  }
  on_voted(s, r, m, d) {
    if (!d.yes && d.term > r.term) return this.follow(r, d.term, -1);
    if (r.role !== 'candidate' || d.pre !== r.pre || !d.yes || d.term !== r.term + (r.pre ? 1 : 0)) return;
    r.votes.add(m.from);
    if (r.votes.size * 2 > SITES) { if (r.pre) this.campaign(r, false); else this.elected(r); }
  }
  on_handover(s, r, m, d) { if (d.term !== r.term || r.role === 'leader') return; r.forced = true; this.campaign(r, false); r.forced = false; }
  follow(r, term, lead) {
    if (term > r.term) { r.term = term; r.vote = -1; r.checked = 0; }
    if (r.role === 'leader') { r.txs.clear(); r.batch = []; r.handing = 0; r.checked = 0; }
    if (r.role !== 'follower') this.timer(r);
    r.role = 'follower'; r.lead = lead;
  }
  elected(r) {
    r.role = 'leader'; r.lead = r.site; r.ledSince = this.now; r.handing = 0; r.batch = []; r.txs.clear();
    r.next = Array(SITES).fill(r.last + 1); r.match = Array(SITES).fill(0); r.acked = Array(SITES).fill(-9);
    this.propose(r, [{ type: 'begin' }]);
    this.emit('elected', { site: r.site, g: r.g });
  }

  // ---- Raft: the log ----------------------------------------------------------------------------------------------
  propose(r, entries) {
    for (const e of entries) { e.term = r.term; r.log.push(e); this.write(r, r.last, e); }
    this.append(r);
  }
  append(r) {
    r.beat = this.now;
    for (let to = 0; to < SITES; to++) if (to !== r.site) {
      const prev = r.next[to] - 1, entries = r.log.slice(prev - r.base);
      const op = (entries.find(e => e.op && e.op.follow) || {}).op;
      this.send(r.site, to, 'append', r.g, { term: r.term, prev, prevTerm: r.termAt(prev), entries, commit: r.commit, sent: this.now }, op);
      r.next[to] = r.last + 1;
    }
  }
  on_append(s, r, m, d) {
    if (d.term < r.term) return this.send(s.i, m.from, 'ack', r.g, { term: r.term, no: 0 });
    this.follow(r, d.term, m.from); r.heard = this.now; this.timer(r);
    if (r.termAt(d.prev) !== d.prevTerm) return this.send(s.i, m.from, 'ack', r.g, { term: r.term, no: r.commit + 1, sent: d.sent }); // up to what is decided all logs are equal
    d.entries.forEach((e, k) => {
      const i = d.prev + k + 1; if (r.termAt(i) === e.term) return;
      if (i <= r.last) { r.log.length = i - r.base - 1; r.durable = Math.min(r.durable, i - 1); }
      r.log.push(e); this.write(r, i, e);
    });
    r.checked = Math.max(r.checked, d.prev + d.entries.length);
    r.commit = Math.max(r.commit, Math.min(d.commit, r.checked));
    this.send(s.i, m.from, 'ack', r.g, { term: r.term, match: Math.min(r.durable, r.checked), sent: d.sent }, null);
    this.apply(r);
  }
  on_ack(s, r, m, d) {
    if (d.term > r.term) return this.follow(r, d.term, -1);
    if (r.role !== 'leader' || d.term !== r.term) return;
    if (d.sent !== undefined) r.acked[m.from] = Math.max(r.acked[m.from], d.sent);
    if (d.no) { const again = d.no < r.next[m.from]; r.next[m.from] = d.no; if (again && this.now - (r.fixed || -9) > .3) { r.fixed = this.now; this.append(r); } return; }
    if (d.match > r.match[m.from]) { r.match[m.from] = d.match; this.advanceCommit(r); }
  }
  quorumAck(r) { const a = r.acked.map((t, i) => i === r.site ? this.now : t).sort((x, y) => y - x); return a[SITES >> 1]; }
  // The lease: no other replica can have been elected, and all that earlier leaders confirmed is applied.
  leased(r) { return r.role === 'leader' && !r.handing && this.now < this.quorumAck(r) + T.lease && r.termAt(r.commit) === r.term && r.applied === r.commit; }
  advanceCommit(r) {
    r.match[r.site] = r.durable;
    const on = r.match.slice().sort((x, y) => y - x)[SITES >> 1]; // the newest entry on a majority's disks
    if (on <= r.commit || r.termAt(on) !== r.term) return;
    for (let i = r.commit + 1; i <= on; i++) { const op = r.entry(i).op; this.emit('commit', { site: r.site, g: r.g, op }); if (r.entry(i).type === 'put') this.step(op, 2); }
    r.commit = on; this.apply(r); this.append(r);
  }

  // One log for all of a site's groups, and one sync at a time for all that waits.
  write(r, index, e) {
    const s = this.sites[r.site], rec = { lsn: ++s.lsn, g: r.g, type: e.type, synced: false, t: this.now, index, term: e.term, op: e.op };
    s.wal.push(rec); s.queue.push(rec); this.emit('log', { site: s.i, rec });
    if (!s.sync) this.fsync(s);
  }
  fsync(s) {
    const jobs = s.queue; s.queue = []; const t = this.vary(T.fsync) + .15; s.sync = { t0: this.now, t1: this.now + t };
    this.at(t, () => {
      s.sync = null; s.synced = jobs[jobs.length - 1].lsn; const touched = new Set();
      for (const j of jobs) { j.synced = true; j.syncedAt = this.now; const r = s.groups[j.g]; if (r.termAt(j.index) === j.term) { r.durable = Math.max(r.durable, j.index); touched.add(r); } }
      this.emit('synced', { site: s.i, jobs });
      for (const r of touched) {
        if (r.role === 'leader') this.advanceCommit(r);
        else if (r.lead >= 0) this.send(s.i, r.lead, 'ack', r.g, { term: r.term, match: Math.min(r.durable, r.checked) }, (jobs.find(j => j.g === r.g && j.op && j.op.follow) || {}).op);
      }
      if (s.queue.length) this.fsync(s);
      this.flushNext(s);
    }, s);
  }

  // ---- running what is committed ----------------------------------------------------------------------------------
  apply(r) {
    const s = this.sites[r.site];
    while (r.applied < r.commit) {
      const e = r.entry(++r.applied), op = e.op;
      if (e.type === 'put') {
        this.run(s, r, op);
        if (r.role === 'leader') this.reply(s, r, op); else this.step(op, op.ran === SITES ? 4 : 0);
      } else if (e.type === 'part' && !r.seen.has(op.id)) {
        r.waiting.set(op.id, { op, place: e.place, asked: this.now });
        if (r.role === 'leader') { this.toLeader(s.i, other(op, r.g), 'yes', { place: e.place }, op); const x = r.txs.get(op.id); if (x && x.yes) this.decide(s, r, op); }
      } else if (e.type === 'outcome') this.runPart(s, r, op);
    }
  }
  run(s, r, op) { // into the memtable, once
    if (r.seen.has(op.id)) return;
    r.seen.set(op.id, s.gen); op.ran = (op.ran || 0) + 1;
    const k = op.g === r.g ? op.key : op.key2, h = Math.floor(k * 7919) % 4, cell = Math.floor(k * CELLS);
    s.mem[r.g * 4 + h][cell]++; s.memCount++;
    this.emit('run', { site: s.i, g: r.g, tree: h, cell, op });
    if (s.memCount >= MEMTABLE && s.frozen.length < 2) this.freeze(s);
  }
  runPart(s, r, op) { if (r.waiting.delete(op.id)) this.run(s, r, op); }
  reply(s, r, op) { this.at(T.handle, () => { this.step(op, 3); this.send(s.i, op.app, 'ok', r.g, null, op); }, s); }

  // ---- transactions across groups: an agreed place instead of locks -------------------------------------------------
  on_put(s, r, m) {
    const op = m.op; if (r.role !== 'leader') return this.send(s.i, m.from, 'redirect', r.g, null, op);
    if (r.seen.has(op.id)) return this.reply(s, r, op);
    this.gather(s, r, { type: 'put', op });
  }
  gather(s, r, e) { // group commit: what comes at about the same time shares one round
    if (r.batch.some(b => b.op === e.op && b.type === e.type) || e.op && r.log.some(b => b.op === e.op && b.type === e.type)) return;
    r.batch.push(e); if (r.batching) return; r.batching = true;
    this.at(T.handle + T.batch, () => {
      r.batching = false; if (r.role !== 'leader') { r.batch = []; return; }
      if (r.handing) { const held = r.batch; r.batch = []; for (const b of held) this.at(.5, () => { if (r.role === 'leader') this.gather(s, r, b); }, s); return; }
      const b = r.batch; r.batch = []; if (!b.length) return; this.propose(r, b); for (const x of b) if (x.type === 'put') this.step(x.op, 1); else if (x.type === 'part') this.step(x.op, 2);
    }, s);
  }
  on_txn(s, r, m) {
    const op = m.op; if (r.role !== 'leader') return this.send(s.i, m.from, 'redirect', r.g, null, op);
    op.coord = s.i; s.coord.set(op.id, new Set()); this.step(op, 1);
    this.at(T.handle, () => { for (const g of [op.g, op.g2]) this.toLeader(s.i, g, 'part', null, op); }, s);
  }
  tx(r, op) { let x = r.txs.get(op.id); if (!x) r.txs.set(op.id, x = { op }); return x; }
  on_part(s, r, m) {
    const op = m.op; if (r.role !== 'leader') return;
    if (r.seen.has(op.id)) return this.send(s.i, op.coord, 'answer', r.g, null, op);
    if (r.waiting.has(op.id)) return;
    const x = this.tx(r, op); if (!x.mine) x.mine = this.time(r);
    this.toLeader(s.i, other(op, r.g), 'reserved', { t: x.mine }, op); this.place(s, r, x);
  }
  on_reserved(s, r, m, d) { if (r.role !== 'leader' || r.seen.has(m.op.id) || r.waiting.has(m.op.id)) return; const x = this.tx(r, m.op); x.theirs = d.t; this.place(s, r, x); }
  time(r) { r.clock = Math.max((r.clock || 0) + 1, Math.floor(this.now * 100)); return r.clock * 8 + r.g; }
  place(s, r, x) {
    if (x.place || !x.mine || !x.theirs) return;
    x.place = Math.max(x.mine, x.theirs); this.emit('place', { site: s.i, g: r.g, op: x.op, place: x.place });
    this.gather(s, r, { type: 'part', op: x.op, place: x.place });
  }
  on_yes(s, r, m, d) {
    const op = m.op; if (r.role !== 'leader') return;
    if (r.seen.has(op.id)) { if (d.ask) this.toLeader(s.i, m.from >= 0 ? other(op, r.g) : r.g, 'yes', { place: d.place }, op); return; }
    const x = this.tx(r, op); x.yes = true;
    if (r.waiting.has(op.id)) this.decide(s, r, op);
    else if (!x.place) { x.place = d.place; this.gather(s, r, { type: 'part', op, place: d.place }); } // a new leader that had not heard of it
  }
  decide(s, r, op) {
    this.step(op, 3); this.runPart(s, r, op); r.txs.delete(op.id);
    this.gather(s, r, { type: 'outcome', op }); // the followers learn it from the log
    this.at(T.handle, () => this.send(s.i, op.coord, 'answer', r.g, null, op), s);
  }
  on_answer(s, r, m) {
    const got = s.coord.get(m.op.id); if (!got) return; got.add(m.g);
    if (got.size === 2) { s.coord.delete(m.op.id); this.at(.15, () => { this.step(m.op, 4); this.send(s.i, m.op.app, 'ok', m.op.g, null, m.op); }, s); }
  }

  // ---- reads ------------------------------------------------------------------------------------------------------
  on_get(s, r, m) {
    const op = m.op; if (r.role !== 'leader') return this.send(s.i, m.from, 'redirect', r.g, null, op);
    this.whenLeased(s, r, () => {
      this.step(op, 1); const deep = [s.memCount * .05, s.l0.length, s.l1.length * 1.2, s.l2.length], total = deep.reduce((a, b) => a + b, 0); let x = this.rand() * total, found = 0;
      while (found < 3 && x > deep[found]) x -= deep[found++];
      this.step(op, 2); this.look(s, r, op, 'get', T.get * (.45 + .185 * found), found, 1);
    });
  }
  whenLeased(s, r, fn, tries) { // and once nothing that it may have to show is undecided
    this.at(tries ? .15 : T.handle + .25, () => { if (r.role !== 'leader') return; if (this.leased(r) && !r.waiting.size) fn(); else if ((tries || 0) < 40) this.whenLeased(s, r, fn, (tries || 0) + 1); }, s);
  }
  look(s, r, op, kind, t, found, pages) {
    const read = { kind, g: r.g, key: op.key, t0: this.now, t1: this.now + t, found, op }; s.reads.push(read); this.emit('read', { site: s.i, read });
    this.at(t, () => { s.reads.splice(s.reads.indexOf(read), 1); this.step(op, kind === 'get' ? 3 : 4); for (let p = 0; p < pages; p++) this.at(p * .28, () => this.send(s.i, op.app, 'ok', r.g, null, op), s); }, s);
  }
  // Any site serves a strong scan: it asks the leader as of when, and catches up to there (R-HA-7).
  on_scan(s, r, m) {
    const op = m.op;
    if (r.role === 'leader') return this.whenLeased(s, r, () => this.scan(s, r, op));
    op.point = null; op.at = s.i; this.at(T.handle, () => { this.step(op, 1); this.toLeader(s.i, r.g, 'point', null, op); }, s);
  }
  on_point(s, r, m) { this.whenLeased(s, r, () => { this.step(m.op, 2); this.send(s.i, m.from, 'pointed', r.g, { index: r.applied, place: this.time(r) }, m.op); }); }
  on_pointed(s, r, m, d) {
    const from = this.now, op = m.op;
    const wait = () => {
      let open = false; for (const w of r.waiting.values()) open = open || w.place <= d.place;
      if (r.applied >= d.index && !open) return this.scan(s, r, op);
      if (this.now - from > 3) return this.toLeader(s.i, r.g, 'scan', null, op); // too far behind: the leader does it
      this.at(.08, wait, s);
    };
    wait();
  }
  scan(s, r, op) { if (op.done || op.scanning === s.i && s.reads.some(x => x.op === op)) return; op.scanning = s.i; this.emit('scan', { site: s.i, replica: r, op }); this.step(op, 3); this.look(s, r, op, 'scan', T.scan, 3, 3); }

  // ---- the application ----------------------------------------------------------------------------------------------
  request(kind, o) {
    const g = o && o.g !== undefined ? o.g : Math.floor(this.rand() * GROUPS), op = Object.assign({ id: this.nextOp++, kind, g, key: this.rand(), app: -1 - Math.floor(this.rand() * 5), t0: this.now, done: false }, o);
    if (kind === 'txn') { if (op.g2 === undefined) op.g2 = (g + 1 + Math.floor(this.rand() * 2)) % GROUPS; op.key2 = this.rand(); }
    this.ops.set(op.id, op); this.try(op); return op;
  }
  try(op) {
    if (op.done) return;
    let to = -1;
    if (op.kind === 'scan') { for (let i = 0; i < SITES && to < 0; i++) { const s = op.site !== undefined && !op.tried ? op.site : this.turn++ % SITES; if (this.sites[s].up) to = s; } }
    else { const l = this.leader(op.g); if (l) to = this.route[op.g] = l.site; else if (!this.sites[this.route[op.g]].up) to = this.route[op.g]; } // without a new leader it goes where the old one was
    if (to < 0) return this.at(.4, () => this.try(op));
    op.tried = (op.tried || 0) + 1; const n = op.tried; this.step(op, 0);
    this.send(op.app, to, op.kind, op.g, null, op);
    this.at(op.kind === 'txn' || op.kind === 'scan' ? T.resendLong : T.resend, () => { if (!op.done && op.tried === n) this.try(op); });
  }
  answered(m) {
    const op = m.op; if (op.done) return;
    if (m.kind === 'redirect') return this.at(.2, () => this.try(op));
    op.done = true; op.doneAt = this.now; this.ops.delete(op.id);
    if (op.kind === 'put' || op.kind === 'txn') { this.confirmed.push(op); this.stats.writes++; if (this.confirmed.length > 400) this.confirmed.shift(); }
    if (op.kind === 'txn') this.stats.txns++; else if (op.kind === 'get') this.stats.reads++; else if (op.kind === 'scan') this.stats.scans++;
    this.emit('done', op);
  }
  load(rates) { // operations a second, of each kind
    this.rates = Object.assign({ put: 0, get: 0, scan: 0, txn: 0 }, rates); const run = this.loadRun = (this.loadRun || 0) + 1;
    for (const kind of Object.keys(this.rates)) { const next = () => { if (run !== this.loadRun || !this.rates[kind]) return; this.at(-Math.log(1 - this.rand()) / this.rates[kind], () => { if (run !== this.loadRun) return; if (this.ops.size < 40) this.request(kind); next(); }); }; next(); }
  }

  // ---- storage ------------------------------------------------------------------------------------------------------
  freeze(s) {
    s.frozen.push({ gen: s.gen, trees: s.mem, lsn: s.lsn, index: s.groups.map(r => r.applied), waiting: s.groups.map(r => new Map(r.waiting)), t0: this.now, start: 0 });
    s.gen++; s.mem = newTrees(); s.memCount = 0; this.emit('freeze', { site: s.i }); this.flushNext(s);
  }
  flushNext(s) { // not before the log has all that the memtable holds
    const f = s.frozen[0]; if (!f || f.start || s.synced < f.lsn) return;
    f.start = this.now; f.end = this.now + this.vary(T.flush); const used = new Set(s.l0.map(x => x.slot)); f.slot = 0; while (used.has(f.slot)) f.slot++;
    this.at(f.end - this.now, () => {
      s.frozen.shift(); const share = [0, 1, 2].map(g => f.trees.slice(g * 4, g * 4 + 4).reduce((a, t) => a + t.reduce((x, y) => x + y, 0), 0));
      s.l0.push({ id: this.nextFile++, slot: f.slot, share, t: this.now }); s.blobs.push({ id: this.nextFile++, size: .55 + .45 * this.rand(), t: this.now });
      if (s.blobs.length > BLOBS) s.blobs.splice(0, 2, { id: this.nextFile++, size: 1, t: this.now }); // half of the oldest is garbage by now
      s.groups.forEach((r, g) => { r.flushed = f.index[g]; r.flushedWaiting = f.waiting[g]; }); s.flushedGen = f.gen;
      s.released = f.lsn; s.wal = s.wal.filter(x => x.lsn > f.lsn - 60); this.trim(); this.emit('flushed', { site: s.i });
      this.flushNext(s); this.mergeNext(s); if (s.memCount >= MEMTABLE) this.freeze(s);
    }, s);
  }
  mergeNext(s) {
    if (s.merge) return;
    if (s.l0.length >= L0_RUNS) {
      const inputs = s.l0.slice(), n = Math.max(3, Math.min(L1_RUNS + 2, Math.round(s.l1.length + inputs.length * .6)));
      const out = Array.from({ length: n }, (_, i) => ({ id: this.nextFile++, a: i / n, b: (i + 1) / n }));
      return this.merging(s, { level: 0, inputs, a: 0, b: 1, out }, T.merge, () => { s.l0 = s.l0.filter(x => !inputs.includes(x)); s.l1 = out; });
    }
    if (s.l1.length > L1_RUNS) {
      const run = s.l1.find(x => x.a >= s.cursor - 1e-9) || s.l1[0]; s.cursor = run.b >= .999 ? 0 : run.b;
      // The runs beneath it are written again, together with it; what it replaces is gone.
      const under = s.l2.filter(x => x.b > run.a + 1e-9 && x.a < run.b - 1e-9), a = under.length ? Math.min(run.a, under[0].a) : run.a, b = under.length ? Math.max(run.b, under[under.length - 1].b) : run.b;
      const n = under.length + (s.l2.length < L2_RUNS ? 1 : 0) || 1, out = Array.from({ length: n }, (_, i) => ({ id: this.nextFile++, a: a + (b - a) * i / n, b: a + (b - a) * (i + 1) / n }));
      return this.merging(s, { level: 1, inputs: [run], a, b, out }, T.push, () => { s.l1 = s.l1.filter(x => x !== run); s.l2 = s.l2.filter(x => !under.includes(x)).concat(out).sort((x, y) => x.a - y.a); });
    }
  }
  merging(s, m, t, done) { m.t0 = this.now; m.t1 = this.now + this.vary(t); s.merge = m; this.emit('merge', { site: s.i, level: m.level }); this.at(m.t1 - this.now, () => { s.merge = null; done(); this.emit('merged', { site: s.i, level: m.level }); this.at(.5, () => this.mergeNext(s), s); }, s); }
  trim() { // forget what every site has flushed
    for (let g = 0; g < GROUPS; g++) {
      const to = Math.min(...this.sites.map(s => s.groups[g].flushed));
      for (const s of this.sites) { const r = s.groups[g], n = to - r.base; if (n <= 0) continue; r.baseTerm = r.termAt(to); r.log.splice(0, n); r.base = to; }
    }
    // An operation is forgotten once it is in a file at every site and nothing can ask for it again.
    const all = this.sites.flatMap(s => s.groups), used = new Set(all.flatMap(r => r.log.map(e => e.op && e.op.id).concat([...r.waiting.keys()])));
    let oldest = Infinity; for (const id of this.ops.keys()) oldest = Math.min(oldest, id); for (const op of this.confirmed) oldest = Math.min(oldest, op.id);
    for (let g = 0; g < GROUPS; g++) for (const id of [...this.sites[0].groups[g].seen.keys()])
      if (id < oldest && !used.has(id) && this.sites.every(s => s.groups[g].seen.get(id) <= (s.flushedGen || 0))) for (const s of this.sites) s.groups[g].seen.delete(id);
  }

  // ---- outages ------------------------------------------------------------------------------------------------------
  crash(i) { // what was only in memory is gone
    const s = this.sites[i]; if (!s.up) return;
    s.up = false; s.epoch++; s.queue = []; s.sync = null; s.reads = []; s.coord.clear(); s.merge = null; s.frozen = []; s.mem = newTrees(); s.memCount = 0;
    s.wal = s.wal.filter(x => x.synced); s.lsn = s.synced;
    const kept = s.flushedGen || 0; s.gen++;
    for (const r of s.groups) {
      r.log.length = Math.max(0, r.durable - r.base); r.role = 'follower'; r.lead = -1; r.checked = 0; r.commit = r.applied = r.flushed; r.batch = []; r.batching = false; r.txs.clear(); r.handing = 0; r.heard = -9;
      for (const [op, gen] of r.seen) if (gen > kept) r.seen.delete(op);
      r.waiting = new Map(r.flushedWaiting);
    }
    this.emit('crash', { site: i });
  }
  restart(i) { const s = this.sites[i]; if (s.up) return; s.up = true; for (const r of s.groups) this.timer(r); this.emit('restart', { site: i }); this.at(.5, () => this.mergeNext(s), s); }

  // ---- what must always hold -------------------------------------------------------------------------------------------
  // How many of the latest confirmed writes are not on the disks of a majority. A site that is down still has its disk.
  missing() {
    let n = 0; const logged = this.sites.map(s => s.groups.map(r => new Set(r.log.slice(0, Math.max(0, r.durable - r.base)).map(e => e.op))));
    for (const op of this.confirmed) for (const g of op.kind === 'txn' ? [op.g, op.g2] : [op.g]) {
      let on = 0;
      for (const s of this.sites) { const r = s.groups[g], gen = r.seen.get(op.id); if (gen !== undefined && gen <= (s.flushedGen || 0) || logged[s.i][g].has(op) || r.flushedWaiting.has(op.id)) on++; }
      if (on * 2 <= SITES) n++;
    }
    return n;
  }
  // Leaders are known, at home, and every site that is up has caught up.
  settled() { for (let g = 0; g < GROUPS; g++) { const l = this.leader(g); if (!l || !this.leased(l) || this.sites[g].up && l.site !== g) return false; for (const s of this.sites) if (s.up && s.groups[g].applied < l.applied) return false; } return true; }
}

function before(a, b) { return a.t < b.t || a.t === b.t && a.n < b.n; }
function other(op, g) { return op.g === g ? op.g2 : op.g; }

const api = { Cluster, random, SITES, GROUPS, CELLS, MEMTABLE };
if (typeof module !== 'undefined' && module.exports) module.exports = api; else root.ZetaSim = api;
})(typeof self !== 'undefined' ? self : this);
