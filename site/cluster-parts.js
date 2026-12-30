/* What each part of the diagram is, for whoever points at it, and what is in it, for whoever clicks. The parts are drawn
   by cluster-view.js. The records in the files are made up, but always the same, and the same in the stories. */
(function (root) {
'use strict';

const { NAMES, PEOPLE, IN_MEMORY, where, key } = root.ZetaStories;
const SITE = 'ABC', LEVEL = { l0: 'level 0', l1: 'level 1', l2: 'level 2' }, PLACE = { net: 'Network', cpu: 'Threads', mem: 'Memtable', log: 'Raft log', l0: 'Level 0', l1: 'Level 1', l2: 'Level 2', blob: 'Blob files' };

// ---- the records ----
const CITY = 'Bern Thun Chur Genf Biel Basel Chur Bern Genf Olten Zug Visp Bern - Thun Zug Bern Basel Biel Chur Olten Genf Visp Bern Thun Zug'.split(' ');
const KNOWN = { mem: { jo: 201, noa: 199, mia: 204 }, l1: { gil: 97, hana: 131 } };
const layerOf = (k, f) => k === 'l0' && f.grow !== undefined ? 'mem' : k; // the story writes this file from its memtable
const value = (g, i, inFile) => g === 1 ? i === 13 ? inFile ? 'in blob 6' : 'a photo' : CITY[i] : g === 0 ? ['paid', 'sent', 'open'][i * 7 % 3] : ['login', 'click', 'logout'][i * 5 % 3];
function version(k, g, i) { const known = g === 1 && KNOWN[k] && KNOWN[k][PEOPLE[i]], n = g * 31 + i * 17; return known || { mem: 172 + n % 27, l0: 140 + n % 29, l1: 60 + n % 73, l2: 5 + n % 51 }[k]; }
function holds(k, f, g, i) { // whether a file has a key; the levels differ, as they do in the scan
  if (k === 'l1') return i % 5 !== 0 && i !== 3; if (k === 'l2') return i % 9 !== 3 && i % 9 !== 4;
  return layerOf(k, f) === 'mem' ? IN_MEMORY[g].includes(i) || g === 1 && i === 12 : (i * 7 + f.id) % 3 !== 0 && ![0, 3, 4, 5, 7].includes(i);
}
function records(k, f, from, to) { // those between two places in the order of keys, from 0 to 1
  const l = [], n = PEOPLE.length, row = (g, i, old) => ({ g, i, cells: [key(g, i), value(g, i, true), 'version ' + (version(layerOf(k, f), g, i) - old)] });
  for (let g = 0; g < 3; g++) for (let i = 0; i < n; i++) { const u = (g + where(i)) / 3; if (u >= from && u < to && holds(k, f, g, i)) l.push(row(g, i, 0)); }
  if (!l.length) for (let j = Math.min(3 * n - 1, Math.floor(to * 3 * n - .5)); j >= 0; j--) if (holds(k, f, Math.floor(j / n), j % n)) { l.push(row(Math.floor(j / n), j % n, 4)); break; } // an older version of the key before
  return l;
}
const full = r => NAMES[r.g] + '/' + r.cells[0];
function index(k, f, b, at) { // the first keys of the blocks around one of them
  const w = (b.b - b.a) / b.n, first = Math.max(0, Math.min(b.n - 4, at - 2)), rows = []; for (let j = first; j < Math.min(b.n, first + 4); j++) rows.push(['block ' + (j + 1), full(records(k, f, b.a + j * w, b.a + (j + 1) * w)[0])]); return { rows, hi: at - first };
}

// ---- the fields of messages and records ----
const FIELD = {
  tag: 'Says that this is a frame of Zeta’s protocol.', length: 'How long it is, in bytes. So one knows where it ends.', request: 'The request’s number on this connection. The answer carries the same one.', what: 'What the client wants: store, read, scan, or change several records at once.',
  key: 'The record’s name. All records lie in the order of their keys.', value: 'What is stored under the key. To Zeta it is just bytes.', session: 'The client’s session, and the number of this write in it. If the write arrives twice, it is only run once.', milliseconds: 'The time of day, as in any clock.',
  counter: 'Tells writes of the same millisecond apart.', group: 'The part of the data that this belongs to.', checksum: 'Calculated from the bytes. If even one of them changes, it no longer fits.', kind: 'Says what this is, and so how to read the rest.', entry: 'Its number in the log of its group. Numbers have no gaps.',
  term: 'Goes up with every election. So one can tell an old leader from a new one.', 'what to do': 'The operation itself. Every site runs it, and gets the same result.', record: 'One record of the log.', zeros: 'Space that is ready for the next records.', 'first 16 bytes': 'The beginning of the key, as a number: two of them are compared in one step.',
  time: 'When it was written, in the order that all sites agree on.', 'older version': 'What was there before. Reads that began earlier still see it.', heads: 'Four bytes of each key, side by side, so that a search is quick.', ends: 'Where each record ends.', lengths: 'How long each key is.', times: 'The time of each version, counted from the oldest one here.',
  shared: 'What all keys of the block begin with. It is stored once.', 'keys, values': 'The rest of each key, and its value.', clock: 'The sender’s time. The receiver only gives out later ones from now on.', message: 'What the leader of the group, or a copy, has to say.', file: 'The number of the blob file.', position: 'Where the value begins in the file.',
  blocks: 'The records, in blocks of 4 KiB.', index: 'The first key of each block. It stays in memory.', filter: 'Ten bits for each key. It stays in memory.', footer: 'Says where the index and the filter are. It is read first.'
};
const KIND = { // the messages of the simulation
  put: ['A write', 'It goes to the site that leads this group.'], get: ['A read', 'It goes to the site that leads this group.'], scan: ['A scan', 'It may go to any site.'], txn: ['A transaction', 'It changes records in two groups, all or nothing.'], ok: ['An answer', 'The request is done.'], redirect: ['Not here', 'This site doesn’t lead the group. The client asks another one.'],
  append: ['Log entries', 'The leader sends them to the copies.'], ack: ['On disk', 'A copy tells the leader how far its log is safe.'], vote: ['A request for a vote', 'The site hasn’t heard from a leader, and wants to become one.'], voted: ['A vote', 'The answer to a site that wants to lead.'], handover: ['Lead again', 'The leader hands the group back, so that all sites share the work.'],
  part: ['Part of a transaction', 'The other group’s leader gets its share, and offers a time.'], reserved: ['A time for a transaction', 'What this leader offers. The later of the two counts, for both.'], yes: ['Can you do yours?', 'The leaders tell each other that their part is safe.'], answer: ['Part done', 'This part of the transaction has taken effect.'],
  point: ['As of when?', 'A site asks the leader how far its copy has to be for a scan.'], pointed: ['Up to here', 'The leader’s answer: a time, and a place in the log.']
};

const checksum = s => { let h = 2166136261; for (const c of s) h = Math.imul(h ^ c.charCodeAt(0), 16777619); return (h >>> 0).toString(16).toUpperCase().padStart(8, '0'); };
const list = l => l.length < 2 ? l.join('') : l.slice(0, -1).join(', ') + ' and ' + l[l.length - 1], quote = g => '“' + NAMES[g] + '”';
const between = (g, what) => (d, p, e) => d.strip(p, 'one frame between sites', [['tag', '0A'], ['length', '241'], ['group', g], ['clock', '204'], ['message', what]], 4, e);
const request = (what, k) => (d, p, e) => d.strip(p, 'one frame from a client', [['tag', '0A'], ['length', '58'], ['request', '7'], ['what', what], ['key', k], ['session', '3F, 19']], 3, e);

// `t` is the title and `p` the text. `open` draws what is in it, and only exists where there is something to see.
const PARTS = {
  site(q) { const { up, lead } = q.v, l = NAMES.filter((_, g) => lead[g] > .5).map(n => '“' + n + '”'); return { t: 'Site ' + SITE[q.s], p: up ? `A server in a place of its own, with a copy of all data. ${l.length ? `It leads ${list(l)}, so writes to ${l.length > 1 ? 'these' : 'this'} go here first.` : 'It leads nothing right now.'}` : 'It is offline. What is on its disks is still there. The other two sites carry on without it.' }; },
  copy(q) { return { t: `${quote(q.v.g)} at site ${SITE[q.s]}`, p: q.v.lead ? 'This site leads this part of the data: all of its writes come here first, and the other two get them from here.' : 'A copy of this part of the data. It follows the leader, and can take over at any time.' }; },
  app() { return { t: 'Your application', p: 'Each box is one instance. It uses Zeta’s client library, which knows what site leads what, and asks that one directly.' }; },
  layer(q) { return { t: q.v.tip[0], p: q.v.tip[1] }; },
  client(q) { return { t: 'Connection from client ' + (q.v + 1), p: 'It carries many requests at once, each with a number. A task of its own reads them.', open: request('put', 'users/mia') }; },
  link(q) { return { t: 'Connection to site ' + SITE[q.v], p: 'All groups share it. Log entries go out here, and the answer “on disk” comes back.', open: between('users', 'log entry 42') }; },
  thread(q) { const { g, lead, vote, busy } = q.v; return { t: 'Thread of ' + quote(g), p: (vote ? 'It hasn’t heard from a leader, and asks the other sites to vote for it.' : lead ? 'This site leads the group. The thread puts its writes in order, and runs them once two sites have them on disk.' : 'This site has a copy of the group. The thread runs the leader’s log entries, in the same order.') + (busy ? ' It is at work just now.' : ''), open: (d, p, e) => d.sheet(p, 'in each round', [['1', 'take all that waits'], ['2', 'make log entries'], ['3', 'run what is decided'], ['4', 'send and answer']], [1, 1, 1, 1], e, 6.2) }; },
  queue(q) { const n = q.v.n; return { t: 'Queue of the thread', p: (n ? `${n} ${n > 1 ? 'writes wait' : 'write waits'} here.` : 'Nothing waits here right now.') + ' The thread takes all that is here at once, so more load means larger batches.' }; },
  writer(q) { const l = q.v.log.filter(x => x.p > .5).slice(-3).map(x => ['record', NAMES[x.g] + ' ' + x.n]); return { t: 'Log writer', p: 'The only thread that writes the log, for all groups. It collects what arrives during one disk sync, and writes it with the next.' + (q.v.busy ? ' It waits for the disk just now.' : ''), open: l.length ? (d, p, e) => d.strip(p, 'the end of the log file', [...l, ['zeros', '00 00 00 00 00 00']], l.length - 1, e) : null }; },
  storage(q) { return { t: 'Storage thread ' + (q.v.i + 1), p: 'It works in the background: it writes full memtables to files, and merges files. ' + (q.v.busy ? 'It is busy just now.' : 'It has nothing to do right now.') }; },
  tree(q) { return { t: 'One tree of ' + quote(q.v.g), p: `One of four sorted trees that hold the newest records of the group.${q.v.n ? '' : ' It is empty right now.'} A hash of the key decides which of them a record goes to.` }; },
  row(q) { const { g, i } = q.v, n = version('mem', g, i); return { t: NAMES[g] + '/' + key(g, i), p: `A record in memory, in its place by key. Its value is “${value(g, i)}”, and its version is ${n}.`, open: (d, p, e) => d.strip(p, 'an entry of the tree', [['first 16 bytes', NAMES[g] + '/' + key(g, i)], ['time', String(n)], ['value', value(g, i)]], 0, e) }; },
  card(q) {
    const c = q.v, act = c.minor ? { leads: 'a new leader', done: 'transaction done' }[c.op] || c.op : /puts/.test(c.op) ? c.op : 'put ' + c.op;
    return { t: `Entry ${c.n} of ${quote(c.g)}`, p: `It says: ${act}. ` + (c.synced < 1 ? 'White means that it is not safe on this disk yet.' : 'It is safe on this disk.') + (c.kept ? '' : ' It is no longer needed, as the files have its changes.'), open: (d, p, e) => d.strip(p, 'a record of the log', [['length', String(196 + act.length * 2)], ['checksum', checksum(c.g + act + c.n)], ['kind', 'entries'], ['group', NAMES[c.g]], ['entry', String(c.n)], ['term', String(c.term || 3)], ['what to do', act]], 6, e) };
  },
  file(q) {
    const { f, b } = q.v, r = q.k === 'l0' ? null : [records(q.k, f, b.a, b.b)].map(l => [l[0], l[l.length - 1]])[0];
    return { t: 'A file in ' + LEVEL[q.k], p: r ? `It has the keys from ${full(r[0])} to ${full(r[1])}. No other file of this level has any of them.` : 'It has keys of all groups, just as they were in memory. So a read may have to ask every file of this level.', open: (d, p, e) => d.strip(p, 'the parts of the file', [['blocks', '4 KiB'], ['blocks', '4 KiB'], ['blocks', '...'], ['index', 'first keys'], ['filter', '10 bits a key'], ['footer', '56 B']], -1, e) };
  },
  block(q) {
    const { f, b, j } = q.v, w = (b.b - b.a) / b.n, l = records(q.k, f, b.a + j * w, b.a + (j + 1) * w);
    return { t: `Block ${j + 1} of ${b.n}`, p: `The smallest piece that is read from the disk: 4 KiB of records, in key order. This one begins with ${full(l[0])}.`, open: (d, p, e) => d.sheet(p, 'records of the block', l.map(r => r.cells), l.map(() => 1), e, 5.4) };
  },
  index(q) { const { f, b } = q.v, n = index(q.k, f, b, 2); return { t: 'Index of the file', p: 'It has the first key of each block, and stays in memory. So a read knows which block it needs before it asks the disk.', open: (d, p, e) => d.sheet(p, 'index of the file', n.rows, n.rows.map(() => 1), e, 6.2) }; },
  filter(q) {
    const { f, b } = q.v, own = q.k === 'l0' ? null : records(q.k, f, b.a, b.b)[2], cells = '1011010011010110100101101101001101';
    return { t: 'Filter of the file', p: 'It has ten bits for each key, and stays in memory. It tells whether the file can have a key at all, so most files need not be read.', open: (d, p, e) => d.bits(p, `part of the filter, and the seven bits of ${own ? own.cells[0] : 'hana'}`, cells, [2, 5, 11, 16, 22, 27, 33], own ? -1 : 16, '', e) };
  },
  blob() { return { t: 'A blob file', p: 'It has large values, of 512 bytes or more, one after the other. The records in the other files only point to them, so merging needn’t copy them.', open: (d, p, e) => d.strip(p, 'what points to a value in here', [['file', '6'], ['position', '81920'], ['length', '80112'], ['checksum', '5D20A9F1']], 0, e) }; },
  merge(q) { return { t: 'A merge', p: `It goes through the keys once, from left to right, and writes new files in ${LEVEL[q.k]}. What is left of it is done.` }; },
  message(q) {
    const { g, text, kind, far, what } = q.v, [t, p] = KIND[kind] || [text ? '“' + text + '”' : 'A message', far === 'peer' ? 'On its way from one site to another.' : far === 'app' ? 'On its way between your application and a site.' : 'On its way through the site.'];
    const group = `It is about ${quote(g)}.`; return { t, p: p + ' ' + group, open: far === 'peer' ? between(NAMES[g], what || text || 'still here') : far === 'app' && !q.v.back ? request(kind || (/scan/.test(text) ? 'scan' : /get/.test(text) ? 'get' : 'put'), what || NAMES[g] + '/' + (g === 1 ? 'mia' : key(g, 12))) : null };
  },
  field(q) { return FIELD[q.v] ? { t: q.v[0].toUpperCase() + q.v.slice(1), p: FIELD[q.v] } : null; }
};
function about(q) { const f = PARTS[q.kind], a = f && f(q); if (a) a.where = q.s === undefined || q.kind === 'site' ? '' : 'Site ' + SITE[q.s] + (q.k && q.kind !== 'site' && q.kind !== 'layer' ? ' · ' + PLACE[q.k] : ''); return a; }

root.ZetaParts = { about, records, index };
})(typeof self !== 'undefined' ? self : globalThis);
