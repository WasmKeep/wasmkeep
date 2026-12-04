#!/usr/bin/env node
// Load generator for bench/channels-room: the room's client protocol
// (ADR 0040, section 6) per channel over channel sockets (ADR 0050). See
// bench/channelsload/README.md. No server lifecycle, no result publication.
import { publishWithRetry } from '../room-publish.mjs';
import { deliveryOrder, historyCoverage } from '../room-order.mjs';
import { Histogram, GateSocket, NoPlainSocket, fetchHistory, parsePhases, roomOf, slowedIn, tagOf } from './wire.mjs';
import { parseArgs } from 'node:util';
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import { createWriteStream } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';
import { monitorEventLoopDelay } from 'node:perf_hooks';

const { values: v } = parseArgs({ options: {
  url: { type: 'string', multiple: true, default: [] }, out: { type: 'string' },
  id: { type: 'string' }, clients: { type: 'string', default: '6' }, rooms: { type: 'string', default: '2' },
  rate: { type: 'string', default: '2' }, publish: { type: 'string', default: '0/1' },
  phases: { type: 'string', default: 'join:5,hold:10,slow:15,revoke:10' },
  'slow-share': { type: 'string', default: '0.333' }, revoke: { type: 'string', default: '1' },
  window: { type: 'string', default: '5' }, settle: { type: 'string', default: '10' },
  'history-concurrency': { type: 'string', default: '64' }, trace: { type: 'boolean' }, judge: { type: 'string' }, rotate: { type: 'boolean' },
  help: { type: 'boolean' },
} });
if (v.help) {
  console.log(`node bench/channelsload/channelsload.mjs --url http://HOST:PORT [--url ...] --out FILE.ndjson
  --id ID              names this generator: users ID-0, ID-1, ... (letters, digits; default random)
  --clients N          channel sockets, each holding cha-K and chb-K, K = client % rooms (default 6)
  --rooms R            rooms per group, cha-0..cha-R-1 and chb-0..chb-R-1 (default 2)
  --rate M             messages/s per published room (default 2)
  --publish I/N        publish the rooms K with K % N == I (default 0/1, all); none: no publisher
  --phases LIST        name:SECONDS or name:signal (until SIGUSR1), in order (default
                       join:5,hold:10,slow:15,revoke:10). join admits the clients over the phase,
                       slow withholds credit on cha for --slow-share of the clients, revoke has the
                       room's edge close cha for --revoke users; other names only label the lines
  --window S           seconds per histogram line (default 5); --settle S after each phase end
                       before the completeness check (default 10)
  --history-concurrency N  history requests in flight in this process (default 64)
  --judge LIST         phases whose completeness counts for the exit code (default: every phase
                       of a fixed length; a signal phase is where something outside happens)
  --rotate             a client whose socket fails moves to the next --url (default: each client
                       keeps its own, i % targets, as bench/room-group.mjs does)
  --trace              also an event line for each channel open, close, refusal and going
Lines (NDJSON): start, window, generator, phase, publish, complete, revoke, channel, end
(and event with --trace).
Exit 1 on any gap, repeat, misrouted message, unacknowledged publish, incomplete channel in a
judged phase (slowed channels in the slow phase aside), failed revoke or protocol not selected;
bench/channels_check.py judges several generators' files together.`);
  process.exit(0);
}
function number(key, min, max, integer = false) {
  const n = Number(v[key]);
  if (!Number.isFinite(n) || n < min || n > max || (integer && !Number.isInteger(n))) throw Error(`invalid --${key}`);
  return n;
}
const clientsN = number('clients', 1, 100000, true), roomsN = number('rooms', 1, 1000, true);
const rate = number('rate', 0.01, 1000), slowShare = number('slow-share', 0, 1), revokeN = number('revoke', 0, 100000, true);
const windowS = number('window', 1, 3600), settleS = number('settle', 0, 3600), historyConcurrency = number('history-concurrency', 1, 100000, true);
const phases = parsePhases(v.phases);
const judged = new Set(v.judge === undefined ? phases.filter(p => p.secs !== null).map(p => p.name) : v.judge.split(',').filter(Boolean));
for (const name of judged) if (!phases.some(p => p.name === name)) throw Error(`--judge: no phase ${name}`);
const id = v.id ?? randomUUID().slice(0, 6);
if (!new RegExp('^[a-zA-Z0-9]{1,12}$').test(id) || `${id}-${clientsN - 1}`.length > 24) throw Error('invalid --id (1 to 12 letters or digits, users ID-N within 24 characters)');
let share = null;
if (v.publish !== 'none') {
  const m = new RegExp('^(\\d+)[/](\\d+)$').exec(v.publish);
  if (!m || Number(m[2]) < 1 || Number(m[1]) >= Number(m[2])) throw Error('invalid --publish (I/N or none)');
  share = { i: Number(m[1]), n: Number(m[2]) };
}
const bases = v.url.map(u => new URL(u.endsWith('/') ? u : u + '/'));
if (!bases.length) throw Error('--url is required');
for (const b of bases) if (!['http:', 'https:'].includes(b.protocol) || b.username || b.password || b.search || b.hash || b.pathname !== '/') throw Error('--url: an HTTP(S) origin without credentials, path, query or fragment');
if (!v.out) throw Error('--out is required');

// The SDK's own channel client and room receiver, bundled from the tree.
const sdk = new URL('../../sdks/typescript/src/', import.meta.url).pathname;
const require = createRequire(new URL('../../sdks/typescript/package.json', import.meta.url));
const { build } = require('esbuild');
const bundle = await build({ stdin: { contents: "export { ChannelClient, PROTOCOL } from './channels-client.ts'; export { Receiver } from './room-client.ts';", resolveDir: sdk, loader: 'ts' }, bundle: true, write: false, format: 'esm', platform: 'node' });
const { ChannelClient, PROTOCOL, Receiver } = await import(`data:text/javascript;base64,${Buffer.from(bundle.outputFiles[0].contents).toString('base64')}`);

const out = createWriteStream(v.out, { flags: 'wx' });
const start = performance.now();
const elapsed = () => Math.round(performance.now() - start) / 1000;
const line = obj => out.write(JSON.stringify({ ...obj, at_s: elapsed() }) + '\n');
const run = randomUUID().slice(0, 8), prefix = `wkbench:${run}:`;
const rooms = ['cha', 'chb'].flatMap(g => Array.from({ length: roomsN }, (_, k) => `${g}-${k}`));
const groupOf = room => room.slice(0, 3);
let phase = { name: 'start' }, stopped = false;
const stop = new AbortController();
const http = (base, room, op, name) => { const u = new URL(`r/${room}/${op}`, base); u.searchParams.set('name', name); return u; };
const bounded = (url, init = {}) => fetch(url, { ...init, signal: AbortSignal.any([stop.signal, AbortSignal.timeout(init.timeout ?? 2000), ...(init.signal ? [init.signal] : [])]) });

let historyInflight = 0; const historyWaiters = []; let historyWait = new Histogram();
// One slot per request, not per recovery: a room retrying holds none while it waits.
async function historySlot(fn) {
  const queued = performance.now();
  while (historyInflight >= historyConcurrency) await new Promise(r => historyWaiters.push(r));
  historyWait.add(performance.now() - queued);
  historyInflight++;
  try { return await fn(); } finally { historyInflight--; historyWaiters.shift()?.(); }
}

// Process-wide counters, and per window per group.
const totals = { handshake_failures: 0, protocol_not_selected: 0, going: 0, socket_closes: 0, credit_held: 0 };
const newWindow = () => Object.fromEntries(['cha', 'cha-slow', 'chb'].map(k => [k, { deliveries: 0, gaps: 0, repeats: 0, latency: new Histogram() }]));
let win = newWindow();

class RoomChannel {
  constructor(client, room) {
    this.client = client; this.room = room; this.group = groupOf(room);
    this.s = { deliveries: 0, gaps: 0, repeats: 0, resets: 0, discarded: 0, history_requests: 0, gaps_recovered: 0, recovered: 0, opens: 0, resubscribes: 0, restarts: 0, errors: 0, misrouted: 0, closes: {}, refusals: {} };
    this.order = deliveryOrder(); this.coverage = historyCoverage();
    this.ready = false; this.ended = false; this.revoked = null; this.everSlow = false;
    /** Bumped at each open, close and restart: a rejection of older work is ignored. */
    this.gen = 0; this.restarting = false;
    this.historyState = { limit: 256 };
    this.receiver = new Receiver({
      history: (after, signal) => this.history(after, signal),
      onMessage: (p, body) => this.message(p, body),
      onRepeat: () => { this.s.discarded++; },
      onLost: (a, b) => { this.order.lost(a); this.s.gaps += b - a + 1; this.bucket().gaps += b - a + 1; },
      onReset: p => { this.order.reset(p); this.s.resets++; },
    });
  }
  get path() {
    const u = new URL(`http://x/r/${this.room}/join`);
    u.searchParams.set('name', this.client.name);
    const last = this.receiver.last;
    if (last) { u.searchParams.set('e', String(last.e)); u.searchParams.set('n', String(last.n)); }
    return u.pathname + u.search;
  }
  bucket() { return win[this.group === 'cha' && this.client.slow ? 'cha-slow' : this.group]; }
  subscribe() {
    if (this.ended || stopped) return;
    this.channel = this.client.cc.subscribe(() => this.path, {
      onOpen: () => this.opened(),
      onMessage: data => this.frame(data),
      onClose: (code, reason) => this.closed(code, reason),
      onRefused: () => this.again(),
    });
  }
  /** Ends this channel and subscribes a new one after `ms`, the position kept. */
  again(ms = 1000, why = '') {
    // Single flight: work cancelled by this restart rejects too, and must
    // not start another.
    if (this.restarting || this.ended || stopped) return;
    if (v.trace) line({ t: 'event', user: this.client.name, room: this.room, again: why });
    this.gen++; this.ready = false; this.receiver.cancel(); this.keepalive(false);
    this.restarting = true; this.s.restarts++;
    try { this.channel?.close(1000); } catch {}
    setTimeout(() => { this.restarting = false; this.subscribe(); }, ms);
  }
  opened() {
    this.s.opens++; if (this.s.opens > 1) this.s.resubscribes++;
    if (v.trace) line({ t: 'event', user: this.client.name, room: this.room, open: this.s.opens, last: this.receiver.last ?? null });
    // Frames of an older channel are the client's to drop; its held work goes.
    this.gen++; this.receiver.cancel(); this.ready = false; this.keepalive(true);
  }
  frame(data) {
    this.keepalive(true);
    let f;
    try { f = JSON.parse(data); } catch { this.s.errors++; return this.again(); }
    if (f.t === 'ready' && f.b === undefined) this.ready = true;
    if (v.trace && f.t !== 'm' && f.t !== 'pong') line({ t: 'event', user: this.client.name, room: this.room, frame: f, last: this.receiver.last ?? null });
    let work;
    const gen = this.gen;
    try { work = this.receiver.receive(f); } catch (e) { this.s.errors++; return this.again(1000, String(e?.message ?? e)); }
    work.catch(e => { if (gen === this.gen && !stopped && !this.ended) { this.s.errors++; this.again(1000, String(e?.message ?? e)); } });
  }
  message(p, body) {
    this.s.deliveries++; const b = this.bucket(); b.deliveries++;
    if (this.order.message(p)) { this.s.repeats++; b.repeats++; }
    this.revoked?.delivered?.();
    const tag = tagOf(body);
    if (!tag) return;
    if (tag.room !== this.room) this.s.misrouted++;
    if (tag.run === run) b.latency.add(performance.now() - tag.sent);
  }
  closed(code, reason) {
    this.gen++; this.ready = false; this.keepalive(false); this.receiver.cancel();
    if (code === 4403) { this.ended = true; this.revoked?.terminal?.(code, reason); return; }
    // Terminal for the channel client (1008 stalled or credit, 1011, 4xxx):
    // the room's client subscribes again from its position.
    this.again();
  }
  /** Rule 4, per channel: a ping after 45 s of silence; no frame 10 s
   * later, a new channel. Not while its credit is held back. */
  keepalive(on) {
    clearTimeout(this.timer);
    if (!on || this.ended || stopped) return;
    this.timer = setTimeout(() => {
      if (this.client.slow && this.group === 'cha') return this.keepalive(true);
      try { this.channel.send('{"t":"ping"}'); } catch { return this.again(); }
      this.timer = setTimeout(() => this.again(0), 10000);
    }, 45000);
  }
  async history(after, signal) {
    this.s.history_requests++;
    const page = await fetchHistory({ url: () => http(this.client.base(), this.room, 'history', this.client.name).href, after, signal: AbortSignal.any([signal, stop.signal]), get: (url, s) => historySlot(async () => {
      // The body is read within the slot.
      const r = await fetch(url, { signal: s });
      if (!r.ok) { await r.arrayBuffer().catch(() => {}); return { ok: false, status: r.status, headers: r.headers }; }
      const body = await r.json();
      return { ok: true, status: r.status, headers: r.headers, json: async () => body };
    }), state: this.historyState });
    this.coverage.page(page.messages ?? []);
    if (after && page.messages?.length) { this.s.gaps_recovered++; this.s.recovered += page.messages.length; }
    return page;
  }
}

class Client {
  constructor(i) {
    this.i = i; this.name = `${id}-${i}`; this.pref = i % bases.length; this.rotate = 0;
    this.slow = false; this.gates = new Set(); this.k = i % roomsN;
    this.socketCloses = [];
    const self = this;
    this.cc = new ChannelClient({
      get url() { const b = new URL(self.base()); b.protocol = b.protocol === 'https:' ? 'wss:' : 'ws:'; return new URL('channels', b).href; },
      plain: () => 'ws://unused.invalid/',
      socket: (url, protocols) => protocols?.includes(PROTOCOL) ? new GateSocket(new WebSocket(url, protocols), self) : new NoPlainSocket(),
      onState: s => { if (s === 'plain') totals.handshake_failures++; if (v.rotate && (s === 'plain' || s === 'disconnected')) this.rotate++; },
    });
    this.channels = [new RoomChannel(this, `cha-${this.k}`), new RoomChannel(this, `chb-${this.k}`)];
  }
  base() { return bases[(this.pref + this.rotate) % bases.length]; }
  join() { for (const ch of this.channels) ch.subscribe(); }
  // GateSocket owner hooks.
  opened(g) { this.gates.add(g); if (g.protocol !== PROTOCOL) totals.protocol_not_selected++; }
  socketClosed(g, code) { this.gates.delete(g); totals.socket_closes++; this.socketCloses.push({ at: performance.now(), code }); }
  withhold(path) { return this.slow && roomOf(path)?.startsWith('cha'); }
  held() { totals.credit_held++; }
  control(f, path) {
    if (f.t === 'going') { totals.going++; if (v.trace) line({ t: 'event', user: this.name, going: f.d }); return; }
    const ch = this.channels.find(ch => ch.room === roomOf(path));
    if (!ch) return;
    // Every close and refusal the host sent, the resubscribing ones too.
    const key = f.t === 'closed' ? 'closes' : 'refusals', code = f.t === 'closed' ? f.code : f.s;
    ch.s[key][code] = (ch.s[key][code] ?? 0) + 1;
    if (v.trace) line({ t: 'event', user: this.name, room: ch.room, [f.t]: code, r: f.r });
  }
  setSlow(on) {
    this.slow = on;
    if (on) this.channels[0].everSlow = true;
    else for (const g of this.gates) g.release();
  }
}

// Publishers: one per published room, at --rate, each publish retried
// under its id for 30 s (bench/room-publish.mjs).
const pub = Object.fromEntries(rooms.map(r => [r, { ok: 0, unacknowledged: 0, failed_attempts: 0, acked_max: null, phase: { ok: 0, unacknowledged: 0, failed_attempts: 0 } }]));
const published = share ? rooms.filter(r => Number(r.slice(4)) % share.n === share.i) : [];
const publishers = published.map((room, idx) => (async () => {
  // A failed attempt moves this publisher to the next node.
  const period = 1000 / rate, name = `p${id}-${room}`;
  let target = idx;
  let next = performance.now() + idx * period / Math.max(1, published.length), seq = 0;
  while (!stopped) {
    const d = next - performance.now(); if (d > 0) await sleep(d);
    if (stopped) break;
    const sent = performance.now(), text = `${prefix}${room}:${sent}:payload`;
    const body = JSON.stringify({ id: `${run}-${room}-${seq++}`, text }), p = pub[room];
    const positions = await publishWithRetry({ body, budgetMs: 30000,
      send: (b, remaining) => bounded(http(bases[target % bases.length], room, 'publish', name), { method: 'POST', headers: { 'content-type': 'application/json' }, body: b, timeout: Math.min(remaining, 5000) }),
      failure: () => { target++; p.failed_attempts++; p.phase.failed_attempts++; } });
    if (positions) {
      p.ok++; p.phase.ok++;
      const q = positions[0];
      if (!p.acked_max || q.e > p.acked_max.e || (q.e === p.acked_max.e && q.n > p.acked_max.n)) p.acked_max = q;
    } else if (!stopped) { p.unacknowledged++; p.phase.unacknowledged++; }
    next = Math.max(next + period, performance.now());
  }
})());

const clients = [];
const allChannels = () => clients.flatMap(c => c.channels);
const addClient = () => { const c = new Client(clients.length); clients.push(c); c.join(); return c; };

// Windows: one line per group every --window seconds.
const loop = monitorEventLoopDelay({ resolution: 10 }); loop.enable();
let lastCpu = process.cpuUsage(), lastWall = performance.now(), windows = 0, saturated = 0;
const windowTimer = setInterval(() => {
  const w = win; win = newWindow();
  for (const [group, b] of Object.entries(w)) {
    const chs = allChannels().filter(ch => !ch.ended && (group === 'chb' ? ch.group === 'chb' : ch.group === 'cha' && (group === 'cha-slow') === ch.client.slow));
    if (!chs.length && !b.deliveries) continue;
    line({ t: 'window', phase: phase.name, group: group.slice(0, 3), slow: group === 'cha-slow', channels: chs.length, ready: chs.filter(ch => ch.ready).length, deliveries: b.deliveries, gaps: b.gaps, repeats: b.repeats, latency: b.latency.summary() });
  }
  const cpu = process.cpuUsage(), wall = performance.now();
  const cores = ((cpu.user - lastCpu.user) + (cpu.system - lastCpu.system)) / 1000 / Math.max(1, wall - lastWall);
  lastCpu = cpu; lastWall = wall;
  const byTarget = bases.map(() => 0);
  for (const c of clients) if (c.gates.size) byTarget[bases.indexOf(c.base())]++;
  const g = { cpu_cores: Math.round(cores * 1000) / 1000, rss_bytes: process.memoryUsage().rss, loop_delay_p99_ms: loop.percentile(99) / 1e6, history_inflight: historyInflight, history_queue_wait: historyWait.summary(), sockets_by_target: byTarget, ...totals };
  historyWait = new Histogram();
  loop.reset(); windows++; if (g.loop_delay_p99_ms >= 100 || g.cpu_cores >= 0.9) { saturated++; g.saturated = true; }
  line({ t: 'generator', phase: phase.name, ...g });
}, windowS * 1000);

// Completeness after each phase: every channel at the room's head as it
// was at the phase end, --settle seconds later.
const checks = [];
let incompleteBad = 0;
async function heads() {
  const h = {};
  await Promise.all(rooms.map(async (room, i) => {
    // Each node in turn until one answers.
    for (let k = 0; k < bases.length && !h[room]; k++) {
      try { const r = await bounded(http(bases[(i + k) % bases.length], room, 'stats', `s${id}`)); if (r.ok) h[room] = (await r.json()).head; } catch {}
    }
  }));
  return h;
}
const reached = (p, t) => !!p && (p.e > t.e || (p.e === t.e && p.n >= t.n));
function endPhase(p) {
  const name = p.name;
  line({ t: 'phase', name, start_s: p.start_s, end_s: elapsed() });
  for (const room of published) { const q = pub[room]; line({ t: 'publish', phase: name, room, ...q.phase, acked_max: q.acked_max }); q.phase = { ok: 0, unacknowledged: 0, failed_attempts: 0 }; }
  checks.push((async () => {
    const targets = await heads();
    const deadline = performance.now() + settleS * 1000;
    const pending = () => allChannels().filter(ch => !ch.ended && targets[ch.room] && !reached(ch.receiver.last, targets[ch.room]));
    while (pending().length && performance.now() < deadline && !stopped) await sleep(100);
    const incomplete = pending().map(ch => ({ user: ch.client.name, room: ch.room, last: ch.receiver.last ?? null, target: targets[ch.room], slow: slowedIn(name, ch) }));
    if (judged.has(name)) incompleteBad += incomplete.filter(x => !x.slow).length;
    line({ t: 'complete', phase: name, checked: allChannels().filter(ch => !ch.ended).length, unknown_heads: rooms.filter(r => !targets[r]), incomplete });
  })());
}

// Revoke: the room's edge closes cha for chosen users; their socket and chb
// must carry on.
const revokes = [];
async function revoke(c) {
  const [cha, chb] = c.channels;
  const r = { user: c.name, room: cha.room, other: chb.room, status: null, closed: null, terminal: null, terminal_frames: 0, socket_closed: false, other_message_ms: null, other_before: { gaps: chb.s.gaps, repeats: chb.s.repeats } };
  const t0 = performance.now();
  let terminalAt = null;
  cha.revoked = { terminal: (code, reason) => { r.terminal_frames++; if (terminalAt === null) { terminalAt = performance.now(); r.terminal = { code, reason, ms: Math.round(terminalAt - t0) }; } } };
  chb.revoked = { delivered: () => { if (terminalAt !== null && r.other_message_ms === null) r.other_message_ms = Math.round(performance.now() - terminalAt); } };
  r.finish = () => {
    r.socket_closed = c.socketCloses.some(s => s.at >= t0);
    r.other_after = { gaps: chb.s.gaps - r.other_before.gaps, repeats: chb.s.repeats - r.other_before.repeats };
    delete r.other_before; delete r.finish;
    r.ok = r.status === 200 && r.closed >= 1 && r.terminal?.code === 4403 && r.terminal_frames === 1 && !r.socket_closed && r.other_message_ms !== null && r.other_message_ms <= 5000 && !r.other_after.gaps && !r.other_after.repeats;
    line({ t: 'revoke', ...r });
  };
  revokes.push(r);
  try { const res = await bounded(http(c.base(), cha.room, 'revoke', c.name), { method: 'POST', timeout: 10000 }); r.status = res.status; if (res.ok) r.closed = (await res.json()).closed; }
  catch { r.status = 0; }
}

// The phases.
let signalWaiter = null;
process.on('SIGUSR1', () => { signalWaiter?.(); signalWaiter = null; });
const ended = new Promise(resolve => { for (const s of ['SIGINT', 'SIGTERM']) process.on(s, () => { stopped = true; resolve(); }); });
const wait = async ms => { await Promise.race([sleep(ms), ended]); };
line({ t: 'start', id, run, clients: clientsN, rooms: roomsN, targets: bases.length, rate, publish: share ? `${share.i}/${share.n}` : 'none', published, phases, slow_share: slowShare, revoke: revokeN, window_s: windowS, node: process.version, date: new Date().toISOString(), commit: (() => { try { return execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim(); } catch { return 'unknown'; } })() });
if (!phases.some(p => p.name === 'join')) for (let i = 0; i < clientsN; i++) addClient();
for (const p of phases) {
  if (stopped) break;
  phase = { name: p.name, start_s: elapsed() };
  const t0 = performance.now(), end = p.secs === null ? null : t0 + p.secs * 1000;
  if (p.name === 'join') {
    const left = clientsN - clients.length;
    for (let k = 0; k < left && !stopped; k++) { addClient(); await wait(Math.max(0, t0 + (k + 1) * p.secs * 1000 / left - performance.now())); }
  } else if (p.name === 'slow') {
    const n = Math.round(clients.length * slowShare);
    for (let k = 0; k < n; k++) clients[Math.floor(k * clients.length / n)].setSlow(true);
  } else if (p.name === 'revoke') {
    // Users whose cha is open and ready now, and was never slowed.
    const candidates = clients.filter(c => !c.slow && !c.channels[0].everSlow && !c.channels[0].ended && c.channels[0].ready);
    const n = Math.min(revokeN, candidates.length);
    await Promise.all(Array.from({ length: n }, (_, k) => revoke(candidates[Math.floor(k * candidates.length / n)])));
  }
  if (end === null) await Promise.race([new Promise(r => { signalWaiter = r; }), ended]);
  else await wait(Math.max(0, end - performance.now()));
  if (p.name === 'slow') for (const c of clients) if (c.slow) c.setSlow(false);
  endPhase(phase);
}
// Drain: the last completeness check, then the per-channel lines.
await Promise.race([Promise.all(checks), ended]);
stopped = true; stop.abort(); clearInterval(windowTimer); loop.disable();
await Promise.allSettled(publishers);
for (const r of revokes) r.finish?.();
for (const ch of allChannels()) line({ t: 'channel', user: ch.client.name, room: ch.room, group: ch.group, slow: ch.everSlow, revoked: ch.ended, last: ch.receiver.last ?? null, ...ch.s });
for (const c of clients) c.cc.close();
const sum = k => allChannels().reduce((a, ch) => a + ch.s[k], 0);
const generator = { valid: !(windows >= 5 && saturated / windows >= 0.1), saturated_windows: saturated, windows };
const end = { t: 'end', incomplete: incompleteBad, revokes: revokes.length, revokes_failed: revokes.filter(r => !r.ok).length, channels: allChannels().length, deliveries: sum('deliveries'), gaps: sum('gaps'), repeats: sum('repeats'), misrouted: sum('misrouted'), resubscribes: sum('resubscribes'), unacknowledged: published.reduce((a, r) => a + pub[r].unacknowledged, 0), published_ok: published.reduce((a, r) => a + pub[r].ok, 0), ...totals, generator };
line(end);
await new Promise(r => out.end(r));
console.log(JSON.stringify(end));
process.exitCode = end.gaps || end.repeats || end.incomplete || end.revokes_failed || end.misrouted || end.unacknowledged || end.protocol_not_selected || (published.length && !end.published_ok) ? 1 : 0;
setTimeout(() => process.exit(), 500).unref();
