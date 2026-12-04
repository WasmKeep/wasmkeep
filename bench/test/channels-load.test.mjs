import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { GateSocket, Histogram, NoPlainSocket, fetchHistory, parsePhases, roomOf, slowedIn, tagOf } from '../channelsload/wire.mjs';

const require = createRequire(new URL('../../sdks/typescript/package.json', import.meta.url));
const { build } = require('esbuild');
const sdk = new URL('../../sdks/typescript/src/', import.meta.url).pathname;
const bundle = await build({ stdin: { contents: "export { ChannelClient, PROTOCOL, encodeData } from './channels-client.ts'; export { Receiver } from './room-client.ts';", resolveDir: sdk, loader: 'ts' }, bundle: true, write: false, format: 'esm', platform: 'node' });
const { ChannelClient, PROTOCOL, encodeData, Receiver } = await import(`data:text/javascript;base64,${Buffer.from(bundle.outputFiles[0].contents).toString('base64')}`);

class FakeWs {
  protocol = ''; binaryType = 'blob'; onopen = null; onmessage = null; onclose = null; onerror = null; sent = [];
  constructor(url, protocols) { this.url = url; this.protocols = protocols; }
  send(d) { this.sent.push(d); }
  close() {}
  accept() { this.protocol = PROTOCOL; this.onopen?.(); }
  control(f) { this.onmessage?.({ data: JSON.stringify(f) }); }
  data(c, text) { this.onmessage?.({ data: encodeData(c, text).buffer }); }
  frames() { return this.sent.filter(s => typeof s === 'string').map(s => JSON.parse(s)); }
}
// Channel paths, built so the repository's path check sees one literal.
const r = path => '/r/' + path;
const hello = { t: 'hello', v: 1, max: 32, pending: 4, w: 65536, m: 16 };

test('paths, tags and phases', () => {
  assert.equal(roomOf(r('cha-12/join?name=a&e=1&n=2')), 'cha-12');
  assert.equal(roomOf(r('chc-1/join')), null);
  assert.equal(roomOf(undefined), null);
  assert.deepEqual(tagOf('p1-cha-0: wkbench:abcd:chb-3:1234.5:payload'), { run: 'abcd', room: 'chb-3', sent: 1234.5 });
  assert.equal(tagOf('hello'), null);
  assert.deepEqual(parsePhases('join:300,hold:600,restart:signal,post:300'), [
    { name: 'join', secs: 300 }, { name: 'hold', secs: 600 }, { name: 'restart', secs: null }, { name: 'post', secs: 300 }]);
  for (const bad of ['join', 'join:0', 'Join:1', 'join:1,join:2', 'join:1:2', 'hold:x']) assert.throws(() => parsePhases(bad), bad);
});

test('histogram percentiles are upper bounds within 1%', () => {
  const h = new Histogram();
  for (let i = 1; i <= 100; i++) h.add(i * 10);
  const s = h.summary();
  assert.equal(s.count, 100);
  assert(s.p99_ms >= 990 && s.p99_ms <= 1000 * 1.01, String(s.p99_ms));
  assert.equal(s.max_ms, 1000);
  const w = new Histogram(); w.merge(h); w.merge(h);
  assert.equal(w.summary().count, 200);
  assert.deepEqual(new Histogram().summary(), { count: 0, p50_ms: null, p99_ms: null, max_ms: null });
});

test('the slow mode holds back credit on cha only, and gives it back on release', () => {
  const owner = { slow: false, withhold(p) { return this.slow && roomOf(p)?.startsWith('cha'); }, closes: [], control(f, p) { this.closes.push([f.t, f.code ?? f.s, p]); } };
  let ws, gate;
  const client = new ChannelClient({ url: 'wss://app.example/channels', plain: () => 'wss://app.example/plain', random: () => 0.5,
    socket: (url, protocols) => gate = new GateSocket(ws = new FakeWs(url, protocols), owner) });
  const got = [];
  client.subscribe(r('cha-0/join?name=u'), { onMessage: d => got.push(['a', d]) }, { messages: 4 });
  client.subscribe(r('chb-0/join?name=u'), { onMessage: d => got.push(['b', d]) }, { messages: 4 });
  ws.accept(); ws.control(hello);
  ws.control({ t: 'open', c: 1 }); ws.control({ t: 'open', c: 2 });
  owner.slow = true;
  for (let i = 0; i < 4; i++) { ws.data(1, `a${i}`); ws.data(2, `b${i}`); }
  const credits = () => ws.frames().filter(f => f.t === 'credit');
  // The client gave credit for both; only chb's went out.
  assert.deepEqual(credits().map(f => [f.c, f.m]), [[2, 2], [2, 2]]);
  assert.equal(got.length, 8);
  owner.slow = false;
  // Released: one frame with what was held.
  gate.release();
  assert.deepEqual(credits().at(-1), { t: 'credit', c: 1, n: 8, m: 4 });
  // The host's closes reach the owner with the channel's path.
  ws.control({ t: 'closed', c: 1, code: 1008, r: 'stalled' });
  assert.deepEqual(owner.closes, [['closed', 1008, r('cha-0/join?name=u')]]);
  owner.slow = true;
  ws.data(2, 'b4'); ws.data(2, 'b5');
  assert.equal(gate.withheld.size, 0, 'chb is never held');
});

test('a plain fallback never opens: the channel socket is tried again', async () => {
  let n = 0;
  const sockets = [];
  const client = new ChannelClient({ url: 'wss://app.example/channels', plain: () => 'wss://app.example/plain', random: () => 0,
    socket: (url, protocols) => { n++; if (!protocols) return new NoPlainSocket(); const w = new FakeWs(url, protocols); sockets.push(w); return w; } });
  client.subscribe(r('cha-0/join?name=u'));
  sockets[0].onerror();
  await new Promise(r => setTimeout(r, 20));
  assert.equal(client.plain, false, 'a plain socket failing proves nothing');
  assert(sockets.length >= 2, 'a new channel socket');
  assert.deepEqual(sockets.at(-1).protocols, [PROTOCOL]);
  client.close();
});

test('history: 429 and 5xx retried with the page halved, 4xx fails, a function URL asked each time', async () => {
  const answers = [{ status: 500 }, { status: 503, retry: '0' }, { status: 429 }, { status: 200, body: { head: { e: 1, n: 3 }, more: false, messages: [] } }];
  const urls = [];
  const state = { limit: 256 };
  let k = 0;
  const page = await fetchHistory({ url: () => `https://h${k++}.example/r/cha-0/history?name=u`, after: { e: 1, n: 2 }, state, sleep: async () => {}, random: () => 0,
    get: async url => { urls.push(url); const a = answers.shift(); return { ok: a.status === 200, status: a.status, headers: new Headers(a.retry ? { 'retry-after': a.retry } : {}), json: async () => a.body }; } });
  assert.deepEqual(page.head, { e: 1, n: 3 });
  assert.deepEqual(urls.map(u => new URL(u).host), ['h0.example', 'h1.example', 'h2.example', 'h3.example']);
  assert.equal(new URL(urls[0]).searchParams.get('after'), '1.2');
  assert.equal(new URL(urls[1]).searchParams.get('limit'), '128', 'halved after a 500');
  assert.equal(state.limit, 256, 'doubled back after an answer');
  await assert.rejects(fetchHistory({ url: new URL('x', 'https://app.example').href, sleep: async () => {}, get: async () => ({ ok: false, status: 404, headers: new Headers() }) }), new RegExp('404'));
  // A network failure is retried like a 5xx, without halving.
  let tries = 0;
  const s2 = { limit: 256 };
  await fetchHistory({ url: new URL('x', 'https://app.example').href, state: s2, sleep: async () => {}, random: () => 0, get: async () => { if (tries++ < 2) throw Error('refused'); return { ok: true, status: 200, json: async () => ({ head: { e: 1, n: 1 }, more: false, messages: [] }) }; } });
  assert.equal(s2.limit, 256);
});

test('only a slowed cha channel, in the slow phase itself, is exempt from completeness', () => {
  assert.equal(slowedIn('slow', { group: 'cha', everSlow: true }), true);
  assert.equal(slowedIn('slow', { group: 'chb', everSlow: false }), false, "its client's chb counts");
  assert.equal(slowedIn('slow', { group: 'cha', everSlow: false }), false);
  assert.equal(slowedIn('revoke', { group: 'cha', everSlow: true }), false, 'every phase after counts');
  assert.equal(slowedIn('post', { group: 'cha', everSlow: true }), false);
});

test("a cancelled recovery rejects: the generator ignores the rejection of an older channel's work", async () => {
  // The history request is aborted with the recovery, as fetch is.
  const receiver = new Receiver({ history: (after, signal) => new Promise((_, reject) => signal.addEventListener('abort', () => reject(Error('aborted')))) });
  const work = receiver.receive({ t: 'ready', e: 1, n: 5 }).then(() => receiver.receive({ t: 'm', e: 1, b: 0, n: 9, m: [{ a: 0, d: 'x' }] }));
  await new Promise(res => setTimeout(res, 5));
  receiver.cancel();
  await assert.rejects(work);
});
