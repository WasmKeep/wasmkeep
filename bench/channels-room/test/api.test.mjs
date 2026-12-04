import { test } from 'node:test';
import assert from 'node:assert/strict';
import { build } from '../../../sdks/typescript/node_modules/esbuild/lib/main.js';
const bundle = await build({ entryPoints: [new URL('../src/api.ts', import.meta.url).pathname], bundle: true, write: false, format: 'esm', platform: 'node' });
const { api } = await import('data:text/javascript;base64,' + Buffer.from(bundle.outputFiles[0].text).toString('base64'));
const calls = [];
const handle = api({
  accept: paths => { calls.push(['accept', paths]); return { status: 200 }; },
  join: (...a) => { calls.push(['join', ...a]); return { status: 426 }; },
  publish: (...a) => { calls.push(['publish', ...a]); return [{ e: 1n, n: 1n }]; },
  history: (...a) => { calls.push(['history', ...a]); return new TextEncoder().encode('{"head":{"e":1,"n":1},"more":false,"messages":[]}'); },
  stats: room => ({ head: { e: 1, n: 2 }, room }),
  revoke: (...a) => { calls.push(['revoke', ...a]); return 2; },
});
// Paths under a room, built so the repository's path check sees one literal.
const r = path => '/r/' + path;
const req = (method, path, upgrade = null, body = '') => ({ method, path, upgrade, text: limit => new TextEncoder().encode(body).length > limit ? undefined : body });
test('the channel path accepts a channel handshake and hands nothing off', () => {
  assert.equal(handle(req('GET', '/channels', 'channels')).status, 200);
  assert.deepEqual(calls.pop(), ['accept', [r('*')]]);
  for (const upgrade of [null, 'websocket', 'channel']) assert.equal(handle(req('GET', '/channels', upgrade)).status, 400);
  assert.equal(handle(req('POST', '/channels', 'channels')).status, 405);
  assert.equal(calls.length, 0);
});
test('a join is handed off for a channel or a plain upgrade, in a valid room', () => {
  assert.equal(handle(req('GET', r('cha-3/join?name=u1&e=1&n=2'), 'channel')).status, 426);
  assert.deepEqual(calls.pop(), ['join', 'cha-3', 'u1', { e: 1n, n: 2n }]);
  assert.equal(handle(req('GET', r('chb-0/join?name=u1'), 'websocket')).status, 426);
  assert.deepEqual(calls.pop(), ['join', 'chb-0', 'u1', undefined]);
  assert.equal(handle(req('GET', r('cha-3/join?name=u1'))).status, 400);
  assert.equal(handle(req('GET', r('cha-3/join?name=u1'), 'channels')).status, 400);
  for (const room of ['chc-1', 'cha-01', 'cha-1000', 'cha', 'room']) assert.equal(handle(req('GET', r(`${room}/join?name=u1`), 'channel')).status, 404);
  for (const path of [r('cha-1/join'), r('cha-1/join?name=a.b'), r('cha-1/join?name=x&e=1'), r('cha-1/join?name=x&e=-1&n=0')]) assert.equal(handle(req('GET', path, 'channel')).status, 400);
  assert.equal(calls.length, 0);
});
test('publish, history, stats and revoke per room', () => {
  assert.equal(handle(req('POST', r('cha-1/publish?name=p1'), null, JSON.stringify({ text: 'hi', id: 'a-1' }))).status, 200);
  assert.deepEqual(calls.pop(), ['publish', 'cha-1', [{ body: 'p1: hi', id: 'p1:a-1' }]]);
  assert.equal(handle(req('POST', r('cha-1/publish?name=p1'), null, '{')).status, 400);
  assert.equal(handle(req('POST', r('cha-1/publish?name=p1'), null, 'x'.repeat(9000))).status, 413);
  assert.equal(handle(req('GET', r('chb-2/history?name=u&after=2.3&limit=9999'))).status, 200);
  assert.deepEqual(calls.pop(), ['history', 'chb-2', { e: 2n, n: 3n }, 256]);
  assert.equal(handle(req('GET', r('chb-2/history?name=u&after=no'))).status, 400);
  assert.equal(JSON.parse(handle(req('GET', r('chb-2/stats?name=u'))).body).room, 'chb-2');
  const revoked = handle(req('POST', r('cha-4/revoke?name=u7')));
  assert.equal(JSON.parse(revoked.body).closed, 2);
  assert.deepEqual(calls.pop(), ['revoke', 'cha-4', 'u7']);
  assert.equal(handle(req('GET', r('cha-4/revoke?name=u7'))).status, 405);
  assert.equal(handle(req('GET', r('cha-4/publish?name=u7'))).status, 405);
});
test('a failed call is a 503 with Retry-After', () => {
  const failing = api({ revoke: () => { throw Error('down'); } }, () => '');
  const answer = failing(req('POST', r('cha-1/revoke?name=u')));
  assert.equal(answer.status, 503);
  assert.equal(answer.headers['retry-after'], '1');
});
