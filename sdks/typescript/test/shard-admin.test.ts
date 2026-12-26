import { test } from 'node:test';
import assert from 'node:assert/strict';
import { install as installHost } from './host-stub';
import { installSleep } from './time-stub';
import { Client, KvError } from '../src/kv';
import { Admin, boundaryStep } from '../src/shard-client';
import { Names, PREFIX, ShardError } from '../src/shard-state';
import type { Map } from '../src/directory-state';
import { Writer, hex, toBytes } from '../src/wire';
const hp = (v: string) => BigInt('0x' + v);
function spanOf(s: string): [
    bigint,
    bigint | undefined
] {
    const [lo, hi] = s.split('-');
    return [hp(lo), hi === 'max' ? undefined : hp(hi)];
}
function entriesOf(names: Names, spec: string): Map {
    return { version: 1n, entries: spec.split(',').map(e => { const [span, n] = e.split(':'), [lo, hi] = spanOf(span); return { lo, hi, target: names.shard(BigInt(n)), version: 1n, meta: new Uint8Array() }; }) };
}
const HALF = 1n << 63n;
/** The directory's answer: this map. */
function published(map: Map): Uint8Array {
    const w = new Writer().u64(map.version).u64(map.entries.length);
    for (const e of map.entries)
        w.u64(e.lo).u64(e.hi === undefined ? 0 : 1).u64(e.hi ?? 0n).bytes(toBytes(e.target)).u64(e.version).bytes(e.meta);
    return w.finish();
}
/** A keeper's status, with this change under way. */
function keeperAt(op: bigint | undefined, last: bigint): Uint8Array {
    const w = new Writer().u64(op === undefined ? 0 : 1);
    if (op !== undefined)
        w.u64(op).bytes(toBytes('kv/m.0')).bytes(toBytes('kv/m.1')).bytes(toBytes('granted')).u64(100).u64(0);
    return w.u64(last).u64(0).finish();
}
test('a summary asks no shard; the status is the summary, the source and the sizes; a cancel names its change', () => {
    const names = new Names('kv', 'm'), map = entriesOf(names, '0-8000000000000000:0,8000000000000000-max:1');
    const view = new Writer().u64(0).u64(2).u64(7).u64(6).u64(1).u64(0).u64(0).u64(0).bytes(toBytes('serving')).u64(0).u64(2).u64(4).u64(31).u64(0).finish();
    const missing = { status: 404, body: toBytes('not a shard path\n') }, ok = (body: Uint8Array) => ({ status: 200, body });
    const answers: Record<string, { status: number; body: Uint8Array }> = {
        'directory/shard:m entries': ok(published(map)), 'kv/m status': ok(keeperAt(7n, 6n)), 'kv/m policy': missing,
        'kv/m.0 inspect': ok(view), 'kv/m.1 inspect': missing, 'kv/m.0 status': ok(new Writer().u64(0).u64(0).finish()), 'kv/m.0 cancel': ok(toBytes('cancelling')),
    };
    let asked: string[] = [];
    installHost((to, req) => {
        asked.push(`${to} ${req.path.split('/').at(-1)}`);
        const a = answers[asked.at(-1)!];
        assert(a, asked.at(-1));
        return { ...a, headers: [] };
    });
    const during = <T>(f: () => T, ...calls: string[]): T => { asked = []; const v = f(); assert.deepEqual(asked, calls); return v; };
    const admin = new Admin('kv', 'm'), entries = 'directory/shard:m entries';
    const s = during(() => admin.summary(), 'kv/m status', entries, 'kv/m policy');
    assert.equal(s.keeper.current!.op, 7n);
    assert.deepEqual(s.map, map);
    assert.equal(s.auto.state.state, 'off', 'a keeper without a policy');
    const source = during(() => admin.source(), 'kv/m status', 'kv/m.0 status', entries);
    assert.deepEqual([source.keeper, source.map, source.source], [s.keeper, map, { change: undefined, outcomes: [] }]);
    const sizes = during(() => admin.sizes(), entries, 'kv/m.0 inspect', 'kv/m.1 inspect');
    assert.deepEqual(sizes, [{ shard: 'kv/m.0', rows: 3n, bytes: 30n }, { shard: 'kv/m.1', rows: undefined, bytes: undefined }]);
    assert.deepEqual(admin.status(), { keeper: s.keeper, source: source.source, shards: sizes });
    assert.equal(during(() => admin.cancel(6n), 'kv/m status'), false);
    assert.equal(during(() => admin.cancel(7n), 'kv/m status', 'kv/m.0 cancel'), true);
});
test('a split and a merge go to the shard that has the range, and answer with their number', () => {
    const names = new Names('kv', 'm'), map = entriesOf(names, '0-8000000000000000:0,8000000000000000-max:1');
    const request = new Uint8Array([0, 1]), asks: string[] = [];
    // The first look at the shard comes before the keeper has granted the change.
    let looks = 0;
    installSleep(() => { });
    installHost((to, req) => {
        const op = req.path.split('/').at(-1);
        if (op === 'entries')
            return { status: 200, headers: [], body: published(map) };
        if (op === 'start') {
            asks.push(`${to} ${hex(req.body)}`);
            looks = 0;
            return { status: 200, headers: [], body: new Writer().bytes(request).finish() };
        }
        const w = new Writer().u64(0);
        if (looks++ > 0)
            w.u64(1).bytes(request).u64(10).bytes(toBytes(asks.length === 3 ? 'refused: busy' : 'done'));
        else
            w.u64(0);
        return { status: 200, headers: [], body: w.finish() };
    });
    const admin = new Admin('kv', 'm'), ask = (...ns: (number | bigint)[]) => { const w = new Writer(); ns.forEach(n => w.u64(n)); return hex(w.finish()); };
    assert.equal(admin.split(0n, HALF >> 1n), 9n);
    assert.equal(admin.merge(HALF, 'left'), 9n);
    assert.throws(() => admin.merge(HALF, 'right'), e => e instanceof ShardError && e.kind === 'busy');
    assert.deepEqual(asks, [`kv/m.0 ${ask(0, 1, HALF, 0, HALF >> 1n)}`, `kv/m.1 ${ask(HALF, 0, 0, 1, 0)}`, `kv/m.1 ${ask(HALF, 0, 0, 1, 1)}`]);
    assert.throws(() => admin.split(0n, HALF), e => e instanceof ShardError && e.kind === 'invalid');
    assert.throws(() => admin.split(5n, HALF), e => e instanceof ShardError && e.kind === 'refused');
});
test('what 0.22 took from the admin says what to call', () => {
    const admin = new Admin('kv', 'm') as unknown as Record<string, () => void>;
    for (const name of ['check', 'repair', 'advice', 'clearAside'])
        assert.throws(() => admin[name](), new RegExp(`shard\\.Admin\\.${name} went in 0\\.22: .*map-operator\\.wasm.*shard\\.Operator`));
});
test('a boundary moves by a split then a merge', () => {
    const names = new Names('kv', 'm');
    const [a, b, c] = [0, 1, 2].map(n => names.shard(n));
    const step = (spec: string, last: [string, string] | undefined, lo: bigint, at: bigint) => boundaryStep(entriesOf(names, spec), last, lo, at);
    // Left: move the boundary at 8 to 4. Shard 0 gives [4,8) to a new
    // shard, which then gives it to its right neighbour.
    assert.deepEqual(step('0-8:0,8-max:1', undefined, 0n, 4n), { kind: 'split', lo: 0n, at: 4n });
    assert.deepEqual(step('0-4:0,4-8:2,8-max:1', [a, c], 0n, 4n), { kind: 'merge', lo: 4n, keep: 'right' });
    assert.deepEqual(step('0-4:0,4-max:1', [c, b], 0n, 4n), { kind: 'done' });
    assert.deepEqual(step('0-4:0,4-max:1', undefined, 0n, 4n), { kind: 'done' });
    // Right: move it to c. Shard 1 gives [c,max) to a new shard, then gives
    // [8,c) to its left neighbour.
    assert.deepEqual(step('0-8:0,8-max:1', undefined, 0n, 0xcn), { kind: 'split', lo: 8n, at: 0xcn });
    assert.deepEqual(step('0-8:0,8-c:1,c-max:2', [b, c], 0n, 0xcn), { kind: 'merge', lo: 8n, keep: 'left' });
    assert.deepEqual(step('0-c:0,c-max:2', [b, a], 0n, 0xcn), { kind: 'done' });
    // A split of the last entry is never the first half of a move: its new
    // entry has no right neighbour.
    assert.deepEqual(step('0-8:0,8-max:2', [a, c], 0n, 8n), { kind: 'done' });
    // Refused: no entry at lo; the last entry; at outside (lo, next end].
    assert.throws(() => step('0-8:0,8-c:1,c-max:2', undefined, 1n, 4n), e => e instanceof ShardError && e.kind === 'refused');
    for (const [lo, at] of [[0xcn, 0xdn], [0n, 0n], [0n, 0xdn]])
        assert.throws(() => step('0-8:0,8-c:1,c-max:2', undefined, lo, at), e => e instanceof ShardError && e.kind === 'invalid', `${lo} ${at}`);
});
test('mapped client never retries transport errors, conditional conflicts or untagged 503', () => {
    let calls = 0;
    const c = Client.onMap('kv', 'm').route({ kind: 'shape', count: 1 });
    for (const status of [409, 503]) {
        calls = 0;
        installHost(() => { calls++; return { status, body: toBytes('host failure'), headers: [] }; });
        assert.throws(() => c.put('k', 'v'), e => e instanceof KvError);
        assert.equal(calls, 1);
    }
    calls = 0;
    installHost(() => { calls++; throw { payload: { tag: 'timeout' } }; });
    assert.throws(() => c.put('k', 'v'), e => e instanceof KvError && e.kind === 'call');
    assert.equal(calls, 1);
});

test('mapped errors preserve Rust categories for directory failure and malformed shard replies', () => {
    let calls = 0;
    installHost(() => { calls++; return { status: 503, body: toBytes('directory down'), headers: [] }; });
    assert.throws(() => Client.onMap('kv', 'm').get('k'), e => e instanceof KvError && e.kind === 'call');
    assert.equal(calls, 1);
    assert.throws(() => new Admin('kv', 'm').entries(), e => e instanceof ShardError && e.kind === 'call');
    installHost(() => ({ status: 200, body: new Uint8Array(), headers: [] }));
    assert.throws(() => Client.onMap('kv', 'm').route({ kind: 'shape', count: 1 }).get('k'), e => e instanceof KvError && e.kind === 'refused' && e.status === 200);
    assert.throws(() => Client.onMap('kv', 'INVALID').list('', undefined, 1), e => e instanceof KvError && e.kind === 'call');
});
/** Answers `calls` instead of the actors, in turn, and notes what was asked. */
function scripted(calls: [string, number, Uint8Array][]): { asked: string[]; close: () => void } {
    const asked: string[] = [], now = Date.now;
    let at = now();
    Date.now = () => at;
    installSleep(ms => { at += ms; });
    installHost((to, req) => {
        asked.push(`${req.path.slice(PREFIX.length)} ${to} ${hex(req.body)}`);
        const next = calls.shift();
        assert(next && req.path === PREFIX + next[0], `asked ${asked.at(-1)}, expected ${next?.[0]}`);
        return { status: next[1], headers: [], body: next[2] };
    });
    return { asked, close: () => { Date.now = now; } };
}
test('a map that looks new is set up only with its first shard\'s word (ADR 0058)', () => {
    const u = (n: number) => new Writer().u64(n).finish(), text = (s: string) => toBytes(s + '\n');
    const ask = text('ask the first shard whether the map has lived, then set up again with its answer: an SDK from 0.19 does so by itself');
    const body = hex(new Writer().u64(1).bytes(toBytes('directory')).finish());
    // What shard 0 says, and the word that the keeper then gets.
    for (const [status, said, word] of [[200, u(0), 0], [200, u(1), 1], [404, new Uint8Array(), 1]] as [number, Uint8Array, number][]) {
        const s = scripted([['setup', 409, ask], ['lived', status, said], ['setup', 200, u(1)]]);
        try {
            assert.equal(new Admin('kv', 'm').setup(1), 1n);
            assert.deepEqual(s.asked, [`setup kv/m ${body}`, 'lived kv/m.0 ', `setup kv/m ${body}${hex(u(word))}`]);
        }
        finally { s.close(); }
    }
    // Set up already: nobody is asked, and an older keeper is sent nothing new.
    let s = scripted([['setup', 200, u(1)]]);
    try {
        assert.equal(new Admin('kv', 'm').setup(1), 1n);
        assert.deepEqual(s.asked, [`setup kv/m ${body}`]);
    }
    finally { s.close(); }
    // Shard 0 does not answer: said so, and the keeper is not asked again.
    s = scripted([['setup', 409, ask], ['lived', 503, text('not yet')]]);
    try {
        assert.throws(() => new Admin('kv', 'm').setup(1), e => e instanceof ShardError && e.kind === 'call');
        assert.equal(s.asked.length, 2);
    }
    finally { s.close(); }
});
