import { test } from 'node:test';
import assert from 'node:assert/strict';
import { World, HALF, KEEPER } from './shard-model';
import { install as installHost } from './host-stub';
import { installSleep } from './shard-time-stub';
import { handleWith } from '../src/kv-mapped';
import { Client, KvError } from '../src/kv';
import { Admin } from '../src/shard-client';
import { PREFIX, decodePage, ShardError } from '../src/shard-state';
import { encodeMap, lookup, point, writeEntry } from '../src/directory-state';
import { Reader, Writer, hex, toBytes } from '../src/wire';
import type { ActorRequest } from '../src/request';
function connect(w: World): () => void {
    const now = Date.now;
    Date.now = () => Number(w.now);
    installSleep(ms => { w.now += BigInt(ms); w.step(); });
    installHost((to, req) => {
        if (to.startsWith('directory/')) {
            const body = req.path.endsWith('entries') ? encodeMap(w.directory.map) : writeEntry(new Writer().u64(w.directory.map.version), lookup(w.directory.map, new Reader(req.body).u64()!)).finish();
            return { status: 200, headers: [], body };
        }
        w.ensure(to);
        const env = w.env(to);
        const r: ActorRequest = { method: req.method, path: req.path, headers: { ...Object.fromEntries(req.headers), 'x-wasmkeep-caller': 't/driver/main' }, bytes: () => req.body, text: () => '', json: <T>() => ({}) as T };
        const response = handleWith(env, w.dir(env), r, w.config);
        assert(typeof response === 'object' && !(response instanceof Uint8Array));
        return { status: response.status ?? 200, body: typeof response.body === 'string' ? toBytes(response.body) : response.body ?? new Uint8Array(), headers: Object.entries((response.headers ?? {}) as Record<string, string>) };
    });
    return () => { Date.now = now; w.close(); };
}
test('mapped client and admin through HTTP wire: setup, routes, split/merge, CAS, expiry and listing', () => {
    const w = new World(123, 0), close = connect(w);
    try {
        const admin = new Admin('kv', 'm');
        assert.equal(admin.setup(1), 1n);
        const old = admin.entries(), stale = Client.onMap('kv', 'm').route({ kind: 'snapshot', map: old });
        for (let i = 0; i < 20; i++)
            stale.put('w' + i, 'v' + i);
        const op = admin.split(0n, HALF);
        assert(op > 0n);
        // Before the split ends every answer names shard 0 at the map's
        // first version; after it, a key of the upper half is answered by
        // the new shard under the new version (the shard's own header).
        const before = stale.lastAnswered();
        w.finish();
        assert.equal(before?.shard, 'kv/m.0');
        const upper = Array.from({ length: 20 }, (_, i) => 'w' + i).find(k => point(toBytes(k)) >= HALF)!;
        stale.get(upper);
        assert.deepEqual(stale.lastAnswered(), { shard: lookup(w.directory.map, point(toBytes(upper))).target, version: w.directory.map.version });
        assert(stale.lastAnswered()?.shard !== 'kv/m.0');
        for (const route of [{ kind: 'shape', count: 1 }, { kind: 'shape', count: 8 }, { kind: 'snapshot', map: old }, { kind: 'directory' }] as const) {
            const c = Client.onMap('kv', 'm').route(route);
            for (let i = 0; i < 20; i++)
                assert.equal(new TextDecoder().decode(c.get('w' + i)!.value), 'v' + i);
            assert.equal(c.list('w', undefined, 100).length, 20);
        }
        const v = stale.put('a', '1');
        assert.equal(typeof v, 'bigint');
        const next = stale.compareAndSet('a', v, '2');
        assert(next > v);
        assert.throws(() => stale.compareAndSet('a', v, '3'), e => e instanceof KvError && e.kind === 'conflict');
        assert(stale.deleteIf('a', next));
        assert(!stale.delete('a'));
        stale.putWith('ttl', 't', { ttlMs: 5 });
        w.now += 5n;
        assert.equal(stale.get('ttl'), undefined);
        admin.merge(HALF, 'left');
        w.finish();
        assert.equal(admin.entries().entries.length, 1);
        assert.equal(stale.list('w', undefined, 100).length, 20);
        assert.equal(admin.setup(4), 4n);
        w.finish();
        assert.equal(admin.setup(4), 4n);
        assert.equal(admin.status().keeper.current, undefined);
        // The summary is the keeper's status and the map; the sizes count
        // each shard's rows, and `status` carries the same.
        const summary = admin.summary(), sizes = admin.sizes();
        assert.deepEqual(summary.keeper, admin.status().keeper);
        assert.deepEqual(summary.map, admin.entries());
        const source = admin.source();
        assert.deepEqual([source.keeper, source.map, source.source], [summary.keeper, summary.map, undefined]);
        assert.deepEqual(sizes.map(z => z.shard), summary.map.entries.map(e => e.target));
        assert(sizes.every(z => z.rows !== undefined) && sizes.reduce((n, z) => n + z.rows!, 0n) >= 20n);
        assert.deepEqual(admin.status().shards, sizes);
        // A cancel is for the change that it names, and no other.
        const change = admin.split(0n, HALF >> 2n);
        assert.equal(admin.cancel(change - 1n), false);
        assert.equal(admin.status().keeper.current!.op, change);
        assert.equal(admin.cancel(change), true);
        w.finish();
        assert.equal(admin.cancel(change), false);
        assert.equal(admin.entries().entries.length, 4);
        const all = stale.list('w', undefined, 100);
        assert.deepEqual(stale.list('w', all[4], 3), all.slice(5, 8));
    }
    finally {
        close();
    }
});
test('mapped request authorization, birth only once, incoming hidden, wrong shard refuses and closed deadline', () => {
    const w = new World(123, 0), close = connect(w);
    try {
        const env = w.env('kv/m.0'), req: ActorRequest = { method: 'GET', path: PREFIX + 'kv/k/', headers: {}, bytes: () => new Uint8Array(), text: () => '', json: <T>() => ({}) as T };
        const status = (r: unknown) => (r as {
            status: number;
        }).status;
        assert.equal(status(handleWith(env, w.dir(env), req)), 403);
        req.headers = { 'x-wasmkeep-caller': 't/driver/main' };
        assert.equal(status(handleWith(env, w.dir(env), req, w.config, () => false)), 403);
        req.path = PREFIX + 'kv/k/zz';
        assert.equal(status(handleWith(env, w.dir(env), req)), 400);
        const c = Client.onMap('kv', 'm').route({ kind: 'shape', count: 1 }).retryFor(100);
        c.put('', 'empty');
        assert.equal(new TextDecoder().decode(c.get('')!.value), 'empty');
        // A present TTL must be a u64: refused, not stored without expiry.
        const put = (ttl: string) => status(handleWith(env, w.dir(env), { ...req, method: 'PUT', path: PREFIX + 'kv/k/' + hex(toBytes('t')), headers: { ...req.headers, 'x-wasmkeep-kv-ttl-ms': ttl }, bytes: () => toBytes('v') }));
        for (const bad of ['18446744073709551616', 'abc', '', '-1', '1.5', ' 5'])
            assert.equal(put(bad), 400, bad);
        assert.equal(c.get('t'), undefined);
        assert.equal(put('60000'), 200);
        assert.equal(c.get('t')?.expiresAt, w.now + 60000n);
        assert.equal(put('18446744073709551615'), 200);
        assert.equal(c.get('t')?.expiresAt, (1n << 63n) - 1n, 'a far expiry is still an expiry');
        env.exec("UPDATE wasmkeep_shard_ranges SET state = 'closed'");
        env.flush();
        assert.throws(() => c.get(''), e => e instanceof KvError && e.kind === 'closed');
        assert.throws(() => c.list('', undefined, 100), e => e instanceof KvError && e.kind === 'closed');
        env.exec("UPDATE wasmkeep_shard_ranges SET state = 'serving'");
        w.start({ lo: 0n, hi: undefined, kind: { kind: 'split', at: HALF } });
        w.step();
        const target = w.env('kv/m.1');
        const range = target.query('SELECT state FROM wasmkeep_shard_ranges')[0];
        if (range)
            assert.equal(range[0], 'incoming');
        assert.equal(status(handleWith(target, w.dir(target), { ...req, path: PREFIX + 'kv/k/' + hex(toBytes('')) })), 503);
        w.finish();
        w.restart('kv/m.0');
        // The model's clock is now past the far expiry above, near 2^63 ms,
        // where a number moves in steps of 2,048 ms: a 100 ms retry time is
        // spent at once, so this read gets the default one.
        assert.equal(Client.onMap('kv', 'm').route({ kind: 'shape', count: 1 }).get('')?.value.length, 5);
    }
    finally {
        close();
    }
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
