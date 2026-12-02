import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import * as s from '../src/shard-state';
import { point, create, change, lookup } from '../src/directory-state';
import { routed, type Io } from '../src/shard-client';
import { Writer, Reader, hex, toBytes } from '../src/wire';
import { encodeListing, decodeListing, encodeMapEntry, decodeMapEntry } from '../src/kv-map-client';
const vectors = (name: string) => readFileSync(`../../crates/wasmkeep-sdk/src/shard/${name}-vectors.txt`, 'utf8').split('\n').filter(l => l && !l.startsWith('#'));
const unhex = (v: string) => Uint8Array.from(v.match(/../g) ?? [], b => parseInt(b, 16));
const hp = (v: string) => BigInt('0x' + v);
const cursor = (v: string) => v === '-' || v === 'start' ? new Uint8Array() : v === 'walked' ? s.WALKED : v === 'walk' ? new Uint8Array([1]) : unhex(v);
const hx = (n: bigint) => n.toString(16).padStart(16, '0');
for (const [i, line] of vectors('check').entries())
    test(`shared shard check vector ${i + 1}`, () => {
        const [rs, v, p, want] = line.split('|');
        const ranges: s.Range[] = rs === '-' ? [] : rs.split(';').map(r => { const [lo, hi, state] = r.split(','); return { lo: hp(lo), hi: hi === 'max' ? undefined : hp(hi), state: state === 'held' ? 'serving' : state as s.State, version: 1n, held: state === 'held' }; });
        const a = s.check(ranges, BigInt(v), hp(p));
        assert.equal(a.kind === 'serve' ? 'serve' : a.kind === 'moved' ? `moved ${a.version}` : `closed ${a.delayMs}`, want);
    });
for (const [i, line] of vectors('shape').entries())
    test(`shared shard shape vector ${i + 1}`, () => {
        const p = line.split('|');
        if (p[0] === 'route') {
            assert.equal(s.shapeShard(BigInt(p[2]), point(unhex(p[1]))), BigInt(p[3]));
            return;
        }
        assert.equal(p[0], 'shape');
        const cuts = s.shapeCuts(BigInt(p[1]));
        assert.equal(cuts.map(c => `${hx(c.lo)},${hx(c.at)},${c.shard}`).join(';'), p[2]);
        let state = create('owner', 'kv/m.0', new Uint8Array());
        for (const c of cuts)
            state = change(state, 'owner', { kind: 'split', lo: c.lo, at: c.at, target: `kv/m.${c.shard}`, meta: new Uint8Array(), expect: state.map.version, op: `${c.shard}` });
        assert.equal(state.map.entries.map(e => `${hx(e.lo)}:${e.target.split('.').at(-1)}`).join(';'), p[3]);
        for (const e of state.map.entries)
            for (const n of [e.lo, (e.hi ?? 1n << 64n) - 1n])
                assert.equal(`kv/m.${s.shapeShard(BigInt(p[1]), n)}`, lookup(state.map, n).target);
    });
for (const [i, line] of vectors('page').entries())
    test(`shared shard page vector ${i + 1}`, () => {
        const [have, c, open, seq, after, want] = line.split('|');
        assert.equal(s.pageDecision(BigInt(have), cursor(c), open === '1', BigInt(seq), cursor(after)), want);
    });
for (const [i, line] of vectors('step').entries())
    test(`shared shard step vector ${i + 1}`, () => {
        const [spec, now, facts, want] = line.split('|'), [step, round, sealed, have, c, cancel, walked, closedAt, fenceAfter, retryAt] = spec.split(',');
        const r = s.newChange('source', step as s.Step, 0n, undefined, 0n), optional = (n: string) => n === '-' ? undefined : BigInt(n);
        Object.assign(r, { round: BigInt(round), sealed: BigInt(sealed), have: optional(have), cursor: cursor(c), cancel: cancel === '1', walked: optional(walked), closedAt: optional(closedAt), fenceAfter: BigInt(fenceAfter), retryAt: BigInt(retryAt) });
        const [fits, empty] = facts.split(','), a = s.nextAction(r, BigInt(now), s.defaultConfig, fits === '1', empty === '1');
        assert.equal(typeof a === 'string' ? a : `wait ${a.wait}`, want);
    });
test('shard names, roles, coverage, malformed refusals and retry ceilings', () => {
    const n = new s.Names('kv', 'm');
    n.validate();
    assert.equal(n.shardNumber('kv/m.01'), undefined);
    assert.equal(n.shardNumber('kv/m.9223372036854775808'), undefined);
    assert.deepEqual(s.parseRole('m.3'), { kind: 'shard', map: 'm', number: 3n });
    for (const v of ['', 'm.x', 'm.1.2', 'M', 'm.-1'])
        assert.throws(() => s.parseRole(v));
    assert.throws(() => new s.Names('x/kv', 'm').validate());
    assert.throws(() => s.shapeShard(0, 0n));
    assert.throws(() => s.shapeCuts(4097));
    assert(s.coversOnce([[1n, undefined], [0n, 1n]]));
    assert(!s.coversOnce([]));
    assert(!s.coversOnce([[0n, 2n], [1n, undefined]]));
    assert(!s.coversOnce([[0n, 0n]]));
    for (const a of [{ kind: 'moved', version: s.U64_MAX }, { kind: 'closed', delayMs: 50n }] as s.Answer[]) {
        const r = s.refusal(a)!;
        assert.deepEqual(s.parseRefusal(r.status, r.body), a);
        assert.equal(s.parseRefusal(500, r.body), undefined);
    }
    assert.equal(s.parseRefusal(409, toBytes('conflict')), undefined);
    for (const step of ['copying', 'closed'] as const) {
        const r = s.newChange('source', step, 0n, undefined, 0n);
        for (let i = 0; i < 10; i++)
            [r.retryAt, r.backoff] = s.retry(r, 100n);
        assert.equal(r.backoff, step === 'closed' ? 5000n : 60000n);
    }
});
test('v1 wire bytes, exact u64, round trips, bounds and trailing data', () => {
    const a: s.Ask = { lo: 0n, hi: undefined, kind: { kind: 'split', at: 1n << 63n } };
    assert.equal(hex(s.encodeAsk(a).finish()), '00000000000000000000000000000000000000000000000000000000000000008000000000000000');
    assert.deepEqual(s.decodeAsk(new Reader(s.encodeAsk(a).finish())), a);
    const row = { point: point('k'), key: toBytes('k'), data: encodeMapEntry({ version: 9007199254740993n, value: toBytes('v'), expiresAt: 1000n }) };
    const p: s.Page = { op: 1n, lo: 0n, hi: undefined, seq: 1n, id: new Uint8Array(16), after: new Uint8Array(), end: s.WALKED, last: 2n, seal: s.u64s(8n), rows: [row], absent: [toBytes('gone')] };
    assert.deepEqual(s.decodePage(s.encodePage(p)), p);
    assert.equal(hex(s.encodeProgress({ decision: 'apply', have: 1n, cursor: s.WALKED, lastId: unhex('aabb'), sealed: 2n })), '00000000000000000000000000000001000000010200000002aabb0000000000000002');
    assert.equal(decodeMapEntry(row.data).version, 9007199254740993n);
    assert.deepEqual(decodeListing(encodeListing([[0n, undefined]], [toBytes('a')])), [[[0n, undefined]], [toBytes('a')]]);
    for (const b of [s.encodePage(p).slice(0, -1), Uint8Array.from([...s.encodePage(p), 1])])
        assert.throws(() => s.decodePage(b));
    assert.throws(() => s.decodePage(s.encodePage({ ...p, rows: Array.from({ length: 4097 }, () => row) })));
    assert.throws(() => s.decodePage(s.encodePage({ ...p, absent: Array.from({ length: 4097 }, () => row.key) })));
    assert.throws(() => s.decodeProgress(s.u64s(3n)));
    assert.throws(() => s.parseCursor(s.WALKED));
    const status: s.ShardStatus = { change: { source: true, op: 5n, request: s.u64s(1n), step: 'closed', round: 2n, lo: 0n, hi: undefined, peer: 'kv/m.1', delta: 4n, stalled: false, closedMs: 3n, reopenings: 1n, pages: 8n }, outcomes: [[s.u64s(1n), 2n, 'done']] };
    assert.deepEqual(s.decodeShardStatus(s.encodeShardStatus(status)), status);
    const g = { op: 4n, source: 'kv/m.0', target: 'kv/m.1', state: 'ended', begun: 1n, ended: 9n };
    assert.deepEqual(s.decodeKeeperStatus(s.encodeKeeperStatus({ current: g, lastEnded: 3n, changes: [g] })), { current: g, lastEnded: 3n, changes: [g] });
});
test('routed retries: stale shape, snapshot refresh, bounded waits, attempt errors never replayed', () => {
    const names = new s.Names('kv', 'm');
    let time = 0, reads = 0, sleeps = 0;
    const old = create('owner', 'kv/m.0', new Uint8Array()).map;
    const map = { ...old, version: 2n, entries: [{ ...old.entries[0], target: 'kv/m.1' }] };
    const io: Io = { nowMs: () => time, sleepMs: ms => { time += ms; sleeps++; }, random: () => 0n, entries: () => { reads++; return map; }, lookup: () => { reads++; return { entry: map.entries[0], version: map.version }; } };
    for (const route of [{ kind: 'shape', count: 1 }, { kind: 'snapshot', map: old }] as s.Route[]) {
        const snapshot = { map: old };
        let attempts = 0;
        assert.equal(routed(names, route, snapshot, 0n, 100, io, target => { attempts++; return target === 'kv/m.0' ? { refused: { kind: 'moved', version: 2n } } : { served: 'ok' }; }), 'ok');
        assert.equal(attempts, 2);
        if (route.kind === 'snapshot')
            assert.equal(snapshot.map.version, 2n);
    }
    assert.equal(sleeps, 0);
    const before = reads;
    assert.throws(() => routed(names, { kind: 'directory' }, {}, 0n, 100, io, () => ({ refused: { kind: 'closed', delayMs: 50n } })), e => e instanceof s.ShardError && e.kind === 'closed');
    assert.equal(time, 100);
    assert.equal(reads - before, 3);
    let attempts = 0;
    assert.throws(() => routed(names, { kind: 'shape', count: 1 }, {}, 0n, 100, io, () => { attempts++; throw new Error('ambiguous write'); }));
    assert.equal(attempts, 1);
    time = 0;
    assert.throws(() => routed(names, { kind: 'snapshot', map }, { map }, 0n, 50, io, () => ({ refused: { kind: 'moved', version: 1n } })));
    assert.equal(time, 50);
});
