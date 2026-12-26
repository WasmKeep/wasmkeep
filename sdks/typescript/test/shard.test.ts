import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import * as s from '../src/shard-state';
import { point, lookup, type Map } from '../src/directory-state';
import { routed, answerError, type Io, type Attempt } from '../src/shard-client';
import { defaultPolicy, policyShape, policyCheck, decodeAutoStatus } from '../src/shard-auto';
import { decodeShardView, shardViewSize } from '../src/shard-view';
import { Writer, Reader, hex, toBytes } from '../src/wire';
import { decodeListing, decodeMapEntry, mappedGet, mappedPut, mappedDelete } from '../src/kv-map-client';
import { KvError } from '../src/kv';
const vectors = (name: string) => readFileSync(`../../crates/wasmkeep-sdk/src/shard/${name}-vectors.txt`, 'utf8').split('\n').filter(l => l && !l.startsWith('#'));
const unhex = (v: string) => Uint8Array.from(v.match(/../g) ?? [], b => parseInt(b, 16));
const hp = (v: string) => BigInt('0x' + v);
const hx = (n: bigint) => n.toString(16).padStart(16, '0');
/** A map of one shard, and `cuts` more. */
function mapOf(cuts = 0): Map {
    const map: Map = { version: 1n, entries: [{ lo: 0n, hi: undefined, target: 'kv/m.0', version: 1n, meta: new Uint8Array() }] };
    for (let n = 1; n <= cuts; n++) {
        const [lo, at] = s.widestCut(map)!, i = map.entries.findIndex(e => e.lo === lo), e = map.entries[i];
        map.entries.splice(i, 1, { ...e, hi: at }, { ...e, lo: at, target: `kv/m.${n}` });
    }
    return map;
}
/** A shard's refusal, as `check` decides it. */
const refusal = (tag: string, n: bigint) => new Writer().bytes(toBytes(tag)).u64(n).finish();
// A shard decides; a client reads the outcome.
for (const [i, line] of vectors('check').entries())
    test(`shared shard check vector ${i + 1}`, () => {
        const want = line.split('|')[3], [tag, n] = want.split(' ');
        if (want === 'serve')
            return;
        const a = s.parseRefusal(tag === 'moved' ? 409 : 503, refusal(tag, BigInt(n)));
        assert.equal(a?.kind === 'moved' ? `moved ${a.version}` : a?.kind === 'closed' ? `closed ${a.delayMs}` : a?.kind, want);
        assert.equal(s.parseRefusal(tag === 'moved' ? 503 : 409, refusal(tag, BigInt(n))), undefined);
    });
for (const [i, line] of vectors('shape').entries())
    test(`shared shard shape vector ${i + 1}`, () => {
        const p = line.split('|');
        if (p[0] === 'route') {
            assert.equal(s.shapeShard(BigInt(p[2]), point(unhex(p[1]))), BigInt(p[3]));
            return;
        }
        assert.equal(p[0], 'shape');
        const count = Number(p[1]), map = mapOf(count - 1);
        const cuts = Array.from({ length: count - 1 }, (_, i) => [...s.widestCut(mapOf(i))!, i + 1] as const);
        assert.equal(cuts.map(([lo, at, n]) => `${hx(lo)},${hx(at)},${n}`).join(';'), p[2]);
        assert.equal(map.entries.map(e => `${hx(e.lo)}:${e.target.split('.').at(-1)}`).join(';'), p[3]);
        for (const e of map.entries)
            for (const n of [e.lo, (e.hi ?? 1n << 64n) - 1n])
                assert.equal(`kv/m.${s.shapeShard(count, n)}`, lookup(map, n).target);
    });
test('shard names, coverage and malformed refusals', () => {
    const n = new s.Names('kv', 'm');
    n.validate();
    assert.equal(n.shardNumber('kv/m.01'), undefined);
    assert.equal(n.shardNumber('kv/m.9223372036854775808'), undefined);
    assert.throws(() => new s.Names('x/kv', 'm').validate());
    assert.throws(() => s.shapeShard(0, 0n));
    assert.throws(() => s.checkShape(4097));
    assert(s.coversOnce([[1n, undefined], [0n, 1n]]));
    assert(!s.coversOnce([]));
    assert(!s.coversOnce([[0n, 2n], [1n, undefined]]));
    assert(!s.coversOnce([[0n, 0n]]));
    assert.deepEqual(s.parseRefusal(409, refusal('moved', s.U64_MAX)), { kind: 'moved', version: s.U64_MAX });
    assert.equal(s.parseRefusal(500, refusal('moved', s.U64_MAX)), undefined);
    assert.equal(s.parseRefusal(409, toBytes('conflict')), undefined);
});
test('routed retries: stale shape, snapshot refresh, bounded waits, attempt errors never replayed', () => {
    const names = new s.Names('kv', 'm');
    let time = 0, reads = 0, sleeps = 0;
    const old = mapOf();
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

// ---------------------------------------------------------------- the v1 wire

const range = (lo: bigint, hi?: bigint) => `${lo.toString(16)}-${hi === undefined ? 'max' : hi.toString(16)}`;
const utf8 = (b: Uint8Array) => new TextDecoder().decode(b);
const granted = (g: s.Granted) => `${g.op},${g.source},${g.target},${g.state},${g.begun},${g.ended ?? '-'}`;
/** What this SDK reads from `body`, as wire-vectors.txt writes it; `undefined` for a
 * request, which a shard or the keeper reads. */
function wireDecoded(message: string, body: Uint8Array): string | undefined {
    const [name, arg] = message.split(':');
    switch (name) {
        case 'refusal': {
            const a = s.parseRefusal(Number(arg), body);
            return !a ? 'none' : a.kind === 'moved' ? `moved ${a.version}${a.hint === undefined ? '' : ' ' + a.hint}` : a.kind === 'closed' ? `closed ${a.delayMs}` : 'serve';
        }
        case 'entry': { const e = decodeMapEntry(body); return `${e.version},${e.expiresAt ?? '-'},${utf8(e.value)}`; }
        case 'listing': { const [rs, keys] = decodeListing(body); return `${rs.map(([lo, hi]) => range(lo, hi)).join(',')};${keys.map(utf8).join(',')}`; }
        // A PUT's or DELETE's 200, the keeper's setup 200: one number.
        case 'version': return s.num(new Reader(body)).toString();
        case 'ask': case 'cancel': case 'keeper-setup': case 'keeper-raise': case 'repair': return undefined;
        case 'start-reply': return hex(s.bytes(new Reader(body)));
        case 'keeper-status': { const k = s.decodeKeeperStatus(body); return `current=${k.current ? granted(k.current) : '-'};last=${k.lastEnded};changes=${k.changes.map(granted).join(';')}`; }
        case 'keeper-status-0.19': {
            const k = s.decodeKeeperStatus(body), n = k.note ?? { kind: 'older' as const };
            const note = n.kind === 'open' ? `open ${n.change.op} ${range(n.change.lo, n.change.hi)} ${n.change.source} ${n.change.target}` : n.kind === 'unknown' ? `unknown ${n.op ?? '-'}` : n.kind;
            return `unconfirmed=${k.unconfirmed ? 1 : 0};note=${note};directory=${k.directory ?? '-'};keeper=${k.incarnation ?? '-'}`;
        }
        case 'shard-status': {
            const st = s.decodeShardStatus(body), c = st.change;
            const change = c ? [c.source ? 'source' : 'target', c.op ?? '-', hex(c.request), c.step, c.round, range(c.lo, c.hi), c.peer, c.delta, c.stalled ? 1 : 0, c.closedMs, c.reopenings, c.pages].join(',') : '-';
            return `change=${change};outcomes=${st.outcomes.map(([r, op, res]) => `${hex(r)},${op ?? '-'},${res}`).join(';')}`;
        }
        case 'inspect': {
            const v = decodeShardView(body), n = (x?: bigint) => x === undefined ? '-' : `${x}`;
            const ranges = v.ranges.map(r => `${range(r.lo, r.hi)}:${r.state}:${r.held ? 1 : 0}:${r.version}:${n(r.rows)}:${n(r.bytes)}`).join(',');
            const c = v.change, change = c ? [c.source ? 'source' : 'target', n(c.op), c.step, c.kind, range(c.lo, c.hi), c.peer, c.round, c.sealed].join(',') : '-';
            return `held=${v.held ? 1 : 0};version=${v.version};seen=${v.seen};ended=${v.ended};ranges=${ranges};change=${change}`;
        }
        default: throw new Error(`unknown message ${message}`);
    }
}
test('shared shard wire vectors: the v1 bytes, trailing bytes ignored, short bodies refused, the hint', () => {
    const lines = vectors('wire');
    assert(lines.length > 40);
    // Rule 3: the first line of a message is the bytes this SDK writes.
    const ask = s.encodeAsk({ lo: 0n, hi: undefined, kind: { kind: 'split', at: 1n << 63n } }).finish();
    assert.equal(lines.find(l => l.startsWith('ask|'))!.split('|')[1], hex(ask));
    let read = 0;
    for (const line of lines) {
        const [message, body, want] = line.split('|');
        let got: string | undefined;
        try {
            got = wireDecoded(message, unhex(body));
        }
        catch (e) {
            assert(e instanceof s.ShardError && e.kind === 'invalid', `${line}: ${e}`);
            got = 'invalid';
        }
        if (got === undefined)
            continue;
        read++;
        assert.equal(got, want, line);
    }
    assert(read > 30);
});
test('shared vectors of 0.19: a keeper that was put back says so, until its map is repaired', () => {
    const lines = vectors('wire-019').filter(l => l.startsWith('keeper-status-0.19|'));
    assert(lines.length > 1);
    for (const line of lines) {
        const [message, body, want] = line.split('|');
        assert.equal(wireDecoded(message, unhex(body)), want, line);
    }
});
test('the size of a shard is over its ranges, and none if its store does not count', () => {
    const range = (rows: bigint | undefined, bytes: bigint | undefined) => ({ lo: 0n, hi: undefined, state: 'serving' as const, held: false, version: 1n, rows, bytes });
    const view = (...ranges: ReturnType<typeof range>[]) => ({ held: false, version: 1n, seen: 0n, ended: 0n, ranges, change: undefined });
    assert.deepEqual(shardViewSize(view(range(2n, 10n), range(3n, 7n))), [5n, 17n]);
    assert.equal(shardViewSize(view(range(2n, 10n), range(3n, undefined))), undefined);
});
test('shared shard client vectors: admin errors, refusals against answers, the hint', () => {
    const names = new s.Names('kv', 'users');
    for (const line of vectors('client')) {
        const p = line.split('|');
        if (p[0] === 'admin') {
            const err = answerError(Number(p[1]), toBytes(p[2]));
            assert.equal(err.kind, p[3], line);
        }
        else if (p[0] === 'kv') {
            const status = Number(p[2]), body = p[3].startsWith('hex:') ? unhex(p[3].slice(4)) : toBytes(p[3]);
            const a = s.parseRefusal(status, body);
            let got: string;
            if (a)
                got = a.kind === 'moved' ? 'follow' : 'wait';
            else
                try {
                    const r = p[1] === 'get' ? mappedGet(status, body) : p[1] === 'put' ? mappedPut(status, body) : mappedDelete(status, body);
                    got = r === undefined ? 'absent' : 'served';
                }
                catch (e) {
                    assert(e instanceof KvError, `${line}: ${e}`);
                    got = e.kind;
                }
            assert.equal(got, p[4], line);
        }
        else if (p[0] === 'budget') {
            // The retry time is never overrun, whatever the refusal: Shape(2)
            // over a map of two shards; the clock moves by sleeps and by
            // what an attempt takes.
            let now = 0, attempts = 0;
            const entry = (lo: bigint, hi: bigint | undefined, n: number) => ({ lo, hi, target: names.shard(n), version: 2n, meta: new Uint8Array() });
            const map = { version: 2n, entries: [entry(0n, 1n << 63n, 0), entry(1n << 63n, undefined, 1)] };
            const io: Io = { nowMs: () => now, sleepMs: ms => { now += ms; }, random: () => 0n, lookup: q => ({ entry: lookup(map, q), version: 2n }), entries: () => map };
            const replies = p[2].split(';').filter(r => r);
            let got: string;
            try {
                routed(names, { kind: 'shape', count: 2 }, {}, 0n, Number(p[1]), io, () => {
                    attempts++;
                    const reply = replies.shift();
                    if (reply === undefined)
                        return { served: 1 };
                    const [answer, took] = reply.split('+');
                    now += Number(took ?? 0);
                    const f = answer.split(':');
                    return f[0] === 'closed'
                        ? { refused: { kind: 'closed', delayMs: BigInt(f[1]) } }
                        : { refused: f[2] === undefined ? { kind: 'moved', version: BigInt(f[1]) } : { kind: 'moved', version: BigInt(f[1]), hint: f[2] } };
                });
                got = 'served';
            }
            catch (e) {
                assert(e instanceof s.ShardError && e.kind === 'closed', `${line}: ${e}`);
                got = 'closed';
            }
            assert.deepEqual([String(attempts), got], [p[3], p[4]], line);
        }
        else {
            assert.equal(p[0], 'hint');
            assert.equal(s.followsHint(names, p[1], p[2]), p[3] === 'follow', line);
        }
    }
});
test('routed: a hint is followed once, is advice, and outside the map is ignored', () => {
    const names = new s.Names('kv', 'users');
    const map = { version: 1n, entries: [{ ...mapOf().entries[0], target: 'kv/users.0' }] };
    const run = (script: [string, Attempt<string>][]) => {
        let reads = 0;
        const called: string[] = [];
        const io: Io = { nowMs: () => 0, sleepMs: () => { }, random: () => 0n, entries: () => { reads++; return map; }, lookup: () => { reads++; return { entry: map.entries[0], version: map.version }; } };
        const r = routed(names, { kind: 'shape', count: 8 }, {}, (1n << 64n) - 1n, 100, io, target => {
            called.push(target);
            const [want, reply] = script.shift()!;
            assert.equal(target, want);
            return reply;
        });
        return { r, called, reads };
    };
    const moved = (hint?: string): Attempt<string> => ({ refused: hint === undefined ? { kind: 'moved', version: 4n } : { kind: 'moved', version: 4n, hint } });
    assert.deepEqual(run([['kv/users.7', moved('kv/users.9')], ['kv/users.9', { served: 'a' }]]), { r: 'a', called: ['kv/users.7', 'kv/users.9'], reads: 0 });
    assert.deepEqual(run([['kv/users.7', moved('kv/users.9')], ['kv/users.9', moved('kv/users.7')], ['kv/users.0', { served: 'b' }]]), { r: 'b', called: ['kv/users.7', 'kv/users.9', 'kv/users.0'], reads: 1 });
    for (const hint of ['other/users.3', 'kv/users.7', 'kv/users', 'kv/people.1'])
        assert.deepEqual(run([['kv/users.7', moved(hint)], ['kv/users.0', { served: 'c' }]]), { r: 'c', called: ['kv/users.7', 'kv/users.0'], reads: 1 });
});
test('a policy that could flap is refused; the status is read', () => {
    assert.equal(policyCheck(defaultPolicy()), undefined);
    assert.equal(policyShape({ ...defaultPolicy(), mergeBelow: 40n << 20n }) !== undefined, true);
    const small = { ...defaultPolicy(), intervalMs: 40n, splitAbove: 600n, mergeBelow: 300n, gapMs: 40n };
    assert.equal(policyShape(small), undefined);
    assert.equal(policyCheck(small) !== undefined, true);
    const w = new Writer().u64(2).bytes(toBytes('one key')).bytes(toBytes('kv/m.0 0')).u64(7).u64(1);
    for (const n of Object.values(defaultPolicy()))
        w.u64(n as bigint);
    assert.deepEqual(decodeAutoStatus(w.u64(5).bytes(toBytes('idle')).finish()), { state: { state: 'stopped', reason: 'one key', line: 'kv/m.0 0', at: 7n }, policy: defaultPolicy(), lastAt: 5n, found: 'idle' });
});
test("the most shards of a policy are a map's most", () => {
    for (const n of [64n, 65n, 4096n])
        assert.equal(policyShape({ ...defaultPolicy(), maxShards: n }), undefined, `${n}`);
    assert.equal(policyShape({ ...defaultPolicy(), maxShards: 4097n }), 'max_shards must be 1 to 4096');
    assert(policyShape({ ...defaultPolicy(), maxShards: 0n }) !== undefined);
});
