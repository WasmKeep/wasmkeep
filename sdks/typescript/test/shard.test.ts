import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import * as s from '../src/shard-state';
import { point, create, change, lookup } from '../src/directory-state';
import { routed, answerError, type Io, type Attempt } from '../src/shard-client';
import { decodeKeeperSetup, holds } from '../src/shard-keeper';
import { decide, nextCounts, middleOf, decisionText, defaultPolicy, policyShape, policyCheck, decodeAutoStatus, encodeAutoStatus, type Sized, type PairCount } from '../src/shard-auto';
import { decodeCancel } from '../src/shard-change';
import { refuseIn, pt, heldAnswer, type Db } from '../src/shard-node';
import { decodeShardView, encodeShardView } from '../src/shard-restore';
import { decodeStep, encodeStep, encodeRaise, stepText } from '../src/shard-repair';
import { Writer, Reader, hex, toBytes } from '../src/wire';
import { encodeListing, decodeListing, encodeMapEntry, decodeMapEntry, mappedGet, mappedPut, mappedDelete } from '../src/kv-map-client';
import { KvError } from '../src/kv';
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
        const [have, c, open, seq, after, want, kept, round] = line.split('|');
        const older = kept !== undefined && s.olderRound(BigInt(kept), round === '-' ? undefined : BigInt(round));
        assert.equal(older ? 'refuse' : s.pageDecision(BigInt(have), cursor(c), open === '1', BigInt(seq), cursor(after)), want);
    });
test('#686: a page and its answer carry the round after the fields of 0.16', () => {
    const page: s.Page = { op: 3n, lo: 1n << 63n, seq: 4n, id: new Uint8Array(16).fill(7), after: s.WALKED, end: s.WALKED, last: 0n, seal: new Uint8Array(), rows: [], absent: [toBytes('k')], round: 2n };
    const body = s.encodePage(page);
    assert.deepEqual(s.decodePage(body), { ...page, hi: undefined });
    const old = s.encodePage({ ...page, round: undefined });
    assert.deepEqual(body.slice(0, body.length - 8), old);
    assert.equal(s.decodePage(old).round, undefined);
    for (const bad of [{ ...page, round: 0n }, { ...page, last: 1n }])
        assert.throws(() => s.decodePage(s.encodePage(bad)));
    assert.equal(s.decodePage(s.encodePage({ ...page, last: 2n })).last, 2n);
    const p: s.Progress = { decision: 'refuse', have: 9n, cursor: s.WALKED, lastId: new Uint8Array(16).fill(1), sealed: 0n, round: 5n };
    assert.deepEqual(s.decodeProgress(s.encodeProgress(p)), p);
    const before = { ...p, round: undefined };
    assert.equal(s.decodeProgress(s.encodeProgress(before)).round, undefined);
});
for (const [i, line] of vectors('step').entries())
    test(`shared shard step vector ${i + 1}`, () => {
        if (line.startsWith('gap|')) {
            const [, times, next] = line.split('|'), [started, ended] = times.split(',');
            assert.equal(s.pageGap(BigInt(started), BigInt(ended)), BigInt(next));
            return;
        }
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
    assert.throws(() => s.decodePage(s.encodePage(p).slice(0, -1)));
    // A later version's byte after the fields is ignored (wire-vectors.txt, rule 1).
    assert.deepEqual(s.decodePage(Uint8Array.from([...s.encodePage(p), 1])), p);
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

// ---------------------------------------------------------------- the v1 wire

const range = (lo: bigint, hi?: bigint) => `${lo.toString(16)}-${hi === undefined ? 'max' : hi.toString(16)}`;
const utf8 = (b: Uint8Array) => new TextDecoder().decode(b);
const granted = (g: s.Granted) => `${g.op},${g.source},${g.target},${g.state},${g.begun},${g.ended ?? '-'}`;
/** What this SDK's decoder of `message` reads from `body`, as wire-vectors.txt writes it. */
function wireDecoded(message: string, body: Uint8Array): string {
    const [name, arg] = message.split(':');
    switch (name) {
        case 'refusal': {
            const a = s.parseRefusal(Number(arg), body);
            return !a ? 'none' : a.kind === 'moved' ? `moved ${a.version}${a.hint === undefined ? '' : ' ' + a.hint}` : a.kind === 'closed' ? `closed ${a.delayMs}` : 'serve';
        }
        case 'entry': { const e = decodeMapEntry(body); return `${e.version},${e.expiresAt ?? '-'},${utf8(e.value)}`; }
        case 'listing': { const [rs, keys] = decodeListing(body); return `${rs.map(([lo, hi]) => range(lo, hi)).join(',')};${keys.map(utf8).join(',')}`; }
        // A PUT's or DELETE's 200 (the mapped client), the keeper's setup 200: one number.
        case 'version': return s.num(new Reader(body)).toString();
        case 'keeper-setup': { const [n, cls, lived] = decodeKeeperSetup(body); return `${n},${cls}${lived === undefined ? '' : lived ? ',lived' : ',new'}`; }
        case 'ask': {
            const a = s.decodeAsk(new Reader(body));
            return a.kind.kind === 'split' ? `split ${range(a.lo, a.hi)} at ${a.kind.at.toString(16).padStart(16, '0')}` : a.kind.kind === 'merge' ? `merge ${range(a.lo, a.hi)} ${a.kind.keep}` : `move ${range(a.lo, a.hi)}`;
        }
        // A repair's step, as the shard numbered 0 reads it.
        case 'repair': return stepText(decodeStep(body, 0n));
        case 'keeper-raise': {
            const r = new Reader(body);
            return `${s.num(r)},${s.num(r)}`;
        }
        case 'start-reply': return hex(s.bytes(new Reader(body)));
        case 'cancel': { const [op, request] = decodeCancel(body); return `${op},${hex(request)}`; }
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
    const first: Record<string, Uint8Array> = {
        'refusal:409': s.refusal({ kind: 'moved', version: 7n })!.body,
        'refusal:503': s.refusal({ kind: 'closed', delayMs: 50n })!.body,
        entry: encodeMapEntry({ version: 3n, value: toBytes('Ada') }),
        listing: encodeListing([[0n, undefined]], [toBytes('a'), toBytes('b')]),
        version: s.u64s(4n),
        'keeper-setup': new Writer().u64(8).bytes(toBytes('directory')).finish(),
        ask: s.encodeAsk({ lo: 0n, hi: undefined, kind: { kind: 'split', at: 1n << 63n } }).finish(),
        'start-reply': new Writer().bytes(new Uint8Array([0, 1])).finish(),
        cancel: new Writer().u64(3).bytes(new Uint8Array()).finish(),
        'keeper-status': s.encodeKeeperStatus({ current: { op: 2n, source: 'kv/users.0', target: 'kv/users.1', state: 'granted', begun: 100n }, lastEnded: 1n, changes: [{ op: 1n, source: 'kv/users.0', target: 'kv/users.1', state: 'ended', begun: 10n, ended: 20n }] }),
        // Written by the Rust keeper alone; read here.
        'keeper-status-0.19': s.putOpen(new Writer().u64(0).u64(1).u64(0).u64(1).u64(2), { op: 2n, lo: 1n << 63n, hi: undefined, source: 'kv/users.0', target: 'kv/users.1' }).bytes(toBytes('3f9a1c0e5b7d2a44.1')).bytes(toBytes('0123456789abcdef.0')).u64(0).finish(),
        repair: encodeStep({ kind: 'aside', shard: 0n, lo: 1n << 63n, hi: undefined, op: 3n })!,
        'keeper-raise': encodeRaise(6n, 2n),
        inspect: encodeShardView({ held: true, version: 2n, seen: 4n, ended: 3n, ranges: [
                { lo: 0n, hi: 1n << 63n, state: 'serving', held: false, version: 2n, rows: 5n, bytes: 120n },
                { lo: 1n << 63n, hi: undefined, state: 'closed', held: false, version: 2n, rows: undefined, bytes: undefined },
            ], change: { source: true, op: 4n, step: 'closed', kind: 'split', lo: 1n << 63n, hi: undefined, peer: 'kv/users.1', round: 1n, sealed: 0n } }),
        'shard-status': s.encodeShardStatus({ change: { source: true, op: 2n, request: new Uint8Array([0, 1]), step: 'copying', round: 1n, lo: 0n, hi: undefined, peer: 'kv/users.1', delta: 2n, stalled: false, closedMs: 0n, reopenings: 0n, pages: 4n }, outcomes: [[new Uint8Array([0, 2]), undefined, 'refused: busy']] }),
    };
    const seen = new Set<string>();
    for (const line of lines) {
        const [message, body, want] = line.split('|');
        let got: string;
        try {
            got = wireDecoded(message, unhex(body));
        }
        catch (e) {
            assert(e instanceof s.ShardError && e.kind === 'invalid', `${line}: ${e}`);
            got = 'invalid';
        }
        assert.equal(got, want, line);
        // Rule 3: the first line of a message is the bytes this SDK writes.
        if (!seen.has(message)) {
            seen.add(message);
            assert(first[message], `no first line for ${message}`);
            assert.equal(hex(first[message]), body, line);
        }
    }
    assert.equal(hex(s.refusal({ kind: 'moved', version: 7n }, 'kv/users.3')!.body), '000000056d6f76656400000000000000070000000a6b762f75736572732e33');
    assert.deepEqual(s.refusal({ kind: 'closed', delayMs: 50n }, 'kv/users.3'), s.refusal({ kind: 'closed', delayMs: 50n }));
    // The hold's answer is the refusal:503 vector that is not a refusal.
    const held = heldAnswer();
    assert.equal(held.status, 503);
    assert(lines.includes(`refusal:503|${hex(held.body)}|none`));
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
    const map = create('owner', 'kv/users.0', new Uint8Array()).map;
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
test('a source names the target only when asked, past the commit, for a point it moved', () => {
    const half = 1n << 63n;
    let step = 'copying';
    const db: Db = {
        exec: () => 0n, execDurable: () => 0n, flush: () => { },
        // The source's change row, as the query filters it by step.
        query: sql => ['committed', 'cleaning', 'finishing'].includes(step) && sql.includes("step IN ('committed', 'cleaning', 'finishing')") ? [[pt(half), null, 'kv/m.1']] : [],
    };
    const moved: s.Answer = { kind: 'moved', version: 9n }, plain = s.refusal(moved);
    assert.deepEqual(refuseIn(db, moved, half, true), plain, 'before the commit: no hint');
    for (step of ['committed', 'cleaning', 'finishing']) {
        const r = refuseIn(db, moved, half, true)!;
        assert.deepEqual(s.parseRefusal(r.status, r.body), { kind: 'moved', version: 9n, hint: 'kv/m.1' });
        assert.deepEqual(refuseIn(db, moved, half, false), plain, 'not asked: the 0.15 bytes');
        assert.deepEqual(refuseIn(db, moved, half - 1n, true), plain, 'a point the change does not move');
        assert.deepEqual(refuseIn(db, { kind: 'closed', delayMs: 50n }, half, true), s.refusal({ kind: 'closed', delayMs: 50n }));
    }
});

test('a merge holds only when the range went to its target (#686)', () => {
    const e = (lo: bigint, hi: bigint | undefined, target: string) => ({ lo, hi, target, version: 1n, meta: new Uint8Array() });
    const merge = { kind: 'merge', lo: 100n, keep: 'left', expect: 2n, op: '7' } as const;
    const merged = { version: 3n, entries: [e(0n, undefined, 'kv/m.0')] };
    assert.equal(holds(merged, merge, 'kv/m.0'), true);
    assert.equal(holds({ version: 3n, entries: [e(0n, 50n, 'kv/m.0'), e(50n, undefined, 'kv/m.4')] }, merge, 'kv/m.0'), false);
    assert.equal(holds(merged, merge, 'kv/m.2'), false);
});

test('the policy decides as the Rust SDK (policy-vectors.txt)', () => {
    const shard = (n: string) => `kv/m.${n}`;
    const entries = (v: string): Sized[] => {
        const parts = v.split(',').map(e => e.split(':'));
        return parts.map((p, i) => ({ lo: hp(p[0]), hi: parts[i + 1] ? hp(parts[i + 1][0]) : undefined, shard: shard(p[1]), bytes: BigInt(p[2]) }));
    };
    const counts = (v: string): PairCount[] => v === '-' ? [] : v.split(',').map(c => {
        const p = c.split('/');
        return { left: hp(p[0]), right: hp(p[1]), leftShard: shard(p[2]), rightShard: shard(p[3]), readings: BigInt(p[4]) };
    });
    const show = (c: PairCount[]) => c.length === 0 ? '-' : c.map(c => `${c.left.toString(16)}/${c.right.toString(16)}/${c.leftShard.split('.')[1]}/${c.rightShard.split('.')[1]}/${c.readings}`).join(',');
    let seen = 0;
    for (const line of vectors('policy')) {
        const f = line.split('|');
        if (f[0] === 'decide') {
            const n = f[1].split(',').map(BigInt);
            const p = { ...defaultPolicy(), splitAbove: n[0], mergeBelow: n[1], mergeAfter: n[2], gapMs: n[3], maxShards: n[4], minShards: n[5] };
            const [now, last] = f[4].split(',');
            assert.equal(decisionText(decide(p, entries(f[2]), counts(f[3]), BigInt(now), last === '-' ? undefined : BigInt(last))), f[5], line);
        } else if (f[0] === 'counts') {
            assert.equal(show(nextCounts(counts(f[2]), entries(f[3]), BigInt(f[1]))), f[4], line);
        } else if (f[0] === 'middle') {
            const points: [bigint, bigint][] = f[2] === '-' ? [] : f[2].split(',').map(p => { const [a, b] = p.split(':'); return [hp(a), BigInt(b)]; });
            const at = middleOf(points, hp(f[1]));
            assert.equal(at === undefined ? 'none' : at.toString(16), f[3], line);
        } else
            assert.equal(f[0], "decide|counts|middle", line);
        seen++;
    }
    assert.equal(seen >= 25, true);
});

test('a policy that could flap is refused; the status round-trips', () => {
    assert.equal(policyCheck(defaultPolicy()), undefined);
    assert.equal(policyShape({ ...defaultPolicy(), mergeBelow: 40n << 20n }) !== undefined, true);
    const small = { ...defaultPolicy(), intervalMs: 40n, splitAbove: 600n, mergeBelow: 300n, gapMs: 40n };
    assert.equal(policyShape(small), undefined);
    assert.equal(policyCheck(small) !== undefined, true);
    const st = { state: { state: 'stopped', reason: 'one key', line: 'kv/m.0 0', at: 7n }, policy: defaultPolicy(), lastAt: 5n, found: 'idle' } as const;
    assert.deepEqual(decodeAutoStatus(encodeAutoStatus(st)), st);
});
