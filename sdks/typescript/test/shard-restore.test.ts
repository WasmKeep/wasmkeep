// ADR 0049, section 9: the hold's names, `check`'s analysis against the
// shared report vectors, `inspect`'s answer, `moveBoundary`'s steps.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { Names, ShardError, type KeeperStatus, type State } from '../src/shard-state';
import type { Map } from '../src/directory-state';
import { holdNames } from '../src/shard-node';
import { analyze, lineText, reportClean, encodeShardView, decodeShardView, shardViewSize, type ShardView, type RangeView } from '../src/shard-restore';
import { boundaryStep } from '../src/shard-client';
import { repairPlan, repairRun, stepText, encodeStep, decodeStep, stepShard, type Checked, type RepairIo, type RepairStep } from '../src/shard-repair';
const lines = (name: string) => readFileSync(`../../crates/wasmkeep-sdk/src/shard/${name}-vectors.txt`, 'utf8').split('\n').filter(l => l && !l.startsWith('#'));
const hp = (v: string) => BigInt('0x' + v);
function spanOf(s: string): [
    bigint,
    bigint | undefined
] {
    const [lo, hi] = s.split('-');
    return [hp(lo), hi === 'max' ? undefined : hp(hi)];
}
const STATES = ['serving', 'closed', 'incoming', 'aside'];
function shardView(names: Names, spec: string): ShardView | undefined {
    if (spec === '!')
        return undefined;
    // `@N `: the highest op the shard ended.
    const m = /^@([0-9]+) (.*)$/.exec(spec), ended = m ? BigInt(m[1]) : 0n;
    if (m)
        spec = m[2];
    const held = !spec.startsWith('~'), s = held ? spec : spec.slice(1);
    const slash = s.indexOf('/'), rs = slash < 0 ? s : s.slice(0, slash), cs = slash < 0 ? undefined : s.slice(slash + 1);
    const ranges: RangeView[] = rs === '-' ? [] : rs.split(',').map(r => {
        const [span, state] = r.split(':'), [lo, hi] = spanOf(span);
        return { lo, hi, state: (STATES.includes(state) ? state : 'serving') as State, held: state === 'held', version: 1n, rows: 0n, bytes: 0n };
    });
    let change: ShardView['change'];
    if (cs !== undefined) {
        const p = cs.split(':'), [lo, hi] = spanOf(p[3]);
        change = { source: p[0] === 'src', op: /^[0-9]+$/.test(p[1]) ? BigInt(p[1]) : undefined, step: p[2], kind: p[0] === 'src' ? 'split' : '', lo, hi,
            // A field "rN" past the peer gives the round (1 if none).
            peer: /^[0-9]+$/.test(p[4]) ? names.shard(BigInt(p[4])) : '', round: BigInt(p.slice(5).find(f => f.startsWith('r'))?.slice(1) ?? '1'),
            sealed: p[5] === undefined || p[5].startsWith('r') ? 0n : BigInt(p[5]) };
    }
    return { held, version: 1n, seen: 0n, ended, ranges, change };
}
function entriesOf(names: Names, spec: string): Map {
    return { version: 1n, entries: spec.split(',').map(e => { const [span, n] = e.split(':'), [lo, hi] = spanOf(span); return { lo, hi, target: names.shard(BigInt(n)), version: 1n, meta: new Uint8Array() }; }) };
}
test('the hold names maps or every map', () => {
    for (const [value, map, held] of [
        ['users', 'users', true], ['users,people', 'people', true], ['users people', 'people', true], [' users , people ', 'users', true],
        ['*', 'users', true], ['user', 'users', false], ['users2', 'users', false], ['', 'users', false], ['users.0', 'users', false],
    ] as [string, string, boolean][])
        assert.equal(holdNames(value, map), held, `${JSON.stringify(value)} ${map}`);
});
test('shared shard report vectors: check\'s analysis', () => {
    const names = new Names('kv', 'm');
    let seen = 0;
    for (const line of lines('report')) {
        const p = line.split('|');
        assert.equal(p.length, 6, line);
        const highest = /^[0-9]+$/.test(p[0]) ? BigInt(p[0]) : undefined;
        const shards = p[1].split(';').map(s => shardView(names, s));
        const map = p[2] === '!' ? undefined : entriesOf(names, p[2]);
        let keeper: KeeperStatus | undefined;
        if (p[3] !== '!') {
            const [grant, ended] = p[3].split('/'), g = grant.split(':');
            keeper = { current: g.length === 2 ? { op: BigInt(g[0]), source: names.shard(BigInt(g[1])), target: '', state: 'granted', begun: 0n } : undefined, lastEnded: BigInt(ended), changes: [] };
        }
        const found = analyze(names, highest, shards, keeper, map);
        assert.equal(found.map(lineText).join(';'), p[5], line);
        assert.equal(reportClean({ highest, lines: found }), p[4] === 'clean', line);
        seen++;
    }
    assert(seen >= 20, `${seen}`);
});
test('a report is never clean without its number', () => {
    const names = new Names('kv', 'm');
    const view = shardView(names, '0-max:serving');
    const map = entriesOf(names, '0-max:0');
    const keeper: KeeperStatus = { lastEnded: 0n, changes: [] };
    const found = analyze(names, undefined, [view], keeper, map);
    assert.deepEqual(found.map(lineText), ['no-number']);
    assert.equal(reportClean({ highest: undefined, lines: [] }), false);
    assert.equal(reportClean({ highest: 0n, lines: [] }), true);
});
test('an inspect answer round trips and ignores trailing bytes', () => {
    const names = new Names('kv', 'm');
    const v = shardView(names, '0-8000000000000000:serving,8000000000000000-max:closed/src:4:closed:8000000000000000-max:1')!;
    v.ranges[0].rows = undefined;
    v.ranges[1].bytes = 7n;
    v.seen = 4n;
    v.ended = 3n;
    const body = encodeShardView(v);
    assert.deepEqual(decodeShardView(body), v);
    assert.deepEqual(decodeShardView(Uint8Array.from([...body, 0, 0, 0, 0, 0, 0, 0, 7])), v);
    assert.throws(() => decodeShardView(body.slice(0, -1)), e => e instanceof ShardError && e.kind === 'invalid');
    assert.equal(shardViewSize(v), undefined);
    v.ranges[0].rows = 2n;
    v.ranges[1].rows = 3n;
    v.ranges[0].bytes = 10n;
    assert.deepEqual(shardViewSize(v), [5n, 17n]);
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
/** What check read, as repair-vectors.txt writes it
 * (highest|shards|map|keeper), analyzed. */
function repairReport(names: Names, p: string[], marks = false): Checked {
    const highest = /^[0-9]+$/.test(p[0]) ? BigInt(p[0]) : undefined;
    const shards = p[1].split(';').map(s => shardView(names, s));
    if (marks)
        for (const v of shards)
            if (v)
                v.marks = true;
    const map = p[2] === '!' ? undefined : entriesOf(names, p[2]);
    let keeper: KeeperStatus | undefined;
    if (p[3] !== '!') {
        const [grant, ended] = p[3].split('/'), g = grant.split(':');
        keeper = { current: g.length >= 2 ? { op: BigInt(g[0]), source: names.shard(BigInt(g[1])), target: g[2] === undefined ? '' : names.shard(BigInt(g[2])), state: 'granted', begun: 0n } : undefined, lastEnded: BigInt(ended), changes: [] };
    }
    return { highest, lines: analyze(names, highest, shards, keeper, map), shards, keeper, map };
}
test('shared shard repair vectors: the plan of a repair', () => {
    const names = new Names('kv', 'm');
    let seen = 0;
    // Those of 0.19 are of shards that know its steps.
    for (const [line, marks] of [...lines('repair').map(l => [l, false] as const), ...lines('repair-019').map(l => [l, true] as const)]) {
        const p = line.split('|');
        assert.equal(p.length, 5, line);
        const report = repairReport(names, p, marks);
        let got: string;
        try {
            got = repairPlan(names, report).map(stepText).join(';');
        }
        catch (e) {
            assert(e instanceof ShardError && e.kind === 'refused', `${line}: ${e}`);
            got = 'refused';
        }
        assert.equal(got, p[4], line);
        seen++;
    }
    assert.equal(seen, 66);
});
/** Clean: a copy in progress, the keeper granting, its target holding a
 * copy (#835); its plan acts. */
const CLEAN_ACTING = '1|0-8000000000000000:serving,8000000000000000-max:serving/src:6:copying:8000000000000000-max:1;8000000000000000-max:incoming/tgt:6:incoming:8000000000000000-max:0:0|0-max:0|6:0/5';
/** Clean, nothing in progress: its plan raises the counters only. */
const CLEAN_RAISE = '1|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1';
/** Clean, a shard not held: its plan is refused. */
const CLEAN_REFUSED = '1|0-8000000000000000:serving;~8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1';
test('the repair loop on a clean report', () => {
    const names = new Names('kv', 'm');
    const report = (l: string) => repairReport(names, l.split('|'));
    const run = (ls: string[], planError?: Error) => {
        const reports = ls.map(report), applied: string[] = [];
        const io: RepairIo<Checked> = {
            report: () => { const r = reports.shift(); assert(r, 'a report too many'); return r; },
            apply: s => { applied.push(stepText(s)); },
            wait: () => false,
        };
        if (planError)
            io.plan = () => { throw planError; };
        return { last: () => repairRun(names, io), applied, reports };
    };
    for (const l of [CLEAN_ACTING, CLEAN_RAISE, CLEAN_REFUSED])
        assert(reportClean(report(l)), l);
    // An acting plan is applied, then the next report, raise only, returned.
    let r = run([CLEAN_ACTING, CLEAN_RAISE]);
    assert.deepEqual(r.last().shards, report(CLEAN_RAISE).shards);
    assert.deepEqual(r.applied, ['raise op=6 shard=2', 'adopt 0 6 forget', 'aside 1 8000000000000000-max end 6']);
    assert.equal(r.reports.length, 0);
    // Raise only: applied once, and the report read again after it.
    r = run([CLEAN_RAISE, CLEAN_RAISE]);
    r.last();
    assert.deepEqual([r.applied, r.reports.length], [['raise op=1 shard=2'], 0]);
    // What happened meanwhile is in it, and the repair goes on.
    r = run([CLEAN_RAISE, CLEAN_ACTING, CLEAN_RAISE]);
    r.last();
    assert.deepEqual([r.applied.join(';'), r.reports.length], ['raise op=1 shard=2;raise op=6 shard=2;adopt 0 6 forget;aside 1 8000000000000000-max end 6', 0]);
    // A refused plan: returned, nothing applied.
    r = run([CLEAN_REFUSED]);
    assert.deepEqual(r.last().shards, report(CLEAN_REFUSED).shards);
    assert.deepEqual(r.applied, []);
    // Any other plan error is raised (#850), not taken for a clean map.
    for (const e of [new ShardError('invalid', 'bad'), new ShardError('storage', 'corrupt'), new TypeError('a bug')]) {
        r = run([CLEAN_RAISE], e);
        assert.throws(() => r.last(), got => got === e);
        assert.deepEqual(r.applied, []);
    }
    // Unclean, a refused plan is raised as before.
    r = run(['-|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1']);
    assert.throws(() => r.last(), e => e instanceof ShardError && e.kind === 'refused');
});
test('a repair step round trips through its call', () => {
    const steps: RepairStep[] = [
        { kind: 'aside', shard: 3n, lo: 4n, hi: undefined, op: 0n },
        { kind: 'aside', shard: 3n, lo: 4n, hi: 9n, op: 2n },
        { kind: 'open', shard: 3n, lo: 4n, hi: 9n, op: 2n, version: 7n },
        { kind: 'end-target', shard: 3n, op: 2n },
        { kind: 'move', shard: 3n, lo: 0n, hi: 1n << 63n },
        { kind: 'adopt', shard: 3n, op: 6n, how: 'commit', version: 4n },
        { kind: 'adopt', shard: 3n, op: 6n, how: 'cancel', version: 4n },
        { kind: 'adopt', shard: 3n, op: 0n, how: 'forget', version: 4n },
        { kind: 'adopt', shard: 3n, op: 6n, how: 'forget-aside', version: 4n },
    ];
    for (const step of steps) {
        const body = encodeStep(step)!;
        assert.deepEqual(decodeStep(body, 3n), step);
        assert.throws(() => decodeStep(body.slice(0, -1), 3n), e => e instanceof ShardError && e.kind === 'invalid');
    }
    assert.equal(encodeStep({ kind: 'abandon', op: 1n }), undefined);
    assert.equal(stepShard({ kind: 'raise', op: 1n, shard: 2n }), undefined);
});
