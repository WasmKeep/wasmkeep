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
            peer: /^[0-9]+$/.test(p[4]) ? names.shard(BigInt(p[4])) : '', round: 1n, sealed: p[5] === undefined ? 0n : BigInt(p[5]) };
    }
    return { held, version: 1n, seen: 0n, ended: 0n, ranges, change };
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
