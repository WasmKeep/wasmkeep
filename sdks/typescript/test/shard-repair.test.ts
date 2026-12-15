// ADR 0049, section 9's `repair` on the TS model (the Rust SDK's
// model_repair.rs, as far as this model goes): both serving leaves one
// serving and one aside; a range the map gives another moves there; the
// guard keeps a key deleted during the copy deleted when the target is put
// back; and nothing of a repair is served while the map is not held.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { World, HALF, KEEPER } from './shard-model';
import { Names, coversOnce, decodeKeeperStatus, type Ask, type Bounds } from '../src/shard-state';
import { loadChange, rangesIn, int, blob, type Db } from '../src/shard-node';
import { keyRequest } from '../src/kv-mapped';
import { analyze, decodeShardView, lineText, reportClean, type ShardView } from '../src/shard-restore';
import { repairRun, encodeStep, encodeRaise, stepShard, stepText, type Checked, type RepairStep } from '../src/shard-repair';
import { point, lookup } from '../src/directory-state';
import { Writer, toBytes, hex } from '../src/wire';
import { WALKED, eq } from '../src/shard-state';
const names = new Names('kv', 'm'), DRIVER = 'driver/main';
const split: Ask = { lo: 0n, hi: undefined, kind: { kind: 'split', at: HALF } };
/** What `Admin.check` reads, through the shards' and the keeper's handlers. */
function report(w: World, highest = 1n): Checked & { clean: boolean } {
    const shards: (ShardView | undefined)[] = [];
    for (let n = 0n; n <= highest; n++) {
        const r = w.deliver(DRIVER, names.shard(n), 'inspect', new Uint8Array());
        shards.push(r.status === 200 ? decodeShardView(r.body) : undefined);
    }
    const keeper = decodeKeeperStatus(w.deliver(DRIVER, KEEPER, 'status', new Uint8Array()).body), map = w.directory.map;
    const lines = analyze(names, highest, shards, keeper, map);
    return { highest, lines, shards, keeper, map, clean: reportClean({ highest, lines }) };
}
/** Every row any shard's database holds, whatever its ranges say. */
function rows(w: World): Set<string> {
    const out = new Set<string>();
    for (const n of [0, 1]) {
        const db: Db = w.env(names.shard(n));
        for (const r of db.query('SELECT key, value FROM wasmkeep_shard_kv'))
            out.add(`${hex(blob(r[0])!)}=${hex(blob(r[1])!)}`);
    }
    return out;
}
/** Holds the map and repairs it through the handlers; each wait is one
 * alarm. `strict`: the model's invariant (no point served by two) after
 * every event, for a world that starts without one. No row is deleted. */
function repairHeld(w: World, strict: boolean): [ReturnType<typeof report>, string[]] {
    const before = rows(w), steps: string[] = [];
    w.hold = 'm';
    let waits = 0;
    const last = repairRun(names, {
        report: () => report(w),
        apply: (step: RepairStep) => {
            steps.push(stepText(step));
            const [to, op, body] = step.kind === 'raise' ? [KEEPER, 'raise', encodeRaise(step.op, step.shard)]
                : step.kind === 'abandon' ? [KEEPER, 'abandon', new Writer().u64(step.op).finish()]
                    : [names.shard(stepShard(step)!), 'repair', encodeStep(step)!];
            const r = w.deliver(DRIVER, to, op, body);
            if (strict)
                w.invariant();
            assert.equal(r.status, 200, `${stepText(step)}: ${new TextDecoder().decode(r.body)}`);
        },
        wait: () => {
            waits++;
            const fired = w.step();
            if (strict && fired)
                w.invariant();
            return waits < 2000;
        },
    });
    const after = rows(w), gone = [...before].filter(r => !after.has(r));
    assert.deepEqual(gone, [], 'rows deleted by the repair');
    return [last, steps];
}
/** The hold lifted: the map settles, every serving range is one the map
 * gives its shard, and the serving ranges cover the space once. */
function lifted(w: World, context: string): void {
    w.hold = undefined;
    for (let i = 0; i < 2000 && w.step(); i++) { /* settle */ }
    const serving: Bounds[] = [];
    for (const n of [0, 1])
        for (const r of rangesIn(w.env(names.shard(n)))[0])
            if (r.state === 'serving') {
                assert(!r.held, context);
                for (const e of w.directory.map.entries)
                    if ((e.hi === undefined || r.lo < e.hi) && (r.hi === undefined || e.lo < r.hi))
                        assert.equal(e.target, names.shard(n), `${context}: ${r.lo}-${r.hi}`);
                serving.push([r.lo, r.hi]);
            }
    assert(coversOnce(serving), context);
    for (const n of [0, 1])
        assert.equal(loadChange(w.env(names.shard(n))), undefined, `${context}: still changing`);
}
test('repair: both serving leaves one serving and one aside, no row deleted', () => {
    const w = new World(60);
    try {
        const early = w.bucketOf(names.shard(0));
        w.start(split);
        w.finish();
        // The source put back before its fence, the target after its activation.
        w.putBack(names.shard(0), early);
        w.now += 60000n;
        w.hold = 'm';
        assert(report(w).lines.map(lineText).includes('two 8000000000000000-max 0,1'));
        const [last, steps] = repairHeld(w, false);
        assert(last.clean, `${last.lines.map(lineText)} after ${steps}`);
        assert(last.lines.map(lineText).includes('aside 0 8000000000000000-max'), `${last.lines.map(lineText)}`);
        assert.deepEqual(rangesIn(w.env(names.shard(0)))[0].map(r => [r.lo, r.hi, r.state]), [[0n, HALF, 'serving'], [HALF, undefined, 'aside']]);
        lifted(w, 'both serving');
    }
    finally {
        w.close();
    }
});
test('repair: a range the map gives another moves there, by the protocol, under the hold', () => {
    const w = new World(63);
    try {
        const [b0, b1] = [w.bucketOf(names.shard(0)), w.bucketOf(names.shard(1))];
        w.start(split);
        w.finish();
        // Both put back before the change: shard 0 serves what the map gives to 1.
        w.putBack(names.shard(0), b0);
        w.putBack(names.shard(1), b1);
        w.now += 60000n;
        w.hold = 'm';
        assert(report(w).lines.some(l => l.kind === 'unnamed' && l.shard === 0n));
        const [last, steps] = repairHeld(w, true);
        assert(last.clean, `${last.lines.map(lineText)} after ${steps}`);
        assert(steps.some(s => s.startsWith('move 0 ')), `${steps}`);
        // The rows of the upper half are on shard 1 now, served there.
        assert((int(w.env(names.shard(1)).query('SELECT count(*) FROM wasmkeep_shard_kv')[0][0]) ?? 0n) > 0n);
        lifted(w, 'moved');
        for (const { key, data } of w.known.values()) {
            const r = keyRequest(w.env(lookup(w.directory.map, point(key)).target), key, { kind: 'get' });
            assert.equal(r.status, 200, hex(key));

        }
    }
    finally {
        w.close();
    }
});
test('the guard: a key deleted during the copy stays deleted when the target is put back', () => {
    const w = new World(90, 24);
    try {
        const upper = Array.from({ length: 24 }, (_, i) => toBytes('k' + i)).filter(k => point(k) >= HALF);
        assert(upper.length >= 6, `${upper.length}`);
        const source = w.start(split);
        const fire = () => { w.now += 10n; w.fire(source); };
        for (let i = 0; i < 200 && !eq(loadChange(w.env(source))?.cursor ?? new Uint8Array(), WALKED); i++)
            fire();
        assert(eq(loadChange(w.env(source))!.cursor, WALKED), 'walked');
        // The target holds every key; then they are deleted at the source,
        // more than a page of them, so that a page of `delta` goes alone.
        const copy = w.bucketOf(names.shard(1));
        for (const k of upper) {
            assert.equal(keyRequest(w.env(source), k, { kind: 'delete' }).status, 200);
            w.known.delete(hex(k));
        }
        const delta = () => int(w.env(source).query('SELECT count(*) FROM wasmkeep_shard_delta')[0][0]) ?? 0n;
        const before = delta();
        fire();
        assert(delta() < before, 'a page of delta went');
        assert.equal(loadChange(w.env(source))!.step, 'copying');
        w.putBack(names.shard(1), copy);
        w.finish();
        for (const k of upper) {
            const target = lookup(w.directory.map, point(k)).target;
            assert.equal(keyRequest(w.env(target), k, { kind: 'get' }).status, 404, `${hex(k)}, deleted, came back on ${target}`);
        }
    }
    finally {
        w.close();
    }
});
test('repair refuses while the map is not held: the shard, the keeper and a move', () => {
    const w = new World(64);
    try {
        const aside = encodeStep({ kind: 'aside', shard: 0n, lo: HALF, hi: undefined, op: 0n })!;
        const refused = (r: { status: number; body: Uint8Array }) => r.status === 409 && new TextDecoder().decode(r.body).startsWith('refused: repair runs only while the map is held');
        assert(refused(w.deliver(DRIVER, names.shard(0), 'repair', aside)));
        assert(refused(w.deliver(DRIVER, KEEPER, 'raise', encodeRaise(9n, 3n))));
        assert(refused(w.deliver(DRIVER, KEEPER, 'abandon', new Writer().u64(1).finish())));
        // Nothing changed: shard 0 serves its range.
        assert.deepEqual(rangesIn(w.env(names.shard(0)))[0].map(r => r.state), ['serving']);
        // A move is granted only while the map is held.
        const ask = new Writer().bytes(new Writer().u64(1n << 40n).finish());
        const body = new Writer().u64(HALF).u64(0).u64(0).u64(2).u64(0).finish();
        const r = w.deliver(names.shard(0), KEEPER, 'begin', Uint8Array.from([...ask.finish(), ...body]));
        assert.equal(r.status, 409);
        assert(new TextDecoder().decode(r.body).startsWith('refused: a move is granted only while the map is held'));
        // Held, the same calls are served.
        w.hold = 'm';
        assert.equal(w.deliver(DRIVER, names.shard(0), 'repair', aside).status, 200);
        assert.equal(rangesIn(w.env(names.shard(0)))[0].map(r => r.state).join(','), 'serving,aside');
    }
    finally {
        w.close();
    }
});
