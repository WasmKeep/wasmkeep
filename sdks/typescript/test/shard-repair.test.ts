// ADR 0049, section 9's `repair` on the TS model (the Rust SDK's
// model_repair.rs): a test per row of the section (both serving leaves one
// serving and one aside; a sealed incoming range the map names is opened;
// one no rule can open is kept aside; a range the map gives another moves
// there; a grant with no source is ended; the guard keeps a key deleted
// during the copy deleted when the target is put back), restores of each
// actor to each earlier step of a split and of a merge, and nothing of a
// repair is served while the map is not held.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { World, HALF, KEEPER, Rng, type Snapshot } from './shard-model';
import { Names, ShardError, coversOnce, decodeKeeperStatus, check, type Ask, type Bounds, type Range } from '../src/shard-state';
import { blocks } from '../src/shard-restore';
import type { State as DirectoryState } from '../src/directory-state';
import { loadChange, rangesIn, wakeIfLost, int, blob, type Db } from '../src/shard-node';
import { keyRequest } from '../src/kv-mapped';
import { analyze, decodeShardView, lineText, reportClean, type ShardView } from '../src/shard-restore';
import { repairRun, encodeStep, encodeRaise, stepShard, stepText, type Checked, type RepairStep } from '../src/shard-repair';
import { point, lookup } from '../src/directory-state';
import { Writer, toBytes, hex } from '../src/wire';
import { WALKED, eq, decodePage } from '../src/shard-state';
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
/** Every row any shard's database holds, whatever its ranges say
 * (`key=value@version`), with its key and version. */
function rows(w: World): Map<string, { key: string; version: bigint }> {
    const out = new Map<string, { key: string; version: bigint }>();
    for (const n of [0, 1])
        for (const r of w.env(names.shard(n)).query('SELECT key, value, version FROM wasmkeep_shard_kv')) {
            const key = hex(blob(r[0])!), version = int(r[2])!;
            out.set(`${key}=${hex(blob(r[1])!)}@${version}`, { key, version });
        }
    return out;
}
/** The highest version of each key that a shard holds in a range it
 * serves. */
function served(w: World): Map<string, bigint> {
    const out = new Map<string, bigint>();
    for (const n of [0, 1]) {
        const db: Db = w.env(names.shard(n)), ranges = rangesIn(db)[0];
        for (const r of db.query('SELECT key, version FROM wasmkeep_shard_kv')) {
            const key = blob(r[0])!, p = point(key), version = int(r[1])!;
            if (ranges.some(g => g.state === 'serving' && g.lo <= p && (g.hi === undefined || p < g.hi)) && version > (out.get(hex(key)) ?? -1n))
                out.set(hex(key), version);
        }
    }
    return out;
}
/** The points two shards serve, by their live ranges or their buckets' (a
 * takeover brings the bucket back), at every boundary any shard holds. */
function doubled(w: World): Set<bigint> {
    const both: [Range[], Range[]][] = [0, 1].map(n => [rangesIn(w.env(names.shard(n)))[0], w.bucketRanges(names.shard(n))]);
    const points = new Set<bigint>();
    for (const [live, bucket] of both)
        for (const r of [...live, ...bucket]) {
            points.add(r.lo).add(BigInt.asUintN(64, r.lo - 1n));
            if (r.hi !== undefined)
                points.add(r.hi).add(r.hi - 1n);
        }
    const serves = (rs: Range[], p: bigint) => check(rs, 0n, p).kind === 'serve';
    return new Set([...points].filter(p => both.filter(([live, bucket]) => serves(live, p) || serves(bucket, p)).length > 1));
}
/** Holds the map and repairs it through the handlers; each wait is one
 * alarm. After every event no point is served by two that was not after
 * the restore (`strict`: none at all, the model's own invariant). A clean
 * report leaves no point served by two. A row the repair deletes may go
 * only if, after it, a `serving` range holds its key at a strictly higher
 * version (no client here deletes a key): an older copy, which the
 * protocol takes away (a cancelled change's target drops the copy it had
 * not opened; a committed source cleans what its target serves). A deleted
 * row newer than what is served after is a write lost (#830). */
function repairHeld(w: World, strict: boolean, steps: string[] = []): [ReturnType<typeof report>, string[]] {
    const before = rows(w), baseline = doubled(w);
    const neverMore = (context: string) => {
        const added = [...doubled(w)].filter(p => !baseline.has(p));
        assert.deepEqual(added, [], `served by two (${context})`);
    };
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
            neverMore(`after ${stepText(step)}`);
            if (strict)
                w.invariant();
            assert.equal(r.status, 200, `${stepText(step)}: ${new TextDecoder().decode(r.body)}`);
        },
        wait: () => {
            waits++;
            const fired = w.step(strict);
            if (fired)
                neverMore('after an alarm, repairing');
            return waits < 2000;
        },
    });
    if (last.clean)
        assert.equal(doubled(w).size, 0, 'clean, yet served by two');
    noWriteLost(w, before, `by the repair after ${steps}`);
    return [last, steps];
}
/** The row rule both sweeps share: a row held in `before` and gone now may
 * go only if a `serving` range holds its key at a strictly higher version
 * (no client here deletes a key). A deleted row newer than what is served
 * is a write lost (#830, #835). */
function noWriteLost(w: World, before: ReturnType<typeof rows>, context: string): void {
    const after = rows(w), now = served(w);
    const gone = [...before].filter(([r, { key, version }]) => !after.has(r) && !((now.get(key) ?? -1n) > version)).map(([r]) => r);
    assert.deepEqual(gone, [], `rows deleted ${context}, none served after at a higher version: a write lost`);
}
/** The hold lifted: the map settles, losing no write (#835: the
 * protocol's guard once emptied a target ahead of its source), every
 * serving range is one the map gives its shard, and the serving ranges
 * cover the space once. */
function lifted(w: World, context: string): void {
    const before = rows(w);
    w.hold = undefined;
    for (let i = 0; i < 2000 && w.step(); i++) { /* settle */ }
    noWriteLost(w, before, `after the lift (${context})`);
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
/** Everything a restore can put back: each actor's bucket and the
 * directory's state. */
interface Frame {
    buckets: Map<string, Snapshot>;
    dir: DirectoryState;
    now: bigint;
}
const frame = (w: World): Frame => ({ buckets: new Map([...w.actors.keys()].map(n => [n, w.bucketOf(n)])), dir: w.directory, now: w.now });
/** A world at `last`, with the actors `back` names put back at their copies
 * of other frames (`directory` for the directory's state): as a restore
 * leaves a map. A restore comes later than anything it puts back. */
function restored(seed: number, last: Frame, back: [string, Frame][] = []): World {
    // A random stream of its own, derived from the history's seed: the
    // restored world does not replay the history's draws.
    const w = new World(Number(BigInt.asUintN(31, BigInt(seed) * 0x9e3779b1n ^ 0x7265n)));
    w.now = last.now + 60000n;
    for (const [name, copy] of last.buckets)
        w.putBack(name, back.find(([n]) => n === name)?.[1].buckets.get(name) ?? copy);
    w.directory = (back.find(([n]) => n === 'directory')?.[1] ?? last).dir;
    w.known.clear();
    return w;
}
/** `f(restored(...))`, the world closed after. */
function inRestored<T>(seed: number, last: Frame, f: (w: World) => T): T {
    const w = restored(seed, last);
    try {
        return f(w);
    }
    finally {
        w.close();
    }
}
const keeperBusy = (w: World) => decodeKeeperStatus(w.deliver(DRIVER, KEEPER, 'status', new Uint8Array()).body).current !== undefined;
/** A run's frames: the world after every event of one change (and its
 * start), with a client writing (the seed picks when, and which key); a
 * merge runs on a split map. The first `lost` `open` calls are lost before
 * the target: the frames then hold the target sealed and not yet opened. */
function frames(seed: number, merge: boolean, lost = 0): Frame[] {
    const w = new World(seed, 16), rng = new Rng(seed);
    try {
        if (merge) {
            w.start(split);
            w.finish();
        }
        let opens = 0;
        w.script = (_f, _t, op) => op === 'open' && opens < lost ? (opens++, 'before') : 'deliver';
        const out = [frame(w)];
        w.start(merge ? { lo: HALF, hi: undefined, kind: { kind: 'merge', keep: 'left' } } : split);
        out.push(frame(w));
        for (let i = 0; i < 5000; i++) {
            for (const [name] of w.actors)
                wakeIfLost(w.env(name));
            if (!w.step())
                break;
            if (rng.chance(.5))
                w.put(toBytes('k' + (rng.next() % 16n)), toBytes(`f${seed}i${i}`));
            out.push(frame(w));
        }
        for (const n of [0, 1])
            assert.equal(loadChange(w.env(names.shard(n))), undefined, 'the change ran out');
        assert(lost === 0 || opens === lost, `${opens} of ${lost} opens lost`);
        return out;
    }
    finally {
        w.close();
    }
}
/** The keys of the upper half, which a split moves. */
const upperKeys = () => Array.from({ length: 16 }, (_, i) => toBytes('k' + i)).filter(k => point(k) >= HALF);
/** A split's frames with one reopening (#835): its first last page lost and
 * the clock past the close budget, so the source reopens into a new round;
 * then writes to keys of the upper half, which only the new round's pages
 * carry to the target. A source put back to before the reopening, with its
 * target after those pages, is behind a target that holds acknowledged
 * writes it does not. */
function framesReopened(seed: number): Frame[] {
    const w = new World(seed, 16), rng = new Rng(seed);
    try {
        let lost = 0;
        w.script = (_f, _t, op, b) => op === 'page' && lost < 1 && decodePage(b).last > 0n ? (lost++, 'before') : 'deliver';
        const out = [frame(w)];
        const source = w.start(split);
        out.push(frame(w));
        let pastBudget = false, wrote = false;
        for (let i = 0; i < 5000; i++) {
            for (const [name] of w.actors)
                wakeIfLost(w.env(name));
            const c = loadChange(w.env(source));
            if (!pastBudget && c?.step === 'closed') {
                w.now += w.config.closeBudgetMs + 1000n;
                pastBudget = true;
            }
            if (pastBudget && !wrote && c?.step === 'copying' && c.round >= 2n) {
                upperKeys().slice(0, 4).forEach((k, j) => w.put(k, toBytes(`r${seed}w${j}`)));
                wrote = true;
                out.push(frame(w));
            }
            if (!w.step())
                break;
            if (rng.chance(.5))
                w.put(toBytes('k' + (rng.next() % 16n)), toBytes(`f${seed}i${i}`));
            out.push(frame(w));
        }
        assert(wrote, `seed ${seed}: the source never reopened into a new round`);
        for (const n of [0, 1])
            assert.equal(loadChange(w.env(names.shard(n))), undefined, 'the change ran out');
        return out;
    }
    finally {
        w.close();
    }
}
test('repair: a sealed incoming range the map names is opened', () => {
    const f = frames(61, false, 3);
    const sealed = f.slice().reverse().find(fr => inRestored(61, fr, w => {
        const c = loadChange(w.env(names.shard(1)));
        return c?.step === 'incoming' && c.sealed > 0n;
    }));
    assert(sealed, 'a frame with the target sealed');
    const w = restored(61, f.at(-1)!, [[names.shard(1), sealed]]);
    try {
        const [last, steps] = repairHeld(w, false);
        assert(last.clean, `${last.lines.map(lineText)} after ${steps}`);
        assert(steps.some(s => s.startsWith('open 1 ')), `${steps}`);
        lifted(w, 'sealed incoming');
    }
    finally {
        w.close();
    }
});
test('repair: an incoming range no rule can open is kept aside, never dropped', () => {
    const f = frames(62, false);
    const partial = f.find(fr => inRestored(62, fr, w => {
        const c = loadChange(w.env(names.shard(1)));
        return c?.step === 'incoming' && c.sealed === 0n && (c.have ?? 0n) > 0n;
    }));
    assert(partial, 'a frame with the target copying');
    const w = restored(62, f.at(-1)!, [[names.shard(1), partial]]);
    try {
        const [last, steps] = repairHeld(w, false);
        assert(steps.some(s => s.startsWith('aside 1 ')), `${steps}`);
        assert(rangesIn(w.env(names.shard(1)))[0].some(r => r.state === 'aside'));
        assert(!last.clean);
        assert(last.lines.some(l => l.kind === 'unserved'), `${last.lines.map(lineText)}`);
    }
    finally {
        w.close();
    }
});
test('repair: a keeper put back on a map that is clean gives no number again', () => {
    const f = frames(65, false), w = restored(65, f.at(-1)!, [[KEEPER, f[0]]]);
    try {
        w.hold = 'm';
        assert(report(w).clean, `${report(w).lines.map(lineText)}`);
        const [last, steps] = repairHeld(w, false);
        assert(last.clean && steps.length === 1, `${steps}`);
        const [op, shard] = w.env(KEEPER).query('SELECT next_op, next_shard FROM wasmkeep_shard_keeper')[0];
        const seen = [0, 1].map(n => int(w.env(names.shard(n)).query('SELECT max(seen, ended) FROM wasmkeep_shard_meta')[0][0])!);
        assert(seen.some(s => s > 0n) && seen.every(s => (op as bigint) > s), `${op} after ${seen}`);
        assert.equal(shard, 2n);
        lifted(w, 'keeper put back');
    }
    finally {
        w.close();
    }
});
test('repair: a grant with no source is ended', () => {
    const f = frames(64, false);
    const granted = f.find(fr => inRestored(64, fr, keeperBusy));
    assert(granted, 'a frame with the grant held');
    const w = restored(64, f[0], [[KEEPER, granted]]);
    try {
        w.hold = 'm';
        const lines = report(w).lines;
        assert(lines.some(l => l.kind === 'grant'), `${lines.map(lineText)}`);
        const [last, steps] = repairHeld(w, false);
        assert(last.clean, `${last.lines.map(lineText)} after ${steps}`);
        assert(!keeperBusy(w));
        lifted(w, 'grant ended');
    }
    finally {
        w.close();
    }
});
/** #835: a fenced source put back behind a target that took a later round
 * (the source reopened, clients wrote to the range, and the target took
 * those rows in the new round), the keeper and the map at the end. Taken on
 * from its commit, the target refused its `open` as not sealed and the
 * guard emptied the copy, acknowledged writes with it. It is cancelled
 * instead, the copy set aside first: no write is lost, and the range is
 * served by none (neither copy is complete). */
test('repair: a source behind a target of a later round is cancelled, not committed', () => {
    const w0 = new World(77, 16);
    w0.config = { ...w0.config, pageRows: 1 };
    let closed: Frame | undefined, ahead: Frame | undefined, end: Frame;
    const NEWER = toBytes('NEWER');
    const newer = (w: World, n: number) => int(w.env(names.shard(n)).query('SELECT count(*) FROM wasmkeep_shard_kv WHERE value = ?1', [NEWER])[0][0]) ?? 0n;
    try {
        const source = w0.start(split);
        let lost = 0;
        w0.script = (_f, _t, op, b) => op === 'page' && lost < 1 && decodePage(b).last > 0n ? (lost++, 'before') : 'deliver';
        for (let i = 0; i < 200 && loadChange(w0.env(source))?.step !== 'closed'; i++)
            w0.step();
        assert.equal(loadChange(w0.env(source))?.step, 'closed');
        closed = frame(w0);
        w0.now += w0.config.closeBudgetMs + 1000n;
        for (let i = 0; i < 50 && loadChange(w0.env(source))?.round !== 2n; i++)
            w0.step();
        assert.equal(loadChange(w0.env(source))?.step, 'copying', 'reopened');
        for (const k of upperKeys().slice(0, 4))
            w0.put(k, NEWER);
        for (let i = 0; i < 200; i++) {
            const t = loadChange(w0.env(names.shard(1)));
            if (t?.step === 'incoming' && t.round === 2n && t.sealed === 0n && newer(w0, 1) >= 1n) {
                ahead = frame(w0);
                break;
            }
            if (!w0.step())
                break;
        }
        assert(ahead, 'a frame with the target holding newer rows, round 2, not sealed');
        w0.finish();
        end = frame(w0);
    }
    finally {
        w0.close();
    }
    const w = restored(77, end, [[names.shard(0), closed], [names.shard(1), ahead]]);
    w.config = { ...w.config, pageRows: 1 };
    try {
        const held = newer(w, 1);
        const [last, steps] = repairHeld(w, false);
        const aside = steps.findIndex(s => s.startsWith('aside 1 ')), cancel = steps.findIndex(s => s.startsWith('adopt 0 ') && s.includes(' forget'));
        assert(cancel >= 0 && cancel < aside, `the change forgotten, then the target's copy set aside: ${steps}`);
        assert(!steps.some(s => s.includes(' committed ')), `${steps}`);
        assert.equal(newer(w, 1), held, "the target's newer rows are kept");
        assert(last.lines.some(l => l.kind === 'unserved'), `${last.lines.map(lineText)}`);
    }
    finally {
        w.close();
    }
});
/** A repair cut off after any of its steps, and the hold lifted at once: no
 * row goes. The source is put back behind a copy of a later round: forgotten
 * first, it asks the target nothing, commits nothing and deletes nothing.
 * Before 0.18.6 the target's copy ended first: a sealed source then took the
 * target's "ended" for opened, and deleted the only rows. Run again under the
 * hold, a repair ends what is left. */
for (const step of ['copying', 'closed', 'sealed'] as const)
    test(`repair: cut off after any step beside a ${step} source, the hold lifted, it loses no row`, () => {
        const w0 = new World(77, 16), s0 = names.shard(0), s1 = names.shard(1);
        w0.config = { ...w0.config, pageRows: 1 };
        let back: Frame | undefined, ahead: Frame | undefined;
        const until = (what: string, done: () => boolean) => {
            for (let i = 0; i < 300 && !done(); i++)
                w0.step();
            assert(done(), what);
        };
        const at = (n: string) => loadChange(w0.env(n));
        try {
            const first = frame(w0);
            w0.start(split);
            // Its last page lost, the source stays closed; its commit, sealed.
            w0.script = (_f, _t, op, b) => op === 'page' && step !== 'sealed' && decodePage(b).last > 0n || op === 'commit' ? 'before' : 'deliver';
            until(step, () => at(s0)?.step === step && at(s0)!.pages >= 1n);
            back = frame(w0);
            w0.script = (_f, _t, op, b) => op === 'page' && decodePage(b).last > 0n ? 'before' : 'deliver';
            // The next round: after the close budget, or for a target put back.
            if (step === 'sealed')
                w0.putBack(s1, first.buckets.get(s1)!);
            else {
                until('closed', () => at(s0)?.step === 'closed');
                w0.now += w0.config.closeBudgetMs + 1000n;
                until('reopened', () => at(s0)?.step === 'copying' && at(s0)!.round === 2n);
                for (const k of upperKeys().slice(0, 4))
                    w0.put(k, toBytes('newer'));
            }
            until('a copy of the second round', () => at(s1)?.step === 'incoming' && at(s1)!.round === 2n && (at(s1)!.have ?? 0n) >= 1n && at(s1)!.sealed === 0n);
            ahead = frame(w0);
        }
        finally {
            w0.close();
        }
        for (const again of [false, true])
            // After the counters alone nothing is done yet: the map is as the
            // restore left it, and the hold must stay.
            for (let cut = 2, off = true; off; cut++) {
                const w = restored(77, ahead, [[s0, back]]), steps: string[] = [];
                w.config = { ...w.config, pageRows: 1 };
                try {
                    const before = rows(w), context = `${step}, cut after ${cut} steps`;
                    w.hold = 'm';
                    try {
                        repairRun(names, {
                            report: () => report(w),
                            apply: (s: RepairStep) => {
                                if (steps.length === cut)
                                    throw new Error('cut off');
                                steps.push(stepText(s));
                                const [to, op, body] = s.kind === 'raise' ? [KEEPER, 'raise', encodeRaise(s.op, s.shard)]
                                    : s.kind === 'abandon' ? [KEEPER, 'abandon', new Writer().u64(s.op).finish()]
                                        : [names.shard(stepShard(s)!), 'repair', encodeStep(s)!];
                                const r = w.deliver(DRIVER, to, op, body);
                                assert.equal(r.status, 200, `${stepText(s)}: ${new TextDecoder().decode(r.body)}`);
                            },
                            wait: () => w.step(),
                        });
                        off = false;
                    }
                    catch (e) {
                        assert(e instanceof Error && e.message === 'cut off', `${e}`);
                    }
                    if (again)
                        repairHeld(w, false);
                    w.hold = undefined;
                    for (let i = 0; i < 2000 && w.step(); i++) { /* settle */ }
                    noWriteLost(w, before, `${context}: ${steps}`);
                    assert(off || steps.some(s => s.startsWith('aside 1 ')), `the copy is kept aside: ${steps}`);
                    if (again || !off) {
                        for (const n of [0, 1])
                            assert.equal(loadChange(w.env(names.shard(n))), undefined, `${context}: still changing after ${steps}`);
                        assert(!keeperBusy(w), context);
                    }
                }
                finally {
                    w.close();
                }
            }
    });
/** Restores of each actor (the source, the target, the keeper and the
 * directory) to each earlier step of a split, of a merge and of a split
 * with one reopening, the others
 * left at the end or in the middle of the change; then the source and the
 * target together at every pair of steps. Held and repaired: no point
 * served by two that was not at the restore, after every event; no row
 * deleted that is not older than what is served after (see `repairHeld`),
 * during the repair or once the hold is lifted; once clean and lifted, the
 * map and the shards agree. What no rule can
 * choose (`none`) is left in the report. One history of each by default,
 * as the Rust SDK's; `WASMKEEP_SHARD_SEEDS` runs more (N seeds: N / 60 + 1
 * histories of each). */
test('repair: restores of each actor to each earlier step', () => {
    const asked = Number(process.env.WASMKEEP_SHARD_SEEDS ?? '');
    const histories = Number.isInteger(asked) && asked > 0 ? Math.floor(asked / 60) + 1 : 1;
    const outcomes = new Map<string, number>(), count = (k: string) => outcomes.set(k, (outcomes.get(k) ?? 0) + 1);
    for (let h = 0; h < histories; h++)
        // Three kinds of history: a split, a merge, and a split with one
        // reopening (#835).
        for (const kind of ['split', 'merge', 'reopen']) {
            const merge = kind === 'merge', seed = (merge ? 80 : 81) + 2 * h;
            const f = kind === 'reopen' ? framesReopened(seed) : frames(seed, merge), end = f.length - 1;
            const actors = [names.shard(0), names.shard(1), KEEPER, 'directory'];
            const cases: [number, [string, number][]][] = [];
            for (let last = 1; last <= end; last++)
                for (const who of actors)
                    for (let t = 0; t < last; t++)
                        cases.push([last, [[who, t]]]);
            for (let a = 0; a < f.length; a++)
                for (let b = 0; b < f.length; b++)
                    cases.push([end, [[names.shard(0), a], [names.shard(1), b]]]);
            for (const [last, back] of cases) {
                const context = `seed=${seed} ${kind} last=${last} ${back.map(([n, t]) => `${n}@${t}`).join(' ')}`;
                const w = restored(seed, f[last], back.map(([n, t]) => [n, f[t]]));
                try {
                    // A range `check` reads as lost or stale at the restore
                    // (#786) is the operator's: repair refuses it whole,
                    // before any step, and names it.
                    w.hold = 'm';
                    const gone = report(w).lines.filter(l => l.kind === 'lost' || l.kind === 'stale').map(lineText);
                    const atRestore = [...rows(w).keys()].sort(), steps: string[] = [];
                    let r: ReturnType<typeof report>;
                    try {
                        [r] = repairHeld(w, false, steps);
                    }
                    catch (e) {
                        if (e instanceof ShardError && e.kind === 'refused' && gone.length > 0 && e.message.startsWith(`${gone[0]}: `)) {
                            assert.deepEqual(steps, [], `${context}: steps before the refusal`);
                            assert.deepEqual([...rows(w).keys()].sort(), atRestore, `${context}: rows changed before the refusal`);
                            count(gone[0].split(' ')[0]);
                            continue;
                        }
                        throw new Error(`${context}: ${(e as Error).message}`, { cause: e });
                    }
                    assert.deepEqual(gone, [], `${context}: repaired past ${gone}`);
                    if (r.clean) {
                        lifted(w, context);
                        count('clean');
                    }
                    else
                        for (const l of r.lines.filter(blocks)) {
                            assert.equal(l.kind, 'unserved', `${context}: ${lineText(l)} left after ${steps}`);
                            count('none');
                        }
                }
                finally {
                    w.close();
                }
            }
        }
    assert((outcomes.get('clean') ?? 0) > 0, `${[...outcomes]}`);
    console.log(`restores (${histories} of each history): ${[...outcomes].map(([k, n]) => `${k} ${n}`).join(', ')}`);
});
