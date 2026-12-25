import { test } from 'node:test';
import assert from 'node:assert/strict';
import { World, HALF, KEEPER, Rng, type Fate } from './shard-model';
import { loadChange, saveChange, rangesIn, admitIn, recordDelta, pt, heldIn, wakeIfLost } from '../src/shard-node';
import { decodePage, decodeProgress, encodeProgress, encodeAsk, decodeShardStatus, decodeKeeperStatus, parseRefusal, defaultConfig, u64s, one, Names, type Ask } from '../src/shard-state';
import { analyze, decodeShardView, lineText } from '../src/shard-restore';
import { KvStore, keyRequest, listRequest, onAlarmWith } from '../src/kv-mapped';
import { encodeStep, type RepairStep } from '../src/shard-repair';
import { decodeListing } from '../src/kv-map-client';
import { Writer, Reader, toBytes, hex } from '../src/wire';
import { point, lookup } from '../src/directory-state';
const split: Ask = { lo: 0n, hi: undefined, kind: { kind: 'split', at: HALF } };
function prepare(kind: string, seed = 100): World {
    const w = new World(seed);
    if (kind !== 'split') {
        w.start(split);
        w.finish();
    }
    w.start(kind === 'split' ? split : kind === 'left' ? { lo: HALF, hi: undefined, kind: { kind: 'merge', keep: 'left' } } : { lo: 0n, hi: HALF, kind: { kind: 'merge', keep: 'right' } });
    return w;
}
for (const kind of ['split', 'left', 'right'])
    for (const side of ['source', 'target', 'keeper'])
        for (const upload of [false, true])
            test(`model kills every storage/call step: ${kind}, ${side}, upload=${upload}`, () => {
                const who = side === 'keeper' ? KEEPER : (side === 'source') === (kind !== 'left') ? 'kv/m.0' : 'kv/m.1';
                let kills = 0;
                for (let k = 1;; k++) {
                    const w = prepare(kind);
                    w.killAt = [who, k];
                    w.upload = upload;
                    w.faults = true;
                    try {
                        for (let n = 0; n < 1500 && w.step(); n++) { /* one event, then the invariant */ }
                        w.finish();
                        if (!w.kills) {
                            assert(kills > 10, `only ${kills} kills`);
                            break;
                        }
                        kills++;
                        assert(k < 1200, 'unbounded sweep');
                    }
                    finally {
                        w.close();
                    }
                }
                console.log(`${kind} ${side} upload=${upload}: ${kills} kill positions`);
            });
test('model deterministic random schedules: 24 seeds, splits and merges, late/lost/duplicate calls', () => {
    let kills = 0, pages = 0;
    for (let seed = 0; seed < 24; seed++) {
        const w = new World(10000 + seed, 16), rng = new Rng(seed);
        try {
            w.randomFaults = true;
            w.upload = seed % 3 === 0;
            for (let c = 0; c < 4; c++) {
                w.faults = false;
                const entries = w.directory.map.entries;
                const ask: Ask = entries.length === 1 ? { lo: 0n, hi: undefined, kind: { kind: 'split', at: HALF } } : rng.chance(.5) ? { lo: HALF, hi: undefined, kind: { kind: 'merge', keep: 'left' } } : { lo: 0n, hi: HALF, kind: { kind: 'merge', keep: 'right' } };
                w.start(ask);
                w.faults = true;
                for (let i = 0; i < 150; i++) {
                    if (!w.step())
                        break;
                    if (i % 3 === 0)
                        w.put(toBytes('k' + (i % 16)), toBytes(`s${seed}c${c}i${i}`));
                    if (i % 7 === 0 && w.late.length) {
                        w.faults = false;
                        w.drain();
                        w.faults = true;
                    }
                }
                w.finish();
            }
            kills += w.kills;
            pages += w.calls.get('page') ?? 0;
        }
        finally {
            w.close();
        }
    }
    assert(kills >= 24, `${kills} kills`);
    assert(pages > 24 * 20, `${pages} pages`);
    console.log(`24 seeds: ${kills} kills, ${pages} pages`);
});
test('model cancellation, stale begin/cancel, and directory conflict after seal', () => {
    for (const mode of ['asked', 'copying', 'closed', 'failed']) {
        const w = new World();
        try {
            const source = w.start(split), request = loadChange(w.env(source))!.request;
            if (mode === 'copying')
                w.step();
            if (mode === 'closed') {
                w.script = (_f, _t, op) => op === 'page' || op === 'progress' ? 'deliver' : 'deliver';
                let blocked = false;
                w.script = (_f, _t, op, b) => { if (op === 'page' && decodePage(b).last > 0n && !blocked) {
                    blocked = true;
                    return 'before';
                } return 'deliver'; };
                for (let i = 0; i < 100 && loadChange(w.env(source))?.step !== 'closed'; i++)
                    w.step();
                assert.equal(loadChange(w.env(source))?.step, 'closed');
            }
            if (mode === 'failed')
                w.script = (_f, _t, op) => op === 'commit' ? 'bump' : 'deliver';
            else
                assert.equal(w.deliver('driver/main', source, 'cancel', new Writer().u64(0).bytes(request).finish()).status, 200);
            if (mode === 'failed')
                while (w.step()) { /* run scripted directory refusal */ }
            w.finish();
            assert.equal(w.directory.map.entries.length, 1);
            const status = decodeShardStatus(w.deliver('driver/main', source, 'status', new Uint8Array()).body);
            assert.equal(status.outcomes[0][2], 'cancelled');
            w.start(split);
            assert.equal(w.deliver('driver/main', source, 'cancel', new Writer().u64(0).bytes(request).finish()).status, 409);
            w.finish();
        }
        finally {
            w.close();
        }
    }
});
test('model late seal, reopening and a held range refuses until its flush', () => {
    const w = new World();
    try {
        const source = w.start(split);
        let late = false;
        w.script = (_f, _t, op, b) => { if (op === 'page' && decodePage(b).last > 0n && !late) {
            late = true;
            return 'late';
        } return 'deliver'; };
        for (let i = 0; i < 100 && !late; i++)
            w.step();
        assert(late);
        w.now += 6000n;
        w.uploading = true;
        w.step();
        const r = loadChange(w.env(source))!;
        assert.equal(r.step, 'copying');
        assert.equal(r.round, 2n);
        assert.equal(admitIn(w.env(source), HALF).kind, 'closed');
        w.uploading = false;
        w.drain();
        w.finish();
        assert.equal(w.directory.map.entries.length, 2);
    }
    finally {
        w.close();
    }
});
test('model walk end learned from progress, stalled status and give-up', () => {
    const w = new World();
    try {
        const source = w.start(split);
        let lost = false;
        w.script = (_f, _t, op, b) => { if (op === 'page' && decodePage(b).end[0] === 2 && !lost) {
            lost = true;
            return 'after';
        } return 'deliver'; };
        while (!lost)
            w.step();
        const before = loadChange(w.env(source))!;
        assert.equal(before.walked, undefined);
        // Hold the fence after progress learns the lost final walk page.
        before.fenceAfter = w.now + 10000n;
        saveChange(w.env(source), before);
        w.step();
        const row = loadChange(w.env(source))!;
        assert(row.walked !== undefined);
        assert.equal(row.step, 'copying');
        w.config.stallAfterMs = 100n;
        w.config.giveUpAfterMs = 200n;
        w.now = row.walked! + 100n;
        const status = decodeShardStatus(w.deliver('driver/main', source, 'status', new Uint8Array()).body);
        assert.equal(status.change?.stalled, true);
        w.now += 100n;
        w.actors.get(source)!.alarm = w.now;
        w.step();
        w.finish();
        assert.equal(w.directory.map.entries.length, 1);
        assert.equal(decodeShardStatus(w.deliver('driver/main', source, 'status', new Uint8Array()).body).outcomes[0][2], 'cancelled');
    }
    finally {
        w.close();
    }
});
test('store page byte/row bounds, oversize singleton, cursor end and CAS/expiry/seal', () => {
    const w = new World(100, 0);
    try {
        const env = w.env('kv/m.0');
        for (let i = 0; i < 6; i++)
            w.put(toBytes('p' + i), new Uint8Array(i === 1 ? 200 : 20));
        let cursor: [
            bigint,
            Uint8Array
        ] | undefined, total = 0, pages = 0;
        for (;;) {
            const [rows, more] = KvStore.rowsAfter(env, 0n, undefined, cursor, 2, 50);
            assert(rows.length > 0 && rows.length <= 2);
            total += rows.length;
            pages++;
            const size = rows.reduce((n, r) => n + r.key.length + r.data.length - 20, 0);
            assert(size <= 50 || rows.length === 1);
            cursor = [rows.at(-1)!.point, rows.at(-1)!.key];
            if (!more)
                break;
        }
        assert.equal(total, 6);
        assert(pages >= 3);
        assert.deepEqual(KvStore.rowsAfter(env, 0n, undefined, cursor, 2, 50), [[], false]);
        const key = toBytes('ttl');
        keyRequest(env, key, { kind: 'put', value: toBytes('x'), options: { ttlMs: 5n } });
        w.now += 5n;
        assert.equal(keyRequest(env, key, { kind: 'get' }).status, 404);
        assert.equal(keyRequest(env, key, { kind: 'put', value: toBytes('y'), options: { expect: 'absent' } }).status, 200);
        assert.throws(() => keyRequest(env, key, { kind: 'put', value: toBytes('z'), options: { expect: { version: 1n } } }));
        const [ranges, keys] = decodeListing(listRequest(env, toBytes('p'), undefined, 100).body);
        assert.equal(keys.length, 6);
        assert.equal(ranges.length, 1);
    }
    finally {
        w.close();
    }
});
test('a delta key leaves only on the answer naming its page', () => {
    const w = new World(111, 16);
    try {
        const source = w.start(split);
        while (loadChange(w.env(source))?.cursor[0] !== 2)
            w.step();
        const moving = [...w.known.values()].filter(e => point(e.key) >= HALF).slice(0, 3);
        assert.equal(moving.length, 3);
        for (const e of moving)
            w.put(e.key, toBytes('changed'));
        const env = w.env(source), call = env.call;
        env.call = (to, op, body) => {
            const reply = call(to, op, body);
            if (op === 'page' && reply.status === 200) {
                const p = decodeProgress(reply.body);
                p.lastId = new Uint8Array([99]);
                return { ...reply, body: encodeProgress(p) };
            }
            return reply;
        };
        onAlarmWith(env, w.config);
        assert.equal(w.env(source).query('SELECT count(*) FROM wasmkeep_shard_delta')[0][0], 3n);
        w.step();
        assert((w.env(source).query('SELECT count(*) FROM wasmkeep_shard_delta')[0][0] as bigint) < 3n);
        w.finish();
    }
    finally {
        w.close();
    }
});
test('a grant and a copied value never outrun the source flush', () => {
    const w = new World(123, 16);
    try {
        const source = w.start(split);
        w.uploading = true;
        w.step();
        assert.equal(w.calls.get('begin') ?? 0, 0);
        w.uploading = false;
        w.step();
        const key = [...w.known.values()].find(e => point(e.key) >= HALF)!.key;
        keyRequest(w.env(source), key, { kind: 'put', value: toBytes('unuploaded'), options: { durable: false } });
        const pages = w.calls.get('page');
        w.uploading = true;
        w.step();
        assert.equal(w.calls.get('page'), pages);
        w.restart(source);
        w.uploading = false;
        w.finish();
    }
    finally {
        w.close();
    }
});
test('keeper remembers busy and old requests; late pages cannot recreate an ended change', () => {
    const w = new World();
    try {
        const source = w.start(split), request = loadChange(w.env(source))!.request;
        w.step();
        const begin = encodeAsk(split, new Writer().bytes(request)).finish();
        const original = w.deliver(source, KEEPER, 'begin', begin);
        assert.equal(original.status, 200);
        const other = encodeAsk(split, new Writer().bytes(u64s(1n))).finish();
        assert.equal(w.deliver('kv/m.2', KEEPER, 'begin', other).status, 409);
        let page: Uint8Array | undefined;
        w.script = (_f, _t, op, body) => { if (op === 'page')
            page = body; return 'deliver'; };
        while (w.step()) { /* let the last page arrive */ }
        w.finish();
        assert.equal(w.deliver(source, KEEPER, 'begin', begin).status, 200);
        assert.equal(w.deliver('kv/m.2', KEEPER, 'begin', other).status, 409);
        assert.equal(w.deliver(source, 'kv/m.1', 'page', page!).status, 409);
        assert.equal(w.deliver('driver/main', KEEPER, 'begin', begin).status, 403);
        assert.equal(loadChange(w.env('kv/m.1')), undefined);
    }
    finally {
        w.close();
    }
});
function targetAt(w: World, source: string, step: string): [string, Uint8Array] {
    for (let i = 0; i < 2000; i++) {
        const c = loadChange(w.env(source));
        if (c?.peer !== undefined && c.op !== undefined && loadChange(w.env(c.peer))?.step === step)
            return [c.peer, u64s(c.op)];
        assert(w.step(), 'the change ended first');
    }
    throw new Error('the target never reached ' + step);
}
test('a retried done is answered only once the end is in the bucket', () => {
    const w = new World();
    try {
        const source = w.start(split), [target, op] = targetAt(w, source, 'open');
        w.uploading = true;
        assert.equal(w.deliver(source, target, 'done', op).status, 503);
        assert.equal(loadChange(w.env(target)), undefined, 'committed, not in the bucket');
        assert.equal(w.deliver(source, target, 'done', op).status, 503, 'a retry answered before the end landed');
        w.uploading = false;
        assert.equal(w.deliver(source, target, 'done', op).status, 200);
        w.restart(target);
        assert.equal(loadChange(w.env(target)), undefined, 'the restored target holds it');
        // The source did not send that `done`: it has not cleaned. It deletes
        // nothing on an end it did not ask for, and the change is over.
        keptAside(w, source, rowsOf(w, source));
        assert.equal(w.directory.map.entries.length, 2);
    }
    finally {
        w.close();
    }
});
const names = new Names('kv', 'm');
const rowsOf = (w: World, name: string): string[] => w.env(name).query('SELECT key, version FROM wasmkeep_shard_kv ORDER BY key').map(r => `${hex(r[0] as Uint8Array)} ${r[1]}`);
/** The change ends with every row that the source had then, its range aside. */
function keptAside(w: World, source: string, had: string[]): void {
    for (let i = 0; i < 2000 && w.step(); i++) { /* settle */ }
    assert.deepEqual(rowsOf(w, source), had, 'the source deleted rows');
    assert.equal(loadChange(w.env(source)), undefined, 'the source still changes');
    assert(rangesIn(w.env(source))[0].some(r => r.lo === HALF && r.state === 'aside'));
    assert.equal(decodeKeeperStatus(w.deliver('driver/main', KEEPER, 'status', new Uint8Array()).body).current, undefined);
    assert(new TextDecoder().decode(w.deliver('driver/main', source, 'status', new Uint8Array()).body).includes('not cleaned'));
}
/** The target ends the change with its copy aside, as a repair of 0.18.5 did
 * before it was cut off; or it was put back to after its end. */
for (const step of ['sealed', 'cleaning'] as const)
    test(`a ${step} source whose target ended the change deletes nothing on that`, () => {
        const w = new World(104, 24);
        w.config = { ...w.config, cleanRows: 2 };
        try {
            const source = w.start(split), rows = () => rowsOf(w, source);
            const all = rows().length;
            let batches = 0;
            w.script = (_f, _t, op) => op === 'commit' && step === 'sealed' ? 'before' : 'deliver';
            const there = () => loadChange(w.env(source))?.step === step && (step === 'sealed' || rows().length < all);
            for (; !there() && batches < 2000; batches++)
                w.step();
            assert(there(), step);
            const target = names.shard(1), row = loadChange(w.env(target))!;
            w.hold = 'm';
            const end: RepairStep = row.step === 'open' ? { kind: 'end-target', shard: 1n, op: row.op! } : { kind: 'aside', shard: 1n, lo: row.lo, hi: row.hi, op: row.op! };
            assert.equal(w.deliver('driver/main', target, 'repair', encodeStep(end)!).status, 200);
            w.hold = undefined;
            w.script = undefined;
            keptAside(w, source, rows());
        }
        finally {
            w.close();
        }
    });
test('a change whose answers were lost, each once, ends with its rows moved', () => {
    for (const lost of ['open', 'done', 'end', 'commit', 'page']) {
        const w = new World(105, 24);
        try {
            const source = w.start(split);
            let left = 2;
            w.script = (_f, _t, op) => op === lost && left > 0 ? (left--, 'after') : 'deliver';
            for (let i = 0; i < 2000 && w.step(); i++) { /* to the end */ }
            assert.equal(left, 0, lost);
            w.finish();
            assert(!rangesIn(w.env(source))[0].some(r => r.state === 'aside'), lost);
        }
        finally {
            w.close();
        }
    }
});
test('a target opens only the copy that the source names, and any of a source before 0.19', () => {
    const w = new World(106, 24);
    try {
        const source = w.start(split);
        w.script = (_f, _t, op) => op === 'open' ? 'before' : 'deliver';
        for (let i = 0; i < 2000 && loadChange(w.env(source))?.step !== 'committed'; i++)
            w.step();
        const r = loadChange(w.env(source))!, [target, op] = [r.peer!, r.op!];
        const old = () => new Writer().u64(op).u64(r.round).u64(r.version!);
        const of = (id: Uint8Array) => old().u64(r.lo).u64(0).u64(0).bytes(id).finish();
        const ask = (body: Uint8Array) => { const a = w.deliver(source, target, 'open', body); return `${a.status} ${new TextDecoder().decode(a.body)}`; };
        assert(ask(of(new Uint8Array(16))).startsWith("409 not sealed by that copy's last page"));
        assert(ask(old().finish()).startsWith('200'));
        assert(ask(of(new Uint8Array(16))).startsWith('409 other:'));
        assert(ask(of(loadChange(w.env(target))!.lastId)).startsWith('200'));
        // What this source adds is nothing to a target before 0.19.
        assert.deepEqual(one(of(new Uint8Array(16)), 3), [op, r.round, r.version]);
        w.script = undefined;
        w.finish();
    }
    finally {
        w.close();
    }
});
test('a copy whose cleanup has begun has no seal, takes no page, and is copied again', () => {
    for (const op of ['drop', 'reset'] as const) {
        const w = new World(108, 24);
        try {
            const source = w.start(split), pages: Uint8Array[] = [];
            w.script = (_f, _t, o, body) => { if (o === 'page')
                pages.push(body); return o === 'open' ? 'before' : 'deliver'; };
            for (let i = 0; i < 2000 && loadChange(w.env(source))?.step !== 'committed'; i++)
                w.step();
            const c = loadChange(w.env(source))!, target = c.peer!, copy = () => loadChange(w.env(target))!;
            assert(copy().step === 'incoming' && copy().sealed === 1n);
            // The first batch of a cleanup, and its caller is gone.
            const r = w.deliver(source, target, op, op === 'drop' ? u64s(c.op!) : u64s(c.op!, 2n));
            assert(r.status === 200 && hex(r.body) === hex(u64s(0n)), 'one batch, not the last');
            w.env(target).flush();
            w.restart(target);
            assert.equal(copy().sealed, 0n, op);
            assert(rowsOf(w, target).length > 0);
            const late = w.deliver(source, target, 'page', pages.at(-1)!);
            assert(late.status === 409 && new TextDecoder().decode(late.body).startsWith('emptying:'));
            w.hold = 'm';
            const open: RepairStep = { kind: 'open', shard: 1n, lo: c.lo, hi: c.hi, op: c.op!, version: 2n };
            assert.equal(w.deliver('driver/main', target, 'repair', encodeStep(open)!).status, 409, 'a repair opened it');
            w.hold = undefined;
            // The source sends the copy again, and the change ends.
            w.finish();
            assert.equal(w.directory.map.entries.length, 2);
        }
        finally {
            w.close();
        }
    }
});
// #920, as the Rust SDK's test of that name.
test('a page confirmed by progress counts for the guard', () => {
    const w = new World(109, 40);
    try {
        const source = w.start(split), target = names.shard(1), keys = [...w.known.values()].map(e => e.key).filter(k => point(k) >= HALF);
        const until = (what: string, done: () => boolean) => {
            for (let i = 0; i < 2000 && !done(); i++)
                w.step();
            assert(done(), what);
        };
        // The answer to one page of the walk is lost: `progress` confirms it.
        let lost = false;
        w.script = (_f, _t, op) => op === 'page' && !lost ? (lost = true, 'after') : 'deliver';
        const walked = () => hex(loadChange(w.env(source))?.cursor ?? new Uint8Array()) === '02';
        until('two pages', () => (loadChange(w.env(target))?.have ?? 0n) >= 2n);
        assert(!walked() && lost);
        // More writes than a page holds: a page of them leaves while the source
        // still copies.
        for (const k of keys)
            w.put(k, toBytes('acknowledged'));
        const sent = () => keys.filter(k => { const r = KvStore.row(w.env(target), k); return r && hex(r.data).includes(hex(toBytes('acknowledged'))); }).length;
        until("the walk's end", walked);
        // One page back, from the last that left in that event.
        let back = w.bucketOf(target);
        const before = sent();
        w.script = (_f, _t, op) => { if (op === 'page')
            back = w.bucketOf(target); return 'deliver'; };
        until('a page of the writes', () => sent() > before);
        assert.equal(loadChange(w.env(source))!.step, 'copying');
        w.putBack(target, back);
        until("the split's end", () => loadChange(w.env(source)) === undefined);
        assert.equal(sent(), keys.length, 'an acknowledged write is on no shard');
    }
    finally {
        w.close();
    }
});
test('a cancel is answered only once it is in the bucket', () => {
    for (const step of ['asked', 'copying'] as const) {
        const w = new World(107, 16);
        try {
            const source = w.start(split), row = () => loadChange(w.env(source))!;
            for (let i = 0; i < 2000 && row().step !== step; i++)
                w.step();
            const ask = () => w.deliver('driver/main', source, 'cancel', new Writer().u64(0n).bytes(row().request).finish()).status;
            w.uploading = true;
            assert.equal(ask(), 503, step);
            assert.equal(ask(), 503, 'a second one');
            w.restart(source);
            w.uploading = false;
            assert.equal(ask(), 200, step);
            w.restart(source);
            assert(row().cancel || row().step === 'cancelling', step);
            w.finish();
            assert.equal(w.directory.map.entries.length, 1, step);
        }
        finally {
            w.close();
        }
    }
});
test('a retried drop is answered only once the end is in the bucket', () => {
    const w = new World(100, 16);
    try {
        const source = w.start(split), [target, op] = targetAt(w, source, 'incoming');
        const request = loadChange(w.env(source))!.request;
        assert.equal(w.deliver('driver/main', source, 'cancel', new Writer().u64(0n).bytes(request).finish()).status, 200);
        w.uploading = true;
        let refused = 0;
        for (let i = 0; i < 40; i++) {
            const r = w.deliver(source, target, 'drop', op);
            assert(!(r.status === 200 && hex(r.body) === hex(u64s(1n))), 'a drop answered ended before the end landed');
            refused += r.status === 503 ? 1 : 0;
        }
        assert.equal(loadChange(w.env(target)), undefined, 'ended here, not in the bucket');
        assert(refused >= 2, 'the end was retried');
        w.uploading = false;
        const r = w.deliver(source, target, 'drop', op);
        assert.deepEqual([r.status, hex(r.body)], [200, hex(u64s(1n))]);
        w.restart(target);
        assert.equal(loadChange(w.env(target)), undefined, 'the restored target holds it');
        w.finish();
        assert.equal(w.directory.map.entries.length, 1);
    }
    finally {
        w.close();
    }
});
// ADR 0049, section 9, the hold: while `WASMKEEP_SHARD_HOLD` names the map,
// every shard answers `503 held` to keys, listings, `start` and `cancel`,
// and its alarm takes no step of a change; `status` and `inspect` are
// served. Once it is lifted the change resumes and ends.
test('model: the hold refuses keys and stops every step', () => {
    const w = new World(40);
    try {
        const names = new Names('kv', 'm'), source = w.start(split);
        // The change is granted and copying.
        for (let i = 0; i < 20 && loadChange(w.env(source))?.step !== 'copying'; i++)
            w.step();
        const before = loadChange(w.env(source))!;
        assert.equal(before.step, 'copying');
        const ranges = (n: number) => rangesIn(w.env(names.shard(n)));
        const [r0, r1] = [ranges(0), ranges(1)];
        const fire = (name: string) => { const a = w.actors.get(name)!; a.alarm = undefined; onAlarmWith(w.env(name), w.config); };
        const heldText = (r: { status: number; body: Uint8Array }) => r.status === 503 && new TextDecoder().decode(r.body).startsWith('held') && parseRefusal(r.status, r.body) === undefined;
        w.hold = 'other, m';
        for (let i = 0; i < 20; i++) {
            w.now += 1000n;
            fire(source);
            fire(names.shard(1));
        }
        assert.deepEqual(loadChange(w.env(source)), before, 'a held source took a step');
        assert.deepEqual([ranges(0), ranges(1)], [r0, r1]);
        // The alarm stays set, to look again.
        assert(w.actors.get(source)!.alarm !== undefined);
        for (let k = 0; k < 8; k++)
            for (const n of [0, 1]) {
                const a = keyRequest(w.env(names.shard(n)), toBytes('k' + k), { kind: 'get' });
                assert(heldText(a), `k${k} on ${n}: ${a.status}`);
            }
        assert(heldText(listRequest(w.env(source), new Uint8Array(), undefined, 100)));
        assert(heldText(w.deliver('driver/main', source, 'start', encodeAsk({ lo: 0n, hi: HALF, kind: { kind: 'split', at: 1n << 62n } }).finish())));
        assert(heldText(w.deliver('driver/main', source, 'cancel', new Writer().u64(before.op ?? 0n).bytes(before.request).finish())));
        assert.equal(w.deliver('driver/main', source, 'status', new Uint8Array()).status, 200);
        // The keeper is never held.
        assert(!heldIn(w.env(KEEPER)));
        const report = (highest: bigint) => {
            const shards = [];
            for (let n = 0n; n <= highest; n++) {
                const r = w.deliver('driver/main', names.shard(n), 'inspect', new Uint8Array());
                shards.push(r.status === 200 ? decodeShardView(r.body) : undefined);
            }
            const keeper = decodeKeeperStatus(w.deliver('driver/main', KEEPER, 'status', new Uint8Array()).body);
            return { shards, lines: analyze(names, highest, shards, keeper, w.directory.map).map(lineText) };
        };
        const held = report(1n);
        assert(held.shards.every(v => v?.held), 'every shard held');
        assert(!held.lines.includes('not-held 0'));
        // The rows are counted: the source's ranges hold every key.
        assert((held.shards[0]?.ranges[0]?.rows ?? 0n) > 0n);
        // Another map's hold does not hold this one.
        w.hold = 'mm';
        assert(report(1n).lines.includes('not-held 0'));
        // Lifted: the change resumes and ends.
        w.hold = undefined;
        w.finish();
        assert.equal(w.directory.map.entries.length, 2);
    }
    finally {
        w.close();
    }
});
/** #686, item 1: a source put back to an older round of its change, or to
 * an earlier point of the same round, while its target holds pages the
 * restore took back. The first last page is applied and its answer lost,
 * the target is then out of reach until the source reopens (round 2), and
 * keys are written throughout. The source is put back alone to each
 * earlier copy of its bucket; once every alarm has run, each key reads what
 * the source held at the restore, never the newer copy or a mix. */
test('model: a source put back behind its target never keeps the copy the restore took back (#686)', () => {
    const value = (w: World, name: string, key: Uint8Array): string | undefined => {
        const r = KvStore.row(w.env(name), key);
        if (!r)
            return;
        const rd = new Reader(r.data);
        rd.u64();
        rd.u64();
        return hex(rd.bytes()!);
    };
    const keys = Array.from({ length: 16 }, (_, i) => toBytes('k' + i));
    // One history, with the source's bucket after each event.
    const history = (): { copies: { round: bigint; step: string; snap: unknown }[]; w: World } => {
        const w = new World(7, 16);
        w.config = { ...w.config, giveUpAfterMs: 0n };
        const source = w.start(split);
        let seenLast = false, blocked = 0, opens = 0;
        w.script = (_f, to, op, b) => {
            if (op === 'page' && !seenLast && decodePage(b).last > 0n) {
                seenLast = true;
                return 'after';
            }
            if (seenLast && to === 'kv/m.1' && blocked < 6) {
                blocked++;
                return 'before';
            }
            if (op === 'open' && opens < 3) {
                opens++;
                return 'before';
            }
            return 'deliver';
        };
        const copies: { round: bigint; step: string; snap: unknown }[] = [];
        for (let i = 0; i < 400; i++) {
            if (!w.step())
                break;
            if (i % 2 === 0)
                w.put(keys[i % keys.length], toBytes(`h${i}`));
            const r = loadChange(w.env(source));
            if (r && r.op !== undefined)
                copies.push({ round: r.round, step: r.step, snap: w.bucketOf(source) });
            const t = loadChange(w.env('kv/m.1'));
            // Stop with the target holding round 2's pages, before it opens.
            if (r && r.round >= 2n && t?.step === 'incoming' && t.sealed >= 2n)
                break;
        }
        return { copies, w };
    };
    const probe = history();
    const t = loadChange(probe.w.env('kv/m.1'));
    probe.w.close();
    assert(t && t.step === 'incoming' && t.sealed >= 2n, `target ${t?.step} sealed ${t?.sealed}`);
    const olders = probe.copies.filter(c => ['copying', 'closed'].includes(c.step)).length;
    assert(olders > 4, `${olders} earlier copies`);
    let cases = 0;
    for (let n = 0; n < probe.copies.length; n++) {
        const { copies, w } = history();
        try {
            const back = copies[n];
            if (!['copying', 'closed'].includes(back.step))
                continue;
            w.putBack('kv/m.0', back.snap as never);
            const expected = keys.map(k => value(w, 'kv/m.0', k));
            for (let i = 0; i < 3000; i++) {
                for (const [name] of w.actors)
                    wakeIfLost(w.env(name));
                if (!w.step())
                    break;
            }
            for (const [name] of w.actors)
                assert.equal(loadChange(w.env(name)), undefined, `copy ${n}: ${name} still changing`);
            keys.forEach((k, i) => {
                const named = lookup(w.directory.map, point(k)).target;
                assert.equal(value(w, named, k), expected[i], `copy ${n} (round ${back.round}, ${back.step}): k${i} on ${named}`);
            });
            cases++;
        }
        finally {
            w.close();
        }
    }
    assert(cases > 4, `${cases} cases`);
    console.log(`#686: ${cases} restores of the source behind its target`);
});
/** #786: a target put back by a restore behind a source that has begun its
 * cleaning, in a split whose first `open` calls are lost. The target is put
 * back alone to each earlier copy of its bucket where it has not opened the
 * range. Holding the copy sealed in the source's round, it is opened again
 * and the change ends, every key reading that copy; any other, the source
 * deletes no more of its rows and stays `cleaning`. */
test('model: a source cleaning never deletes the last copy of a target put back before it opened (#786)', () => {
    const value = (w: World, name: string, key: Uint8Array): string | undefined => {
        const r = KvStore.row(w.env(name), key);
        if (!r)
            return;
        const rd = new Reader(r.data);
        rd.u64();
        rd.u64();
        return hex(rd.bytes()!);
    };
    const keys = Array.from({ length: 16 }, (_, i) => toBytes('k' + i));
    const upper = keys.filter(k => point(k) >= HALF);
    type Copy = { step?: string; sealed: bigint; snap: unknown };
    const history = (): { copies: Copy[]; w: World; round: bigint } => {
        const w = new World(11, 16);
        w.config = { ...w.config, giveUpAfterMs: 0n };
        const source = w.start(split);
        let opens = 0;
        w.script = (_f, _to, op) => {
            if (op === 'open' && opens < 3) {
                opens++;
                return 'before';
            }
            return 'deliver';
        };
        const copies: Copy[] = [];
        for (let i = 0; i < 400; i++) {
            if (!w.step())
                break;
            if (i % 2 === 0)
                w.put(keys[i % keys.length], toBytes(`h${i}`));
            const t = loadChange(w.env('kv/m.1'));
            copies.push({ step: t?.step, sealed: t?.sealed ?? 0n, snap: w.bucketOf('kv/m.1') });
            const r = loadChange(w.env(source));
            if (r?.step === 'cleaning')
                return { copies, w, round: r.round };
        }
        throw new Error('the source never reached its cleaning');
    };
    const seen = { opened: 0, kept: 0 };
    const probe = history();
    probe.w.close();
    for (let n = 0; n < probe.copies.length; n++) {
        if (probe.copies[n].step === 'open')
            continue;
        const { copies, w, round } = history();
        try {
            const back = copies[n];
            w.putBack('kv/m.1', back.snap as never);
            const sealed = back.step === 'incoming' && back.sealed === round;
            const onSource = upper.map(k => value(w, 'kv/m.0', k));
            const onTarget = upper.map(k => value(w, 'kv/m.1', k));
            for (let i = 0; i < 3000; i++) {
                for (const [name] of w.actors)
                    wakeIfLost(w.env(name));
                if (!w.step())
                    break;
            }
            if (sealed) {
                for (const [name] of w.actors)
                    assert.equal(loadChange(w.env(name)), undefined, `copy ${n}: ${name} still changing`);
                upper.forEach((k, i) => assert.equal(value(w, 'kv/m.1', k), onTarget[i], `copy ${n}: key ${i}`));
                seen.opened++;
            }
            else {
                assert.equal(loadChange(w.env('kv/m.0'))?.step, 'cleaning', `copy ${n}`);
                assert.deepEqual(upper.map(k => value(w, 'kv/m.0', k)), onSource, `copy ${n}: the source deleted rows`);
                seen.kept++;
            }
        }
        finally {
            w.close();
        }
    }
    assert(seen.opened > 0 && seen.kept > 0, JSON.stringify(seen));
    console.log(`#786: ${JSON.stringify(seen)}`);
});
/** #686, item 1, inside one page: a page lost before it reaches the target,
 * writes in its range, then its retry (the same `seq`, what the writes left)
 * applied. A source put back between the two attempts has the rows as they
 * were and a mark of that `seq`; the target's `have` equals it, but holds
 * the other attempt. The source is put back to each copy of its bucket from
 * the lost attempt to the retry; once every alarm has run, each key reads
 * what the source held. (A walk page: this model fences right after the
 * walk, so no page of `delta` leaves while clients write; the Rust model
 * runs that case.) */
test('model: a source put back between two attempts of a page never keeps the later one (#686)', () => {
    const value = (w: World, name: string, key: Uint8Array): string | undefined => {
        const r = KvStore.row(w.env(name), key);
        if (!r)
            return;
        const rd = new Reader(r.data);
        rd.u64();
        rd.u64();
        return hex(rd.bytes()!);
    };
    const keys = Array.from({ length: 16 }, (_, i) => toBytes('k' + i));
    // Keys the clients first write between the two attempts.
    const fresh = Array.from({ length: 8 }, (_, i) => toBytes('n' + i));
    const checked = [...keys, ...fresh];
    const isWalked = (b: Uint8Array) => b.length === 1 && b[0] === 2;
    const history = (seed: number, walk: boolean): { copies: unknown[]; w: World } => {
        const w = new World(seed, 16);
        w.config = { ...w.config, giveUpAfterMs: 0n };
        w.start(split);
        let lostSeq = 0n, lost = 0;
        w.script = (_f, _to, op, b) => {
            if (op === 'page' && lost < 1) {
                const p = decodePage(b);
                if (walk ? p.seq === BigInt(seed - 3) && !isWalked(p.after) : isWalked(p.after) && p.last === 0n && p.seq >= BigInt(seed - 4)) {
                    lostSeq = p.seq;
                    lost++;
                    return 'before';
                }
            }
            return 'deliver';
        };
        const copies: unknown[] = [];
        let burst = false;
        for (let i = 0; i < 600; i++) {
            if (!w.step())
                break;
            // The copy before this event's writes.
            if (lost > 0)
                copies.push(w.bucketOf('kv/m.0'));
            if (i % 2 === 0)
                w.put(keys[i % keys.length], toBytes(`h${i}`));
            // Once, after the lost attempt: every key written, new ones too.
            if (lost > 0 && !burst) {
                burst = true;
                for (const key of checked)
                    w.put(key, toBytes(`b${i}`));
            }
            const t = loadChange(w.env('kv/m.1'));
            if (lost >= 1 && t && (t.have ?? 0n) >= lostSeq) {
                return { copies, w };
            }
        }
        throw new Error('the lost page was never sent again');
    };
    let cases = 0;
    const failures: string[] = [];
    for (const walk of [true])
        for (const seed of [5, 6, 7, 8]) {
            const probe = history(seed, walk);
            const n = probe.copies.length;
            probe.w.close();
            for (let k = 0; k < n; k++) {
                const { copies, w } = history(seed, walk);
                try {
                    w.putBack('kv/m.0', copies[k] as never);
                    const expected = checked.map(key => value(w, 'kv/m.0', key));
                    for (let i = 0; i < 3000; i++) {
                        for (const [name] of w.actors)
                            wakeIfLost(w.env(name));
                        if (!w.step())
                            break;
                    }
                    for (const [name] of w.actors)
                        assert.equal(loadChange(w.env(name)), undefined, `${name} still changing`);
                    checked.forEach((key, i) => {
                        const named = lookup(w.directory.map, point(key)).target;
                        if (value(w, named, key) !== expected[i])
                            failures.push(`${walk ? 'walk' : 'delta'}, seed ${seed}, copy ${k}: k${i} on ${named}`);
                    });
                    cases++;
                }
                finally {
                    w.close();
                }
            }
        }
    assert(cases >= 8, `${cases} cases`);
    assert.deepEqual(failures, [], `${failures.length} of ${cases} cases`);
});

/** #686, item 1, before the first page: a source put back to a copy where it
 * has sent no page of the change, asked or granted with its first
 * `progress` calls lost, while the target holds pages of the same round.
 * With no page sent, the source must not take the target's `have` and
 * cursor as its own: once every alarm has run, each key reads what the
 * source held. */
test('model: a source put back before its first page never keeps the target copy (#686)', () => {
    const value = (w: World, name: string, key: Uint8Array): string | undefined => {
        const r = KvStore.row(w.env(name), key);
        if (!r)
            return;
        const rd = new Reader(r.data);
        rd.u64();
        rd.u64();
        return hex(rd.bytes()!);
    };
    const keys = Array.from({ length: 16 }, (_, i) => toBytes('k' + i));
    const nothingSent = new Uint8Array([...new TextEncoder().encode('wk-sent:'), 0, 0, 0, 0, 0, 0, 0, 0]);
    const before = (w: World): boolean => {
        const r = loadChange(w.env('kv/m.0'));
        return !!r && r.side === 'source' && (r.step === 'asked' || (r.op !== undefined && r.step === 'copying'))
            && (r.lastId.length === 0 || hex(r.lastId) === hex(nothingSent));
    };
    const history = (seed: number): { copies: [unknown, string][]; w: World } => {
        const w = new World(seed, 16);
        w.config = { ...w.config, giveUpAfterMs: 0n };
        let lost = 0;
        w.script = (_f, _to, op) => {
            if (op === 'progress' && lost < 3) {
                lost++;
                return 'before';
            }
            return 'deliver';
        };
        const copies: [unknown, string][] = [];
        for (const key of keys)
            w.put(key, toBytes('a'));
        w.start(split);
        for (let i = 0; i < 600; i++) {
            if (before(w))
                copies.push([w.bucketOf('kv/m.0'), loadChange(w.env('kv/m.0'))!.step]);
            if (!w.step())
                break;
            // Every key written after each event: the target's pages carry
            // values the earlier copies of the source never held.
            for (const key of keys)
                w.put(key, toBytes(`h${i}`));
            const t = loadChange(w.env('kv/m.1'));
            if (t && (t.have ?? 0n) >= 2n)
                return { copies, w };
        }
        throw new Error('the target never took two pages');
    };
    let cases = 0, asked = 0;
    const failures: string[] = [];
    for (const seed of [5, 6, 7, 8]) {
        const probe = history(seed);
        const n = probe.copies.length;
        probe.w.close();
        for (let k = 0; k < n; k++) {
            const { copies, w } = history(seed);
            try {
                const [copy, step] = copies[k];
                if (step === 'asked')
                    asked++;
                w.putBack('kv/m.0', copy as never);
                const expected = keys.map(key => value(w, 'kv/m.0', key));
                for (let i = 0; i < 3000; i++) {
                    for (const [name] of w.actors)
                        wakeIfLost(w.env(name));
                    if (!w.step())
                        break;
                }
                for (const [name] of w.actors)
                    assert.equal(loadChange(w.env(name)), undefined, `${name} still changing`);
                keys.forEach((key, i) => {
                    const named = lookup(w.directory.map, point(key)).target;
                    if (value(w, named, key) !== expected[i])
                        failures.push(`seed ${seed}, copy ${k} (${step}): k${i} on ${named}`);
                });
                cases++;
            }
            finally {
                w.close();
            }
        }
    }
    assert(asked > 0, 'no asked copy');
    assert(cases >= 8, `${cases} cases`);
    assert.deepEqual(failures, [], `${failures.length} of ${cases} cases`);
});

