import { test } from 'node:test';
import assert from 'node:assert/strict';
import { decide, ScaleWindow, Suspect, type Child } from '../src/room-scale';
import { Edge } from '../src/room-edge';
const child = (lo: bigint, hi: bigint | undefined, sockets: number): Child => ({ name: `edge/${lo}`, lo, hi, sockets });
test('R4 thresholds, adjacent pair rule and minute hysteresis', () => {
    const a = child(0n, 1n << 63n, 8), b = child(1n << 63n, undefined, 2);
    assert.equal(decide([a, b], 10, 60000, undefined, 1)?.kind, undefined);
    assert.equal(decide([a, b], 10, 60001, undefined, 1)?.kind, 'split');
    a.sockets = 4;
    // An edge low but not empty keeps its sockets (amendment of
    // 2026-12-14): it was merged below 30 %.
    assert.equal(decide([a, b], 10, 60001, 1, undefined), undefined);
    b.sockets = 0;
    assert.equal(decide([a, b], 10, 60000, 1, undefined), undefined);
    assert.deepEqual(decide([a, b], 10, 60001, 1, undefined), { kind: 'merge', a: 1, b: 0 });
    // The neighbour that takes the range ends at 60 % at most.
    a.sockets = 7;
    assert.equal(decide([a, b], 10, 60001), undefined);
    a.sockets = undefined;
    assert.equal(decide([a, b], 10, 60001), undefined);
});
test('R4 a merge waits for counts held low the whole window, and for a minute after a merge; a split at cap never waits', () => {
    // (a) Two neighbours at 50 %, answering every second, then at 0.
    const a = child(0n, 1n << 63n, 5), b = child(1n << 63n, undefined, 5);
    const wa = new ScaleWindow(), wb = new ScaleWindow();
    const held = (now: number) => [wa.observe(a.lo, a.hi, a.sockets, true, now, 60000, 10), wb.observe(b.lo, b.hi, b.sockets, true, now, 60000, 10)];
    for (let now = 0; now <= 10000; now += 1000)
        assert.equal(decide([a, b], 10, now, undefined, undefined, 60000, held(now)), undefined);
    a.sockets = 0;
    b.sockets = 0;
    // Bare counts (no window) stand for counts held over the window, so
    // these merge at once; the window, below, has seen one round at 0 and
    // merges nothing yet.
    assert.equal(decide([a, b], 10, 11000)?.kind, 'merge');
    let merged: number | undefined;
    for (let now = 11000; now <= 80000 && merged === undefined; now += 1000)
        if (decide([a, b], 10, now, undefined, undefined, 60000, held(now)))
            merged = now;
    // Low for the whole window since the last 5 (at 10 s), to the
    // quarter of the window the counts are kept by.
    assert.equal(merged, 75000);
    // Kept and read back (a pusher that hibernated): the same window.
    const back = ScaleWindow.decode(wa.encode())!;
    assert.equal(back.encode(), wa.encode());
    assert.equal(ScaleWindow.decode('1 x -'), undefined);
    // A child left out of a round (not asked) keeps its window.
    assert.equal(back.observe(a.lo, a.hi, undefined, false, 76000, 60000, 10), 0);
    // A round it was asked in and gave no count, or a range that changed,
    // starts the window again.
    assert.equal(wa.observe(a.lo, a.hi, undefined, true, 77000, 60000, 10), undefined);
    assert.equal(wa.observe(a.lo, a.hi, 0, true, 78000, 60000, 10), undefined);
    assert.equal(wb.observe(b.lo, b.hi, 0, true, 77000, 60000, 10), 0);
    assert.equal(wb.observe(0n, b.hi, 0, true, 78000, 60000, 10), undefined);
    // Rounds a minute apart (an idle room): two low rounds a window apart
    // merge, the count of the first standing until the second.
    let idle = new ScaleWindow();
    assert.equal(idle.observe(0n, undefined, 0, true, 0, 60000, 10), undefined);
    assert.equal(idle.observe(0n, undefined, 0, true, 60000, 60000, 10), 0);
    idle = new ScaleWindow();
    idle.observe(0n, undefined, 5, true, 0, 60000, 10);
    assert.equal(idle.observe(0n, undefined, 0, true, 61000, 60000, 10), 5);
    assert.equal(idle.observe(0n, undefined, 0, true, 121000, 60000, 10), 0);
    // A count past what any merge allows is kept as that bound.
    assert(idle.observe(0n, undefined, 9, true, 122000, 60000, 10) !== undefined);
    const before = idle.encode();
    idle.dirty = false;
    idle.observe(0n, undefined, 10, true, 123000, 60000, 10);
    assert.equal(idle.dirty, false);
    assert.equal(idle.encode(), before);
    // A newest count older than two windows, or from the future, starts
    // the window again.
    let gap = new ScaleWindow();
    gap.observe(0n, undefined, 0, true, 0, 60000, 10);
    assert.equal(gap.observe(0n, undefined, 0, true, 120000, 60000, 10), 0);
    gap = new ScaleWindow();
    gap.observe(0n, undefined, 0, true, 0, 60000, 10);
    assert.equal(gap.observe(0n, undefined, 0, true, 120001, 60000, 10), undefined);
    const ahead = new ScaleWindow();
    ahead.observe(0n, undefined, 0, true, 100000, 60000, 10);
    assert.equal(ahead.observe(0n, undefined, 0, true, 99000, 60000, 10), undefined);
    // The kept form is decimal digits only.
    assert.equal(ScaleWindow.decode('+1 - -'), undefined);
    assert.equal(ScaleWindow.decode('1 - - 1 +2 3'), undefined);
    assert(ScaleWindow.decode('1 - - 1 2 3') !== undefined);
    // (b) A merge at 0: no other merge before a minute.
    const c = child(0n, 1n << 62n, 0), d = child(1n << 62n, 1n << 63n, 1), e = child(1n << 63n, undefined, 5);
    assert.equal(decide([c, d, e], 10, 1, undefined, 0), undefined);
    assert.equal(decide([c, d, e], 10, 59999, undefined, 0), undefined);
    assert.deepEqual(decide([c, d, e], 10, 60000, undefined, 0), { kind: 'merge', a: 0, b: 1 });
    // (c) A merge at 0, then an edge at cap: split at once; under cap, it waits.
    e.sockets = 10;
    assert.deepEqual(decide([c, d, e], 10, 1, undefined, 0), { kind: 'split', a: 2 });
    e.sockets = 9;
    assert.equal(decide([c, d, e], 10, 1, undefined, 0), undefined);
    assert.equal(decide([c, d, e], 10, 60000, undefined, 0)?.kind, 'split');
});
test('R4 an empty edge merges into the lower neighbour, and one count in its window holds it', () => {
    const c = [child(0n, 1n << 62n, 3), child(1n << 62n, 1n << 63n, 0), child(1n << 63n, undefined, 5)];
    assert.deepEqual(decide(c, 10, 60000), { kind: 'merge', a: 1, b: 0 });
    c[0].sockets = 5;
    c[2].sockets = 3;
    assert.deepEqual(decide(c, 10, 60000), { kind: 'merge', a: 1, b: 2 });
    // Counts every second at 0, but one at 1 mid-window.
    const w = new ScaleWindow();
    let held: number | undefined;
    for (let now = 0; now <= 60000; now += 1000)
        held = w.observe(1n << 62n, 1n << 63n, now === 30000 ? 1 : 0, true, now, 60000, 10);
    assert.equal(held, 1);
    assert.equal(decide(c, 10, 60000, undefined, undefined, 60000, [5, held, 3]), undefined);
});
test('R4 suspects skip 2,4,8,16 seconds and clear on success', () => {
    const s = new Suspect();
    let now = 0;
    for (const delay of [2000, 4000, 8000, 16000, 16000]) {
        s.fail(now);
        assert.equal(s.due, now + delay);
        now = s.due;
    }
    s.success();
    s.fail(now);
    assert.equal(s.due, now + 2000);
});
test('R4 split closes upper half with 4801 and resumes by number; merge drains', () => {
    const closed: [
        bigint,
        number
    ][] = [];
    const frames: string[] = [];
    const io = { send: (_id: bigint, s: string) => { frames.push(s); return 'ok' as const; }, close: (id: bigint, c: number) => { closed.push([id, c]); } };
    const a = new Edge(io), b = new Edge(io);
    a.push({ e: 1, b: 0, first: 1, head: 0, messages: [] });
    for (let i = 0; i < 4; i++) {
        a.open(BigInt(i), undefined);
        a.setPoint(BigInt(i), BigInt(i) * (1n << 62n));
    }
    a.push({ e: 1, b: 0, first: 1, head: 1, messages: [{ a: 0, d: 'one' }] });
    a.range(0n, 1n << 63n, false, [0n, 1n, 2n, 3n]);
    assert.deepEqual(closed, [[2n, 4801], [3n, 4801]]);
    b.push({ e: 1, b: 0, first: 1, head: 2, messages: [{ a: 0, d: 'one' }, { a: 0, d: 'two' }] });
    b.open(2n, { e: 1, n: 1 });
    assert.equal(JSON.parse(frames.at(-1)!).n, 2);
    b.range(0n, undefined, true, [2n]);
    assert.deepEqual(closed.at(-1), [2n, 4801]);
    // A range that contains the stored one (a merge's neighbour): a socket
    // whose point this instance does not know (7n, kept through a wake)
    // stays; a known point outside the new range still closes.
    const c = new Edge(io);
    c.push({ e: 1, b: 0, first: 1, head: 0, messages: [] });
    c.open(5n, undefined);
    c.setPoint(5n, 0n);
    c.open(6n, undefined);
    c.setPoint(6n, 1n << 63n);
    const before = closed.length;
    c.widen(0n, undefined, [5n, 6n, 7n]);
    assert.equal(closed.length, before);
    c.widen(0n, 1n << 63n, [5n, 6n, 7n]);
    assert.deepEqual(closed.slice(before), [[6n, 4801]]);
});
test('a woken edge answering an older-epoch push counts its kept sockets', () => {
    const closed: bigint[] = [], frames: string[] = [];
    const e = new Edge({ send: (_id: bigint, s: string) => { frames.push(s); return 'ok' as const; }, close: (id: bigint) => { closed.push(id); } });
    e.stored({ e: 2, n: 5 });
    const ack = e.receive({ e: 1, b: 0, first: 6, head: 6, messages: [{ a: 0, d: 'x' }] }, [1n, 2n]);
    assert.equal(ack.sockets, 2);
    assert.deepEqual([frames, closed], [[], []]);
});
import { Scaling, type ScaleState, type Command } from '../src/room-scale';
import { create, change, type State as DirectoryState } from '../src/directory-state';
test('R4 every split and merge step replays after an effect succeeds but its checkpoint is lost', () => {
    for (const kind of ['split', 'merge'] as const)
        for (let cut = 0; cut < (kind === 'split' ? 3 : 4); cut++) {
            let saved: ScaleState = { children: kind === 'split' ? [child(0n, undefined, 8)] : [child(0n, 1n << 63n, 0), child(1n << 63n, undefined, 2)], next: 3, version: kind === 'split' ? 1n : 2n };
            let directory: DirectoryState = create('room', saved.children[0].name, new Uint8Array());
            if (kind === 'merge')
                directory = change(directory, 'room', { kind: 'split', lo: 0n, at: 1n << 63n, target: saved.children[1].name, meta: new Uint8Array(), expect: 1n, op: 'setup' });
            const edges = new Map(saved.children.map(c => [c.name, { ...c }]));
            let fail = false;
            let count = 0;
            const io = { load: () => structuredClone(saved), save: (s: ScaleState) => {
                    if (fail) {
                        fail = false;
                        throw Error('crash');
                    }
                    saved = structuredClone(s);
                }, execute: (c: Command) => {
                    count++;
                    if (c.kind === 'split' || c.kind === 'merge') {
                        const o = c.op;
                        directory = change(directory, 'room', c.kind === 'split' ? { kind: 'split', lo: o.a.lo, at: o.b.lo, target: o.b.name, meta: new Uint8Array(), expect: o.expect, op: o.id } : { kind: 'merge', lo: o.a.lo > o.b.lo ? o.a.lo : o.b.lo, keep: o.b.lo < o.a.lo ? 'left' : 'right', expect: o.expect, op: o.id });
                    }
                    else if (c.kind === 'end')
                        edges.delete(c.child.name);
                    else if (c.kind === 'init' || c.kind === 'range')
                        edges.set(c.child.name, { ...c.child });
                } };
            let scale = new Scaling(io, 'edge/room', 10);
            let s = scale.state();
            assert.equal(scale.begin(s, 60000), true);
            for (let i = 0; i < cut; i++)
                scale.step(s, 60000);
            fail = true;
            assert.throws(() => scale.step(s, 60000), /crash/);
            scale = new Scaling(io, 'edge/room', 10);
            s = scale.state();
            while (s.op)
                scale.step(s, 60000);
            assert.equal(directory.map.entries.length, kind === 'split' ? 2 : 1);
            assert.equal(s.children.length, directory.map.entries.length);
            assert.equal(edges.size, s.children.length);
            assert.equal(count, (kind === 'split' ? 3 : 4) + 1);
            assert(s.children.every(c => c.sockets === undefined));
        }
});
import { ScaleHost } from '../src/broadcast-scaling';
import * as db from './directory-storage-stub';
test('R4 durable metadata and operation row roll back together on every checkpoint failure', () => {
    for (const kind of ['split', 'merge'] as const)
        for (let cut = 0; cut < (kind === 'split' ? 3 : 4); cut++) {
            db.install(':memory:');
            let host = new ScaleHost({ directory: 'directory/bg:r', edgeClass: 'edge', capacity: 10 });
            host.init();
            const initial: ScaleState = { children: kind === 'split' ? [child(0n, undefined, 8)] : [child(0n, 1n << 63n, 0), child(1n << 63n, undefined, 2)], next: 3, version: kind === 'split' ? 1n : 2n };
            let effects = 0;
            const io = { load: () => host.load(), save: (s: ScaleState) => host.save(s), execute: (_c: Command) => { effects++; } };
            let scale = new Scaling(io, 'edge/r', 10);
            let s = initial;
            scale.begin(s, 60000);
            for (let i = 0; i < cut; i++)
                scale.step(s, 60000);
            db.failNextCommit();
            assert.throws(() => scale.step(s, 60000), /commit/);
            host = new ScaleHost({ directory: 'directory/bg:r', edgeClass: 'edge', capacity: 10 });
            scale = new Scaling(io, 'edge/r', 10);
            s = scale.state();
            assert.equal(s.op!.step, cut);
            while (s.op)
                scale.step(s, 60000);
            assert.equal(effects, (kind === 'split' ? 3 : 4) + 1);
            assert.equal(db.query('SELECT * FROM wasmkeep_room_ops', []).values.length, 0);
            assert.equal(host.load()!.children.length, kind === 'split' ? 2 : 1);
            db.close();
        }
});
import { readFileSync } from 'node:fs';
test('the rows of a pusher are those that the Rust SDK takes over', () => {
    const lines = readFileSync('../../crates/wasmkeep-sdk/src/broadcast/scaling/pusher-vectors.txt', 'utf8').split('\n').filter(l => l && !l.startsWith('#'));
    const text = (sql: string) => { const v = db.query(sql, []).values[0]?.[0]; return v?.tag === 'text' ? v.val : '-'; };
    for (const line of lines) {
        const [name, state, op] = line.split(' ; ');
        db.install(':memory:');
        const host = new ScaleHost({ directory: 'directory/bg:r', edgeClass: 'edge' });
        host.init();
        db.exec('INSERT INTO wasmkeep_room_scale VALUES (1,?1)', [{ tag: 'text', val: state }]);
        if (op !== '-')
            db.exec("INSERT INTO wasmkeep_room_ops VALUES ('x','x',0,?1)", [{ tag: 'text', val: op }]);
        host.save(host.load()!);
        assert.equal(text('SELECT data FROM wasmkeep_room_scale'), state, name);
        assert.equal(text('SELECT args FROM wasmkeep_room_ops'), op, name);
        db.close();
    }
    assert.equal(lines.length, 6);
});
import { Core } from '../src/broadcast-core';
import { Round } from '../src/broadcast-round';
import * as alarms from './room-alarms-stub';
import { install } from './host-stub';
test('a blocked scale operation never prevents rounds to either side of its map change', () => {
    db.install(':memory:');
    const host = new ScaleHost({ directory: 'directory/bg:r', edgeClass: 'edge', capacity: 10 });
    host.init();
    const a = child(0n, undefined, 8), b = child(1n << 63n, undefined, 0);
    host.save({ children: [a, b], next: 3, version: 1n, op: { id: 'split', kind: 'split', step: 1, a, b, expect: 1n, started: 0 } });
    const core = new Core(db);
    core.init();
    let pushes = 0;
    install((address, r) => {
        if (address.startsWith('directory/'))
            throw Error('directory unavailable');
        assert(r.path.endsWith('/push'));
        pushes++;
        return { status: 200, headers: [], body: new TextEncoder().encode('{"e":1,"n":0,"sockets":0,"lagging":0}') };
    });
    // The failed step waits 2 s; the round still ran and its result stands.
    assert.equal(host.run(new Round([]), core, 10).next, 2010);
    assert.equal(alarms.pending, 2010n);
    assert.equal(pushes, 2);
    assert.equal(host.load()!.op!.step, 1);
    db.close();
});
test('a round keeps the changed window of every child (#357)', () => {
    db.install(':memory:');
    const host = new ScaleHost({ directory: 'directory/bg:r', edgeClass: 'edge', capacity: 10 });
    host.init();
    const children = Array.from({ length: 3 }, (_, i) => child(BigInt(i) << 62n, i === 2 ? undefined : BigInt(i + 1) << 62n, 1));
    host.save({ children, next: 3, version: 1n });
    const core = new Core(db);
    core.init();
    install((address, r) => {
        if (address.startsWith('directory/'))
            throw Error('directory unavailable');
        assert(r.path.endsWith('/push'));
        return { status: 200, headers: [], body: new TextEncoder().encode('{"e":1,"n":0,"sockets":1,"lagging":0}') };
    });
    host.run(new Round([]), core, 10);
    const rows = db.query('SELECT name FROM wasmkeep_room_windows ORDER BY name', []).values.map(r => r[0]?.tag === 'text' ? r[0].val : undefined);
    assert.deepEqual(rows, children.map(c => c.name).sort());
    db.close();
});
test('R5 grows past sixteen direct edges', () => {
    const edges = Array.from({ length: 16 }, (_, i) => child(BigInt(i) * (1n << 60n), i === 15 ? undefined : BigInt(i + 1) * (1n << 60n), 8));
    assert.equal(decide(edges, 10, 60000)?.kind, 'split');
});
test('R5 topology creation/retirement survives every lost durable checkpoint; 256 refuses', () => {
    for (const mode of ['grow', 'shrink'] as const)
        for (let cut = 0; cut < (mode === 'grow' ? 3 : 4); cut++) {
            const children = Array.from({ length: mode === 'grow' ? 16 : 13 }, (_, i) => child(BigInt(i) * (1n << 59n), i === (mode === 'grow' ? 15 : 12) ? undefined : BigInt(i + 1) * (1n << 59n), mode === 'grow' ? 8 : 0));
            let saved: ScaleState = { children, next: 100, version: 1n, relays: mode === 'grow' ? [] : [{ name: 'relay/r.r90', edges: children.map(c => c.name) }] };
            const active = new Set((saved.relays ?? []).map(r => r.name));
            let fail = false;
            const io = { load: () => structuredClone(saved), save: (s: ScaleState) => { if (fail) {
                    fail = false;
                    throw Error('crash');
                } saved = structuredClone(s); }, execute: (c: Command) => { if (c.kind === 'relay-init')
                    active.add(c.name); if (c.kind === 'relay-end')
                    active.delete(c.name); } };
            let scale = new Scaling(io, 'edge/r', 10, 'relay/r');
            let s = scale.state();
            scale.begin(s, 60000);
            for (let i = 0; i < cut; i++)
                scale.step(s, 60000);
            fail = true;
            assert.throws(() => scale.step(s, 60000), /crash/);
            scale = new Scaling(io, 'edge/r', 10, 'relay/r');
            s = scale.state();
            while (s.op)
                scale.step(s, 60000);
            assert.equal(s.children.length, mode === 'grow' ? 17 : 12);
            assert.equal(s.relays?.length, mode === 'grow' ? 2 : 0);
            assert.deepEqual([...active].sort(), (s.relays ?? []).map(r => r.name).sort());
            assert((s.relays ?? []).every(r => r.edges.length <= 16));
            if (mode === 'grow')
                assert.equal(new Set(s.relays!.flatMap(r => r.edges)).size, 17);
        }
    const children = Array.from({ length: 256 }, (_, i) => child(BigInt(i) * (1n << 56n), i === 255 ? undefined : BigInt(i + 1) * (1n << 56n), 8));
    const s: ScaleState = { children, next: 300, version: 1n };
    const scale = new Scaling({ load: () => s, save: () => { }, execute: () => assert(false, 'no effect at ceiling') }, 'edge/r', 10);
    assert.throws(() => scale.begin(s, 60000), /ceiling: 256/);
    assert.equal(s.refused, 1);
    assert.equal(s.op, undefined);
    assert.equal(decide(children.slice(0, 1), 10, 10, undefined, 0, 10)?.kind, 'split');
});

/** ADR 0040, section 7, amendments of 2026-11-28: the windows the round
 * keeps, with the Rust SDK's same cases (`round.rs`, `window_tests`). */
type Inside = { children: { address: string; sockets?: number; asked?: boolean }[] };
const set = (round: Round, name: string, n?: number) => {
    const c = (round as unknown as Inside).children.find(c => c.address === name)!;
    c.sockets = n;
    c.asked = true;
};
test('a window read back decides nothing before a count of this instance', () => {
    const kept = new ScaleWindow();
    kept.observe(0n, undefined, 0, true, 0, 60000, 10);
    assert.equal(kept.observe(0n, undefined, 0, true, 60000, 60000, 10), 0);
    const round = new Round([]);
    round.sync([{ name: 'edge/a' }]);
    round.readWindows([['edge/a', kept]]);
    assert.equal(round.held('edge/a', 0n, undefined, 61000, 60000, 10), undefined);
    set(round, 'edge/a', 0);
    assert.equal(round.held('edge/a', 0n, undefined, 62000, 60000, 10), 0);
});
test('a child left out by the work bound gives its window no count', () => {
    const round = new Round([]);
    round.sync([{ name: 'edge/a' }]);
    set(round, 'edge/a', 0);
    assert.equal(round.held('edge/a', 0n, undefined, 0, 60000, 10), undefined);
    (round as unknown as { children: { skipped?: boolean }[] }).children[0].skipped = true;
    // Its last answer stands until the next, over the window.
    assert.equal(round.held('edge/a', 0n, undefined, 60000, 60000, 10), 0);
    assert.equal(round.held('edge/a', 0n, undefined, 120001, 60000, 10), undefined);
});
test('a reconnect wave inside a second is kept once', () => {
    const round = new Round([]);
    round.sync([{ name: 'edge/a' }]);
    let writes = 0;
    // Fifty rounds 20 ms apart, the count rising each time.
    for (let i = 0; i < 50; i++) {
        const now = 10 + i * 20;
        set(round, 'edge/a', i);
        round.held('edge/a', 0n, undefined, now, 60000, 100);
        if (round.windowsDue(now, false))
            for (const [name] of round.changedWindows()) {
                writes++;
                round.windowKept(name);
            }
    }
    assert.equal(writes, 1);
    // Before going idle, always.
    assert.equal(round.windowsDue(1100, true), true);
    assert.equal(round.changedWindows().length, 1);
});
test('a child that leaves has its window deleted', () => {
    const round = new Round([]);
    round.sync([{ name: 'edge/a' }, { name: 'edge/b' }]);
    for (const c of ['edge/a', 'edge/b'])
        set(round, c, 1);
    round.held('edge/a', 0n, 1n << 63n, 0, 60000, 10);
    round.held('edge/b', 1n << 63n, undefined, 0, 60000, 10);
    assert.deepEqual(round.goneWindows(), []);
    round.sync([{ name: 'edge/a' }]);
    assert.deepEqual(round.goneWindows(), ['edge/b']);
    assert.deepEqual(round.goneWindows(), []);
});
