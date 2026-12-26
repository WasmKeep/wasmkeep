// A room's per-event work must not grow with what the room went through
// a full window, many lagging children and a scale
// operation each stay bounded per event, so no event exceeds the default
// CPU budget whatever state a heavy run left behind.
import assert from "node:assert/strict";
import { Core, type Store } from "../src/broadcast-core";
import { Round, ROUND_WORK } from "../src/broadcast-round";
import { ScaleHost } from "../src/broadcast-scaling";
import { encodeMap } from "../src/directory-state";
import * as db from "./directory-storage-stub";
import * as alarms from "./room-alarms-stub";
import { useSqlite, encode, decode, byteLength, fits } from "../src/room-utf8";
import { modes, sources } from "./room-source";
import type { Value } from "wasmkeep:actor/types@0.2.0";
for (const mode of modes) {
const { test, install, of } = sources(mode);

/** The stub store, counting the rows and text bytes each query hands back. */
function counting() {
    const seen = { rows: 0, bytes: 0 };
    const store: Store = { ...db, query(s: string, p: Value[]) {
            const r = db.query(s, p);
            seen.rows += r.values.length;
            for (const row of r.values)
                for (const v of row)
                    if (v.tag === "text" || v.tag === "blob")
                        seen.bytes += v.val.length;
            return r;
        } };
    return { store, seen, reset() { seen.rows = 0; seen.bytes = 0; } };
}
function fill(count: number, size: number, from = 1) {
    db.exec("BEGIN", []);
    for (let n = from; n < from + count; n++)
        db.exec("INSERT INTO wasmkeep_room_history(n,e,at,id,body) VALUES(?1,1,0,?2,?3)", [{ tag: "integer", val: BigInt(n) }, { tag: "text", val: `id${n}` }, { tag: "text", val: "x".repeat(size) }]);
    db.exec("COMMIT", []);
}
const one = (sql: string) => Number((db.query(sql, []).values[0][0] as { val: bigint }).val);
test("a publish on a full window reads a bounded number of rows and keeps the window", () => {
    db.install(":memory:");
    const c = counting(), core = new Core(c.store);
    core.init();
    core.wake();
    fill(2000, 256);
    c.reset();
    assert.deepEqual(core.publish([{ body: "new", id: "fresh" }], 1n), [{ e: 1n, n: 2001n }]);
    assert(c.seen.rows <= 8, `publish read ${c.seen.rows} rows`);
    assert(c.seen.bytes <= 4096, `publish read ${c.seen.bytes} bytes`);
    assert.equal(one("SELECT count(*) FROM wasmkeep_room_history"), 2000);
    assert.equal(one("SELECT min(n) FROM wasmkeep_room_history"), 2);
    // A retry under an id still in the window answers its number.
    c.reset();
    assert.deepEqual(core.publish([{ body: "again", id: "id1500" }], 2n), [{ e: 1n, n: 1500n }]);
    assert(c.seen.rows <= 8, `retry read ${c.seen.rows} rows`);
    // The byte window: 8 MiB, oldest first.
    for (let i = 0; i < 33; i++)
        core.publish(Array.from({ length: 4 }, () => ({ body: "z".repeat(65536) })), 3n);
    const bytes = one("SELECT sum(length(CAST(body AS BLOB))) FROM wasmkeep_room_history");
    assert(bytes <= 8 * 1024 * 1024 && bytes > 8 * 1024 * 1024 - 65536, `${bytes} bytes`);
    db.close();
});
test("history reads the page it answers, not the window", () => {
    db.install(":memory:");
    const c = counting(), core = new Core(c.store);
    core.init();
    core.wake();
    fill(2000, 1024);
    c.reset();
    const h = core.history({ e: 1n, n: 0n });
    assert(h.more && h.messages.length > 200 && h.messages.length < 260, `${h.messages.length}`);
    assert(c.seen.rows <= h.messages.length + 80, `history read ${c.seen.rows} rows for ${h.messages.length}`);
    c.reset();
    assert.equal(core.history(undefined, 2000, 3).messages.map(m => m.position.n).join(), "1998,1999,2000");
    assert(c.seen.rows <= 80, `last=3 read ${c.seen.rows} rows`);
    db.close();
});
test("a round with many lagging children builds at most 1 MiB and ROUND_WORK, then continues 20 ms later", () => {
    db.install(":memory:");
    const c = counting(), core = new Core(c.store);
    core.init();
    core.wake();
    fill(2000, 2048);
    const edges = Array.from({ length: 16 }, (_, i) => `edge/e${i}`);
    const at = new Map(edges.map((e, i) => [e, i * 100]));
    let bytes = 0, calls = 0;
    install((address, r) => {
        calls++;
        bytes += r.body.length;
        const p = JSON.parse(new TextDecoder().decode(r.body));
        if (p.messages?.length)
            at.set(address, p.first + p.messages.length - 1);
        return { status: 200, headers: [], body: new TextEncoder().encode(JSON.stringify({ e: 1, n: at.get(address), lagging: 0 })) };
    });
    const round = new Round(edges);
    round.run(of(core), 0); // init
    round.run(of(core), 20); // header only: the positions
    let now = 40, rounds = 0;
    while ([...at.values()].some(n => n < 2000)) {
        bytes = 0; calls = 0; c.reset();
        round.run(of(core), now);
        assert(bytes <= 1024 * 1024 + 16 * 128, `round ${rounds} built ${bytes} bytes in ${calls} calls`);
        assert(c.seen.bytes <= 2 * 1024 * 1024, `round ${rounds} read ${c.seen.bytes} bytes`);
        if ([...at.values()].some(n => n < 2000))
            assert.equal(alarms.pending, BigInt(now + 20));
        now += 20;
        // About 20,000 rows, at most ROUND_WORK / 2 read and pushed a round.
        assert(++rounds < 96, "lagging children must catch up");
    }
    db.close();
});
test("a scale pass runs one durable step per event and continues on the alarm", () => {
    db.install(":memory:");
    const host = new ScaleHost({ directory: "directory/bg:r", edgeClass: "edge", capacity: 10 });
    host.init();
    const core = new Core(db);
    core.init();
    const effects: string[] = [];
    install((address, r) => {
        if (!r.path.endsWith("/push"))
            effects.push(`${address} ${r.path}`);
        return { status: r.path.endsWith("/entries") ? 404 : r.path.endsWith("/create") ? 503 : 200, headers: [], body: new TextEncoder().encode(r.path.endsWith("/push") ? '{"e":1,"n":0,"sockets":0,"lagging":0}' : '{"sockets":0}') };
    });
    // The first event boots the group by one step; the directory's step is the next event's.
    host.run(new Round([]), of(core), 0);
    assert.deepEqual(effects, ["directory/bg:r /wasmkeep-directory/v1/entries", "edge/r.e1 /wasmkeep-edge/v1/init"]);
    assert.equal(host.load()!.op!.step, 1);
    // The next step 1 ms on: an alarm left at the delivered time would be cleared.
    assert.equal(alarms.pending, 1n);
    db.close();
});
for (const cold of [false, true])
test(`a scale pass merges only on counts its rounds saw low for the whole window${cold ? ", the pusher woken cold for each round" : ""}`, () => {
    // ADR 0040, section 7, amendments of 2026-11-28: ScaleHost.run keeps
    // each child's counts in the round, and in the pusher's storage, and
    // decides on them. Cold: every round is a new instance (a pusher that
    // hibernates between idle rounds), which reads the windows back.
    db.install(":memory:");
    const host = new ScaleHost({ directory: "directory/bg:r", edgeClass: "edge", capacity: 10, hysteresisMs: 1000 });
    host.init();
    host.save({ children: [{ name: "edge/r.e1", lo: 0n, hi: 1n << 63n }, { name: "edge/r.e3", lo: 1n << 63n }], next: 4, version: 2n });
    const core = new Core(db);
    core.init();
    const map = encodeMap({ version: 2n, entries: host.load()!.children.map(c => ({ lo: c.lo, hi: c.hi, target: c.name, version: 1n, meta: new Uint8Array() })) });
    install((_address, r) => ({ status: 200, headers: [], body: r.path.endsWith("/entries") ? map : new TextEncoder().encode(r.path.endsWith("/push") ? '{"e":1,"n":0,"sockets":0,"lagging":0}' : '{"sockets":0}') }));
    const warm = new Round([]);
    const run = (now: number) => cold
        ? new ScaleHost({ directory: "directory/bg:r", edgeClass: "edge", capacity: 10, hysteresisMs: 1000 }).run(new Round([]), of(core), now)
        : host.run(warm, of(core), now);
    let now = 0;
    // Both at 0 from the first round: one round's count merged before.
    for (; now < 1000; now += 100) {
        run(now);
        assert.equal(host.load()!.op, undefined, `a scale operation at ${now} ms`);
    }
    for (; now <= 1500 && !host.load()!.op; now += 100)
        run(now);
    assert.equal(host.load()!.op?.kind, "merge");
    db.close();
});
test("the SQLite UTF-8 path answers exactly what TextEncoder and TextDecoder do", () => {
    db.install(":memory:");
    useSqlite(true);
    try {
        const big = (s: string) => s.repeat(Math.ceil(2048 / s.length));
        for (const s of [big("x"), big("é漢😀"), "﻿" + big("a\"\\\n"), big("a") + "\ud800" + "b", big("\udc00x")]) {
            assert.deepEqual(encode(s), new TextEncoder().encode(s));
            assert.equal(byteLength(s), new TextEncoder().encode(s).length);
            assert.equal(fits(s, 65536), new TextEncoder().encode(s).length <= 65536);
        }
        const valid = new TextEncoder().encode("﻿" + big("é漢😀"));
        assert.equal(decode(valid), new TextDecoder("utf-8", { ignoreBOM: true }).decode(valid));
        assert.equal(decode(valid, { stripBOM: true }), new TextDecoder().decode(valid));
        const invalid = Uint8Array.from([...valid, 0xff, 0xc3, 0x28, 0xe2, 0x82, ...valid]);
        assert.equal(decode(invalid), new TextDecoder("utf-8", { ignoreBOM: true }).decode(invalid));
        assert.throws(() => decode(invalid, { fatal: true }), TypeError);
        const replacement = new TextEncoder().encode(big("�"));
        assert.equal(decode(replacement, { fatal: true }), new TextDecoder().decode(replacement));
    }
    finally {
        useSqlite(undefined);
        db.close();
    }
});
/** Edges answering what they got: a push past their position plus one is a
 * hole, after which the edge holds the push's last number (and tells its
 * sockets they are behind). */
function edges(_names: string[], at: Map<string, number>, pushed: Map<string, number>, holes: Set<string>) {
    return (address: string, p: any) => {
        if (p.messages?.length) {
            pushed.set(address, (pushed.get(address) ?? 0) + 1);
            if (p.first > at.get(address)! + 1)
                holes.add(address);
            at.set(address, p.first + p.messages.length - 1);
        }
        return { e: 1, n: at.get(address), lagging: 0 };
    };
}
test("sustained 256 KiB batches never starve a child: every child advances, one that falls out of the window is told", () => {
    db.install(":memory:");
    const core = new Core(db);
    core.init();
    core.wake();
    const names = ["edge/a", "edge/b", "edge/c", "edge/d"];
    const at = new Map(names.map(n => [n, 0])), pushed = new Map<string, number>(), holes = new Set<string>();
    const answer = edges(names, at, pushed, holes);
    install((address, r) => ({ status: 200, headers: [], body: new TextEncoder().encode(JSON.stringify(answer(address, JSON.parse(new TextDecoder().decode(r.body))))) }));
    const round = new Round(names);
    round.run(of(core), 0);
    round.run(of(core), 20);
    let now = 40;
    for (let i = 0; i < 60; i++) {
        core.publish(Array.from({ length: 4 }, () => ({ body: "z".repeat(65536) })), BigInt(now));
        round.run(of(core), now);
        now += 20;
    }
    const head = Number(core.last());
    for (const n of names) {
        // 1 MiB a round serves about four 256 KiB slices: each child at least every fourth round.
        assert((pushed.get(n) ?? 0) >= 15, `${n} pushed ${pushed.get(n) ?? 0} times in 60 rounds: ${[...pushed]}`);
        assert(head - at.get(n)! <= 128, `${n} at ${at.get(n)} of ${head}`);
    }
    db.close();
});
test("a child left behind the window gets a push past its position (the edge's behind)", () => {
    db.install(":memory:");
    const core = new Core(db);
    core.init();
    core.wake();
    fill(100, 10, 1000);
    const at = new Map([["edge/old", 5]]), pushed = new Map<string, number>(), holes = new Set<string>();
    const answer = edges(["edge/old"], at, pushed, holes);
    install((address, r) => ({ status: 200, headers: [], body: new TextEncoder().encode(JSON.stringify(answer(address, JSON.parse(new TextDecoder().decode(r.body))))) }));
    const round = new Round(["edge/old"]);
    round.run(of(core), 0);
    round.run(of(core), 20);
    round.run(of(core), 40);
    assert(holes.has("edge/old"));
    assert.equal(at.get("edge/old"), 1099);
    db.close();
});
test("a round reads a bounded number of rows whatever the children's positions, empty bodies included", () => {
    db.install(":memory:");
    const c = counting(), core = new Core(c.store);
    core.init();
    core.wake();
    db.exec("BEGIN", []);
    for (let n = 1; n <= 2000; n++)
        db.exec("INSERT INTO wasmkeep_room_history(n,e,at,id,body) VALUES(?1,1,0,?2,'')", [{ tag: "integer", val: BigInt(n) }, { tag: "text", val: "i".repeat(60) + String(n).padStart(4, "0") }]);
    db.exec("COMMIT", []);
    const children = Array.from({ length: 256 }, (_, i) => ({ name: `edge/r.e${i}` }));
    const relays = Array.from({ length: 16 }, (_, r) => ({ name: `relay/r.r${r}`, edges: children.slice(r * 16, r * 16 + 16).map(c => c.name) }));
    // Each child stays at its own position: 256 distinct slices every round.
    const position = (name: string) => Number(name.split(".e")[1]) * 7;
    install((_address, r) => {
        const pack = JSON.parse(new TextDecoder().decode(r.body));
        return { status: 200, headers: [], body: new TextEncoder().encode(JSON.stringify(pack.children.map((ch: any) => ({ e: 1, n: position(ch.edge), lagging: 0 })))) };
    });
    const round = new Round([]);
    round.sync(children, relays);
    round.run(of(core), 0); // header only: the positions
    for (let i = 1; i <= 3; i++) {
        c.reset();
        round.run(of(core), i * 20);
        assert(c.seen.rows <= 1100, `round ${i} read ${c.seen.rows} rows`);
    }
    db.close();
});
/** `count` children (256) behind relays of 16, each answering the
 * position `answer` says, or the whole acknowledgment. */
function relayed(answer: (name: string, push: any) => number | object, count = 256) {
    const children = Array.from({ length: count }, (_, i) => ({ name: `edge/r.e${i}` }));
    const relays = Array.from({ length: Math.ceil(count / 16) }, (_, r) => ({ name: `relay/r.r${r}`, edges: children.slice(r * 16, r * 16 + 16).map(c => c.name) }));
    const seen = { pushes: 0, rows: 0, pushed: new Map<string, number>() };
    install((_address, r) => {
        const pack = JSON.parse(new TextDecoder().decode(r.body));
        seen.pushes += pack.children.length;
        for (const ch of pack.children) {
            seen.rows += ch.count;
            seen.pushed.set(ch.edge, ch.count);
        }
        return { status: 200, headers: [], body: new TextEncoder().encode(JSON.stringify(pack.children.map((ch: any) => {
                const a = answer(ch.edge, ch.push);
                return typeof a === "number" ? { e: 1, n: a, lagging: 0, sockets: 0 } : { e: 1, lagging: 0, sockets: 0, ...a };
            }))) };
    });
    const round = new Round([]);
    round.sync(children, relays);
    return { round, seen };
}
test("a round's work is bounded in counts whatever the children lag (ADR 0040, section 13)", () => {
    db.install(":memory:");
    const c = counting(), core = new Core(c.store);
    core.init();
    core.wake();
    fill(2000, 1, 1);
    // Each child stays at its own position: 256 distinct slices every round.
    const { round, seen } = relayed(name => Number(name.split(".e")[1]) * 7);
    round.run(of(core), 0); // header only: the positions
    for (let i = 1; i <= 4; i++) {
        seen.pushes = 0; seen.rows = 0; c.reset();
        const result = round.run(of(core), i * 20);
        // A push costs 3, a pull 8 (one at least), a row read or pushed 1.
        const read = c.seen.rows - 16; // the pull's own few lookups
        assert(seen.pushes >= 1 && seen.rows >= 1, `round ${i} made no progress`);
        assert(3 * seen.pushes + seen.rows + read + 8 <= ROUND_WORK, `round ${i}: ${seen.pushes} pushes, ${seen.rows} rows pushed, ${c.seen.rows} read`);
        assert.equal(result.next, i * 20 + 20);
    }
    db.close();
});
test("256 children at the head go idle though one round cannot push them all", () => {
    db.install(":memory:");
    const core = new Core(db);
    core.init();
    core.wake();
    fill(10, 1, 1);
    const { round, seen } = relayed((_name, push) => push.head);
    let now = 0, result = round.run(of(core), now);
    for (let i = 0; i < 4 && result.next !== undefined; i++)
        result = round.run(of(core), now += 20);
    assert.equal(result.next, undefined, `${seen.pushes} pushes and still due`);
    // A publish then reaches every child: the skipped ones first.
    core.publish([{ body: "new" }], BigInt(now));
    const before = seen.rows;
    for (let i = 0; i < 4 && seen.rows - before < 256; i++)
        round.run(of(core), now += 20);
    assert.equal(seen.rows - before, 256);
    db.close();
});
test("a child left out at the head that last answered lagging sockets keeps its retry", () => {
    db.install(":memory:");
    const core = new Core(db);
    core.init();
    core.wake();
    fill(10, 1, 1);
    // Every child at the head; the last one's sockets stay behind.
    const last = "edge/r.e255";
    const { round, seen } = relayed((name, push) => ({ n: push.head, lagging: name === last ? 1 : 0 }));
    let now = 0;
    round.run(of(core), now);
    let left = 0;
    for (let i = 0; i < 8; i++) {
        seen.pushed.clear();
        const result = round.run(of(core), now += 20);
        if (!seen.pushed.has(last))
            left++;
        assert(result.next !== undefined, `round ${i}: the lagging child lost its retry`);
    }
    assert(left > 0, "the lagging child was never left out");
    db.close();
});
test("a round pushes a slice's rows to every relayed child at that position", () => {
    db.install(":memory:");
    const core = new Core(db);
    core.init();
    core.wake();
    fill(400, 1, 1);
    // 127 children (8 relays) all 300 behind the head: one slice, fanned out.
    const { round, seen } = relayed((_name, push) => Math.max(0, push.head - 300), 127);
    round.run(of(core), 0); // header only: the positions
    seen.pushed.clear();
    round.run(of(core), 20);
    assert.equal(seen.pushed.size, 127);
    const fewest = Math.min(...seen.pushed.values());
    assert(fewest >= 100, `the fewest rows a child got: ${fewest}`);
    db.close();
});
test("children left out keep their last socket count, which Scaling reads", () => {
    db.install(":memory:");
    const core = new Core(db);
    core.init();
    core.wake();
    fill(10, 1, 1);
    const { round, seen } = relayed((name, push) => ({ n: push.head, sockets: name.endsWith(".e0") ? 3 : 0 }));
    let now = 0, result = round.run(of(core), now);
    for (let i = 0; i < 4 && result.next !== undefined; i++)
        result = round.run(of(core), now += 20);
    // A publish: one round cannot push every child, the rest are left out.
    core.publish([{ body: "new" }], BigInt(now));
    seen.pushed.clear();
    result = round.run(of(core), now += 20);
    assert(seen.pushed.size < 256, `${seen.pushed.size} pushed`);
    // ScaleHost copies `round.count` into the scale state it decides on.
    for (let i = 0; i < 256; i++)
        assert.equal(round.count(`edge/r.e${i}`), i ? 0 : 3, `edge/r.e${i}`);
    assert.equal(result.occupied, true);
    db.close();
});
}
