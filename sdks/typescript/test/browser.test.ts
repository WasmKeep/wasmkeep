import { test } from "node:test";
import assert from "node:assert/strict";
import { addresses, live, openRoom } from "../src/browser";
import type { Socket } from "../src/room-client";

const settle = async () => { for (let i = 0; i < 60; i++) await Promise.resolve(); };
function world(history: (after: string | null, limit: string | null) => Response = () => { throw Error("unexpected history"); }) {
    let now = 0, next = 0;
    const timers = new Map<number, { at: number; fn: () => void }>(), sockets: Socket[] = [];
    const w = { sockets, timers,
        async tick(ms: number) {
            for (const end = now + ms;;) {
                const due = [...timers].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at)[0];
                now = due ? due[1].at : end;
                if (!due) break;
                timers.delete(due[0]);
                due[1].fn();
                await settle();
            }
            await settle();
        },
        async frame(f: unknown) { sockets[sockets.length - 1].onmessage?.({ data: JSON.stringify(f) }); await settle(); },
        async ready(n: number, e = 1) { sockets[sockets.length - 1].onopen?.(); await w.frame({ t: "ready", e, n }); },
        message: (n: number, ...bodies: string[]) => w.frame({ t: "m", e: 1, b: 0, n, m: bodies.map(d => ({ a: 7, d })) }),
        options: { base: "https://app.example/page?x=1#y", random: () => .5, wakes: () => () => { },
            clock: { now: () => now, set: (fn: () => void, ms: number) => { timers.set(++next, { at: now + ms, fn }); return next; }, clear: (id: unknown) => { timers.delete(id as number); } },
            socket: () => { const s: Socket = { onopen: null, onmessage: null, onclose: null, onerror: null, send() { }, close() { } }; sockets.push(s); return s; },
            fetch: (async (url: string) => { const q = new URL(url).searchParams; return history(q.get("after"), q.get("limit")); }) as typeof fetch } };
    return w;
}
/** A `load` that the test ends. */
function loads() {
    const ends: { done: () => void; fail: () => void; signal: AbortSignal }[] = [];
    return { ends, load: (signal: AbortSignal) => new Promise<void>((done, fail) => { ends.push({ done, fail: () => fail(Error("load")), signal }); }) };
}
test("the addresses of a room, from where the page is", () => {
    const at = { join: "wss://app.example/rooms/a/join", history: "https://app.example/rooms/a/history", publish: "https://app.example/rooms/a/publish" };
    assert.deepEqual(addresses("/rooms/a", "https://app.example/x?q#h"), at);
    assert.deepEqual(addresses("https://app.example/rooms/a/", "http://other/"), at);
    assert.equal(addresses("/rooms/a", "http://localhost:8080/").join, "ws://localhost:8080/rooms/a/join");
});
test("live loads at the start, when it joined, and once for changes that come together", async () => {
    const w = world(), l = loads();
    const it = live("/rooms/a", l.load, w.options);
    await settle();
    assert.equal(l.ends.length, 1);
    // Joined while the first load runs: that may have read before a change that nobody tells of.
    await w.ready(4);
    l.ends[0].done();
    await settle();
    await w.tick(124);
    assert.equal(l.ends.length, 1, "the pages that joined together do not load together");
    await w.tick(1);
    assert.equal(l.ends.length, 2);
    l.ends[1].done();
    await settle();
    // Three changes within the spread: one load, after the random wait.
    await w.message(5, "a");
    await w.message(6, "b", "c");
    await w.tick(124);
    assert.equal(l.ends.length, 2);
    await w.tick(1);
    assert.equal(l.ends.length, 3);
    // Changes while it runs: one more after it, never beside it.
    await w.message(8, "d");
    await w.message(9, "e");
    await w.tick(1000);
    assert.equal(l.ends.length, 3);
    l.ends[2].done();
    await settle();
    await w.tick(124);
    assert.equal(l.ends.length, 3);
    await w.tick(1);
    assert.equal(l.ends.length, 4);
    // Asked for while it runs: at once after it.
    it.refresh();
    await w.message(10, "f");
    assert.equal(l.ends.length, 4);
    l.ends[3].done();
    await settle();
    assert.equal(l.ends.length, 5);
    l.ends[4].done();
    await w.tick(20000);
    assert.equal(l.ends.length, 5);
    it.close();
    assert.equal(w.timers.size, 0);
});
test("live loads again after messages were lost, and after a reset", async () => {
    const w = world(after => new Response(JSON.stringify({ head: { e: 2, n: 90 }, reset: { e: 2, n: 90 }, more: false, messages: [{ position: { e: 2, n: 90 }, at: 0, body: `x${after}` }] }))), l = loads();
    const it = live("/rooms/a", l.load, w.options);
    await w.ready(4);
    for (let k = 0; k < 2; k++) { l.ends[k].done(); await settle(); await w.tick(125); }
    await w.frame({ t: "ready", e: 2, b: 3, n: 3 });
    await w.tick(125);
    assert.equal(l.ends.length, 3, "lost");
    l.ends[2].done();
    await settle();
    await w.frame({ t: "behind", e: 2, n: 90 });
    await w.tick(125);
    assert.equal(l.ends.length, 4, "reset");
    it.close();
    // A reset that leaves nothing.
    const none = world(() => new Response(JSON.stringify({ head: { e: 2, n: 0 }, reset: { e: 2, n: 0 }, more: false, messages: [] }))), m = loads();
    const other = live("/rooms/a", m.load, none.options);
    await none.ready(4);
    for (let k = 0; k < 2; k++) { m.ends[k].done(); await settle(); await none.tick(125); }
    await none.frame({ t: "behind", e: 2, n: 3 });
    await none.tick(125);
    assert.equal(m.ends.length, 3, "an empty reset");
    other.close();
});
test("a load that fails is tried again, ever later, and at once when asked", async () => {
    const w = world(), l = loads(), errors: unknown[] = [];
    const it = live("/rooms/a", l.load, { ...w.options, onError: e => errors.push(e) });
    await settle();
    for (const pause of [250, 500, 1000]) {
        const n = l.ends.length;
        l.ends[n - 1].fail();
        await settle();
        await w.tick(pause - 1);
        assert.equal(l.ends.length, n);
        await w.tick(1);
        assert.equal(l.ends.length, n + 1);
    }
    assert.equal(errors.length, 3);
    l.ends[3].fail();
    await settle();
    it.refresh();
    assert.equal(l.ends.length, 5);
    l.ends[4].done();
    await w.tick(20000);
    assert.equal(l.ends.length, 5, "the pause is over with it");
    // One that went well begins with the short pause again.
    await w.ready(4);
    await w.tick(125);
    l.ends[5].fail();
    await settle();
    await w.tick(250);
    l.ends[6].fail();
    await settle();
    await w.tick(500);
    l.ends[7].done();
    await settle();
    await w.message(5, "a");
    await w.tick(125);
    l.ends[8].fail();
    await settle();
    await w.tick(249);
    assert.equal(l.ends.length, 9);
    await w.tick(1);
    assert.equal(l.ends.length, 10);
    it.close();
});
test("changes do not cut the pause of a load that fails", async () => {
    const w = world(), l = loads();
    const it = live("/rooms/a", l.load, w.options);
    await w.ready(4);
    await w.message(5, "while it runs");
    l.ends[0].fail();
    await settle();
    await w.message(6, "in the pause");
    await w.tick(249);
    assert.equal(l.ends.length, 1);
    await w.tick(1);
    assert.equal(l.ends.length, 2);
    l.ends[1].done();
    await w.tick(20000);
    assert.equal(l.ends.length, 2);
    it.close();
});
test("live ends with the page's access: its load is told, and none follows", async () => {
    for (const end of ["ended", "closed"]) {
        const w = world(), l = loads(), states: string[] = [];
        const it = live("/rooms/a", l.load, { ...w.options, onState: s => states.push(s) });
        await w.ready(4);
        if (end === "ended") w.sockets[0].onclose?.({ code: 4403 });
        else it.close();
        assert(l.ends[0].signal.aborted);
        l.ends[0].fail();
        await w.tick(60000);
        it.refresh();
        await settle();
        assert.deepEqual([l.ends.length, states[states.length - 1], w.timers.size], [1, end, 0]);
    }
});
const page = (first: number, last: number, more = false) => new Response(JSON.stringify({ head: { e: 1, n: 60 }, more,
    messages: Array.from({ length: last - first + 1 }, (_, i) => ({ position: { e: 1, n: first + i }, at: 3, body: `m${first + i}` })) }));
test("a room shows its last messages, then what comes, each once and in order", async () => {
    const asked: string[] = [];
    let answer!: (r: Response) => void;
    const w = world(), views: number[] = [];
    const room = openRoom("/rooms/a", { ...w.options, recent: 3, keep: 6, fetch: ((url: string) => {
        asked.push(new URL(url).search);
        return new Promise<Response>(resolve => { answer = resolve; });
    }) as typeof fetch });
    const stop = room.subscribe(() => views.push(room.get().messages.length));
    await w.ready(60);
    assert.deepEqual(asked, ["?after=1.57&limit=3"]);
    // One comes before the older ones do.
    await w.message(61, "m61");
    answer(page(58, 59, true));
    await settle();
    assert.deepEqual(asked[1], "?after=1.59&limit=3");
    answer(page(60, 61));
    await settle();
    const bodies = () => room.get().messages.map(m => m.body);
    assert.deepEqual(bodies(), ["m58", "m59", "m60", "m61"]);
    assert.deepEqual(room.get().messages[0], { key: "1.58", e: 1, n: 58, at: 3, id: undefined, body: "m58" });
    // A second join asks for none of them again.
    await w.ready(61);
    assert.equal(asked.length, 2);
    const before = room.get();
    await w.message(62, "m62", "m63", "m64");
    assert.deepEqual(bodies(), ["m59", "m60", "m61", "m62", "m63", "m64"]);
    assert(before.messages.length === 4 && before !== room.get(), "a view does not change");
    // Void messages go.
    await w.frame({ t: "ready", e: 2, b: 62, n: 62 });
    assert.deepEqual(bodies(), ["m59", "m60", "m61", "m62"]);
    stop();
    const heard = views.length;
    await w.frame({ t: "m", e: 2, b: 62, n: 63, m: [{ a: 1, d: "new" }] });
    assert.equal(views.length, heard);
    assert.deepEqual(bodies().slice(-1), ["new"]);
    assert.equal(room.get().state, "ready");
    room.close();
    assert.equal(room.get().state, "closed");
});
test("a room without older messages, or whose history fails, shows what comes", async () => {
    const errors: unknown[] = [], w = world(() => new Response(null, { status: 500 }));
    const room = openRoom("/rooms/a", { ...w.options, onError: e => errors.push(e) });
    await w.ready(9);
    await w.message(10, "m10");
    assert.deepEqual([room.get().messages.length, errors.length], [1, 1]);
    room.close();
    const empty = world();
    const other = openRoom("/rooms/a", empty.options);
    await empty.ready(0);
    other.close();
});
test("an edge that knows no head: the client fetches the messages, and none shows twice", async () => {
    // It has 3 of the last 5 itself: a row before those is still asked for.
    for (const [recent, from, asked, shown] of [[50, 1, 1, 9], [5, 7, 2, 5], [3, 7, 1, 3]] as const) {
        const rows = (a: number) => new Response(JSON.stringify({ head: { e: 1, n: 9 }, more: false,
            messages: Array.from({ length: 10 - a }, (_, i) => ({ position: { e: 1, n: a + i }, at: 3, body: `m${a + i}` })) }));
        let requests = 0;
        const w = world(after => { requests++; return rows(after === null ? from : Number(after.split(".")[1]) + 1); });
        const room = openRoom("/rooms/a", { ...w.options, recent });
        w.sockets[0].onopen?.();
        await w.frame({ t: "ready", e: 1, n: null });
        await w.tick(1);
        const keys = room.get().messages.map(m => m.key);
        assert.deepEqual([requests, keys.length, new Set(keys).size, keys[keys.length - 1]], [asked, shown, shown, "1.9"]);
        room.close();
    }
});
test("close cuts the request for older messages, and a room that is opened again asks anew", async () => {
    const w = world(), signals: AbortSignal[] = [], errors: unknown[] = [];
    let answer = false;
    const room = openRoom("/rooms/a", { ...w.options, onError: e => errors.push(e), fetch: ((_: string, init: RequestInit) => {
        signals.push(init.signal!);
        return answer ? Promise.resolve(page(58, 60)) : new Promise((_, fail) => init.signal!.addEventListener("abort", () => fail(Error("cut"))));
    }) as typeof fetch });
    await w.ready(60);
    room.close();
    await settle();
    assert.deepEqual([signals[0].aborted, errors.length], [true, 0]);
    answer = true;
    room.connect();
    await w.ready(60);
    assert.deepEqual(room.get().messages.map(m => m.n), [58, 59, 60]);
    assert(!signals[1].aborted);
    room.close();
});
test("live loads after each join, though nothing was published", async () => {
    const w = world(), l = loads();
    const it = live("/rooms/a", l.load, w.options);
    await w.ready(4);
    for (let k = 0; k < 2; k++) { l.ends[k].done(); await settle(); await w.tick(125); }
    assert.equal(l.ends.length, 2);
    // The node died: the page joins the next one, and the room is where it was.
    w.sockets[0].onclose?.({ code: 1006 });
    await w.tick(250);
    assert.equal(w.sockets.length, 2);
    await w.ready(4);
    await w.tick(124);
    assert.equal(l.ends.length, 2, "with the spread");
    await w.tick(1);
    assert.equal(l.ends.length, 3);
    it.close();
});
test("live goes on after a sign-out with connect", async () => {
    const w = world(), l = loads(), errors: unknown[] = [];
    const it = live("/rooms/a", l.load, { ...w.options, onError: e => errors.push(e) });
    await w.ready(4);
    w.sockets[0].onclose?.({ code: 4403 });
    it.connect();
    await settle();
    assert.equal(l.ends.length, 1, "never two at once");
    l.ends[0].fail();
    await settle();
    assert.deepEqual([l.ends.length, l.ends[1].signal.aborted, errors.length], [2, false, 0]);
    l.ends[1].done();
    await settle();
    await w.ready(4);
    await w.message(5, "a");
    await w.tick(125);
    assert.equal(l.ends.length, 3);
    // Where it runs already it changes nothing.
    l.ends[2].done();
    await settle();
    it.connect();
    await w.tick(20000);
    assert.equal(l.ends.length, 3);
    it.close();
});
test("older messages that the room lost while they were fetched do not show", async () => {
    for (const [lose, shown] of [[{ t: "ready", e: 2, b: 58, n: 58 }, ["m57", "m58"]], [{ t: "behind", e: 2, n: 1 }, ["new"]]] as const) {
        let answer: ((r: Response) => void) | undefined;
        const w = world();
        const room = openRoom("/rooms/a", { ...w.options, fetch: (() => answer
            ? Promise.resolve(new Response(JSON.stringify({ head: { e: 2, n: 1 }, reset: { e: 2, n: 1 }, more: false, messages: [{ position: { e: 2, n: 1 }, at: 0, body: "new" }] })))
            : new Promise<Response>(resolve => { answer = resolve; })) as typeof fetch });
        await w.ready(60);
        await w.frame(lose);
        answer!(page(57, 60));
        await settle();
        assert.deepEqual(room.get().messages.map(m => m.body), shown);
        room.close();
    }
});
test("the page's cookies go with every request", async () => {
    const seen: string[] = [], w = world();
    const fetched = ((url: string, init: RequestInit) => {
        seen.push(`${init.method ?? "GET"} ${init.credentials}`);
        return Promise.resolve(init.method ? new Response('{"e":1,"n":61}') : page(58, 60));
    }) as typeof fetch;
    const room = openRoom("https://rooms.example/rooms/a", { ...w.options, fetch: fetched });
    await w.ready(60);
    void room.send("x");
    await settle();
    assert.deepEqual(seen, ["GET include", "POST include"]);
    room.close();
});
test("a reset clears what is shown", async () => {
    const w = world(() => new Response(JSON.stringify({ head: { e: 1, n: 90 }, reset: { e: 1, n: 90 }, more: false, messages: [{ position: { e: 1, n: 90 }, at: 0, body: "m90" }] })));
    const room = openRoom("/rooms/a", { ...w.options, recent: 0 });
    await w.ready(4);
    await w.message(5, "m5");
    await w.frame({ t: "behind", e: 1, n: 90 });
    assert.deepEqual(room.get().messages.map(m => m.body), ["m90"]);
    room.close();
});
