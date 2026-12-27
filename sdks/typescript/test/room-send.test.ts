import { test } from "node:test";
import assert from "node:assert/strict";
import { RoomClient, SendError, type Clock, type Socket } from "../src/room-client";
class FakeClock implements Clock {
    time = 0;
    next = 0;
    tasks = new Map<number, { at: number; fn: () => void }>();
    now() { return this.time; }
    set(fn: () => void, ms: number) { const id = ++this.next; this.tasks.set(id, { at: this.time + ms, fn }); return id; }
    clear(id: unknown) { this.tasks.delete(id as number); }
    tick(ms: number) {
        const end = this.time + ms;
        for (;;) {
            const task = [...this.tasks].sort((a, b) => a[1].at - b[1].at)[0];
            if (!task || task[1].at > end) break;
            this.time = task[1].at;
            this.tasks.delete(task[0]);
            task[1].fn();
        }
        this.time = end;
    }
}
class FakeSocket implements Socket {
    onopen: Socket["onopen"] = null;
    onmessage: Socket["onmessage"] = null;
    onclose: Socket["onclose"] = null;
    onerror: Socket["onerror"] = null;
    send() { }
    close() { }
    frame(f: unknown) { this.onmessage?.({ data: JSON.stringify(f) }); }
}
const settle = async () => { for (let i = 0; i < 40; i++) await Promise.resolve(); };
const at = (n: number, e = 1) => new Response(JSON.stringify({ e, n }));
/** A room's client, each publish of which the test answers itself. */
async function room() {
    const clock = new FakeClock(), sockets: FakeSocket[] = [], states: string[] = [];
    const posts: { url: string; id: string; body: string; answer: (r: Response | Error) => Promise<void> }[] = [];
    let page: () => Response = () => { throw Error("unexpected history"); };
    const client = new RoomClient({ join: "wss://x/join", history: "https://x/history", publish: "https://x/publish", clock, random: () => .5,
        wakes: () => () => { }, onState: s => { states.push(s); },
        socket: () => { const s = new FakeSocket(); sockets.push(s); return s; },
        fetch: ((url: string, init: RequestInit = {}) => {
            if (init.method !== "POST") return Promise.resolve().then(page);
            assert.equal(new Headers(init.headers).get("content-type"), "application/json");
            return new Promise<Response>((resolve, reject) => {
                posts.push({ url, ...JSON.parse(String(init.body)), answer: r => { r instanceof Error ? reject(r) : resolve(r); return settle(); } });
            });
        }) as typeof fetch });
    const r = { clock, sockets, states, posts, client, history(f: () => Response) { page = f; },
        async ready(n: number, e = 1) { const s = sockets[sockets.length - 1]; s.onopen?.(); s.frame({ t: "ready", e, n }); await settle(); },
        async drop() { sockets[sockets.length - 1].onclose?.({ code: 1006 }); await settle(); },
        async message(n: number, d: string, i?: string) { sockets[sockets.length - 1].frame({ t: "m", e: 1, b: 0, n, m: [{ a: 0, d, ...(i ? { i } : {}) }] }); await settle(); },
        /** What became of a sent message, once it is settled. */
        send(body: string, id?: string) {
            const o: { is: unknown } = { is: undefined };
            client.send(body, id).then(p => { o.is = p ?? "sent"; }, e => { assert(e instanceof SendError); o.is = [e.outcome, e.status]; });
            return o;
        } };
    client.connect();
    return r;
}
test("messages go one after the other, each with an id of its own, and tell their position", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a"), b = r.send("b", "mine");
    await settle();
    assert.deepEqual(r.posts.map(p => [p.url, p.body]), [["https://x/publish", "a"]]);
    assert(/^[0-9a-f-]{32,36}$/.test(r.posts[0].id));
    await r.posts[0].answer(at(5));
    assert.deepEqual([a.is, b.is], [{ e: 1, n: 5 }, undefined]);
    assert.deepEqual([r.posts[1].body, r.posts[1].id], ["b", "mine"]);
    // A front that hands on the room's answer: a list.
    await r.posts[1].answer(new Response('[{"e":1,"n":6}]'));
    assert.deepEqual(b.is, { e: 1, n: 6 });
    r.client.close();
});
test("before the room is there, and while it is away, messages wait in order", async () => {
    const r = await room();
    const a = r.send("a");
    await settle();
    assert.equal(r.posts.length, 0);
    await r.ready(4);
    assert.equal(r.posts.length, 1);
    await r.posts[0].answer(at(5));
    await r.drop();
    const b = r.send("b"), c = r.send("c");
    r.clock.tick(250);
    await settle();
    assert.equal(r.posts.length, 1);
    // Joined, and still behind: what was sent before may be in what is missing.
    r.history(() => new Response(JSON.stringify({ head: { e: 1, n: 6 }, more: false, messages: [5, 6].map(n => ({ position: { e: 1, n }, at: 0, body: "x" })) })));
    const s = r.sockets[1];
    s.onopen?.();
    s.frame({ t: "ready", e: 1, n: 6 });
    assert.equal(r.posts.length, 1);
    await settle();
    assert.equal(r.posts[1].body, "b");
    await r.posts[1].answer(at(7));
    await r.posts[2].answer(at(8));
    assert.deepEqual([a.is, b.is, c.is], [{ e: 1, n: 5 }, { e: 1, n: 7 }, { e: 1, n: 8 }]);
    r.client.close();
});
for (const [what, failure] of [["no answer", () => Error("network")], ["a 503", () => new Response(null, { status: 503, headers: { "Retry-After": "2" } })],
    ["a 429", () => new Response(null, { status: 429, headers: { "Retry-After": "2" } })]] as [string, () => Response | Error][])
    test(`${what}: the same message goes again under the same id, and the next waits`, async () => {
        const r = await room();
        await r.ready(4);
        const a = r.send("a"), b = r.send("b");
        await settle();
        await r.posts[0].answer(failure());
        const wait = (what === "no answer" ? 0 : 2000) + 250;
        r.clock.tick(wait - 1);
        await settle();
        assert.equal(r.posts.length, 1);
        r.clock.tick(1);
        await settle();
        assert.deepEqual([r.posts[1].id, r.posts[1].body], [r.posts[0].id, "a"]);
        await r.posts[1].answer(at(5));
        await r.posts[2].answer(at(6));
        assert.deepEqual([a.is, b.is], [{ e: 1, n: 5 }, { e: 1, n: 6 }]);
        r.client.close();
    });
test("a message whose answer was lost is known by its id when the room brings it", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a", "k"), b = r.send("b");
    await settle();
    await r.posts[0].answer(Error("network"));
    await r.message(5, "a", "k");
    assert.deepEqual(a.is, { e: 1, n: 5 });
    assert.equal(r.posts[1].body, "b");
    r.clock.tick(20000);
    await settle();
    assert.equal(r.posts.length, 2);
    // Its own answer, late: of a message that is through.
    await r.posts[1].answer(at(6));
    assert.deepEqual(b.is, { e: 1, n: 6 });
    r.client.close();
});
test("somebody else's message under an id that was not sent yet settles nothing", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a"), b = r.send("b", "k");
    await settle();
    await r.message(5, "x", "k");
    assert.deepEqual([a.is, b.is], [undefined, undefined]);
    r.client.close();
    await settle();
});
test("a refusal is of that message alone; after a try without an answer it is not sure", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a"), b = r.send("b"), c = r.send("c");
    await settle();
    await r.posts[0].answer(new Response(null, { status: 413 }));
    assert.deepEqual(a.is, ["not-sent", 413]);
    // Reading and writing are two rights: 403 here is no end of the page's access.
    await r.posts[1].answer(new Response(null, { status: 403 }));
    assert.deepEqual(b.is, ["not-sent", 403]);
    assert.equal(r.states.at(-1), "ready");
    await r.posts[2].answer(Error("network"));
    r.clock.tick(250);
    await settle();
    await r.posts[3].answer(new Response(null, { status: 400 }));
    assert.deepEqual(c.is, ["unknown", 400]);
    r.client.close();
});
test("401: signed out, and nothing waits for whoever signs in next", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a"), b = r.send("b");
    await settle();
    await r.posts[0].answer(new Response(null, { status: 401 }));
    // Once can be a proxy: the same message asks again.
    assert.equal(r.states.at(-1), "ready");
    r.clock.tick(2000);
    await settle();
    assert.equal(r.posts[1].body, "a");
    await r.posts[1].answer(new Response(null, { status: 401 }));
    assert.equal(r.states.at(-1), "signed-out");
    assert.deepEqual([a.is, b.is], [["not-sent", 401], ["not-sent", undefined]]);
    r.client.connect();
    await r.ready(4);
    assert.equal(r.posts.length, 2);
    r.client.close();
});
test("one 401 costs a message a moment, no more", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a");
    await settle();
    await r.posts[0].answer(new Response(null, { status: 401 }));
    r.clock.tick(2000);
    await settle();
    await r.posts[1].answer(at(5));
    assert.deepEqual(a.is, { e: 1, n: 5 });
    r.client.close();
});
test("an end tells what may have been sent from what was not", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a"), b = r.send("b");
    await settle();
    r.client.close();
    await settle();
    assert.deepEqual([a.is, b.is], [["unknown", undefined], ["not-sent", undefined]]);
    const c = r.send("c");
    await settle();
    assert.deepEqual(c.is, ["not-sent", undefined]);
    await r.posts[0].answer(at(5));
    assert.equal(r.clock.tasks.size, 0);
});
test("a message is not sent again once the room may have forgotten its id", async () => {
    for (const gone of ["messages", "bytes", "reset"]) {
        const r = await room();
        await r.ready(4);
        const a = r.send("a"), b = r.send("b");
        await settle();
        if (gone === "messages") {
            const m = Array.from({ length: 1000 }, () => ({ a: 0, d: "x" }));
            r.sockets[0].frame({ t: "m", e: 1, b: 0, n: 5, m });
        }
        else if (gone === "bytes")
            for (let n = 5; n < 21; n++) await r.message(n, "x".repeat(100000));
        else {
            r.history(() => new Response(JSON.stringify({ head: { e: 1, n: 90 }, reset: { e: 1, n: 90 }, more: false, messages: [{ position: { e: 1, n: 90 }, at: 0, body: "x" }] })));
            r.sockets[0].frame({ t: "behind", e: 1, n: 90 });
        }
        await settle();
        await r.posts[0].answer(Error("network"));
        r.clock.tick(250);
        await settle();
        assert.deepEqual(a.is, ["unknown", undefined], gone);
        // The next one is new, and goes.
        assert.equal(r.posts[1].body, "b", gone);
        await r.posts[1].answer(at(2000));
        assert.deepEqual(b.is, { e: 1, n: 2000 });
        r.client.close();
    }
});
test("a message that nobody takes does not hold up the rest for ever", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a"), b = r.send("b");
    await settle();
    for (let k = 0; k < 8; k++) {
        assert.equal(r.posts[k].body, "a");
        await r.posts[k].answer(new Response(null, { status: 500 }));
        r.sockets[0].frame({ t: "pong", e: 1, n: 4 });
        r.clock.tick(15000);
        await settle();
    }
    assert.deepEqual(a.is, ["unknown", 500]);
    await r.posts[8].answer(at(5));
    assert.deepEqual(b.is, { e: 1, n: 5 });
    r.client.close();
});
test("256 messages may wait, and no more", async () => {
    const r = await room();
    const all = Array.from({ length: 257 }, (_, i) => r.send(String(i)));
    await settle();
    assert.equal(all[255].is, undefined);
    assert.deepEqual(all[256].is, ["not-sent", undefined]);
    r.client.close();
    await settle();
});
test("a function publishes for a front with routes of its own", async () => {
    const sent: unknown[] = [];
    const socket = new FakeSocket();
    const client = new RoomClient({ join: "wss://x/join", history: "https://x/history", clock: new FakeClock(), socket: () => socket, wakes: () => () => { },
        publish: async m => { sent.push(m); return new Response("ok"); } });
    client.connect();
    socket.onopen?.();
    socket.frame({ t: "ready", e: 1, n: 0 });
    assert.equal(await client.send("a", "k"), undefined);
    assert.deepEqual(sent, [{ id: "k", body: "a" }]);
    client.close();
});
test("a rate limit leaves no doubt: nobody ran the message", async () => {
    const r = await room();
    await r.ready(4);
    const a = r.send("a");
    await settle();
    await r.posts[0].answer(new Response(null, { status: 429 }));
    r.clock.tick(250);
    await settle();
    await r.posts[1].answer(new Response(null, { status: 400 }));
    assert.deepEqual(a.is, ["not-sent", 400]);
    r.client.close();
});
