import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
    ChannelClient, ChannelProtocolError, FALLBACK_MS, PROTOCOL, encodeData, parseControl, parseData,
    type Clock, type WsLike,
} from "../src/channels-client";
import { acceptChannels, isChannel, isChannelHandshake, isWebSocket, type ActorRequest } from "../src/request";

const utf8 = new TextEncoder();

/** The shared file of malformed inputs (ADR 0050, section 2): the cases a
 * client library reads, with the outcome each must give. */
test("the shared malformed inputs give their outcomes", () => {
    const file = JSON.parse(readFileSync("../../conformance/channels/frames.json", "utf8"));
    let ran = 0;
    for (const c of file.cases) {
        if (c.dir === "client") continue; // what the server reads
        let outcome: any;
        if (c.kind === "text") {
            const text = typeof c.input === "string" ? c.input : c.input.before + c.input.unit.repeat(c.input.repeat) + c.input.after;
            try {
                const f = parseControl(text);
                outcome = f.t === "ignored" ? { ignored: true } : { frame: f };
            } catch (e) {
                assert(e instanceof ChannelProtocolError, `${c.name}: ${e}`);
                outcome = { close: e.code };
            }
        } else {
            let bytes: Uint8Array;
            if (typeof c.input === "string") bytes = Uint8Array.from(c.input.match(/../g) ?? [], (h: string) => parseInt(h, 16));
            else {
                const head = Uint8Array.from(c.input.head.match(/../g), (h: string) => parseInt(h, 16));
                bytes = new Uint8Array(head.length + c.input.zeros);
                bytes.set(head);
            }
            try {
                const d = parseData(bytes);
                outcome = { data: { c: d.c, kind: d.text ? "text" : "binary", len: d.payload.length } };
            } catch (e) {
                assert(e instanceof ChannelProtocolError, `${c.name}: ${e}`);
                outcome = { close: e.code };
            }
        }
        for (const [k, v] of Object.entries(c.expect)) {
            if (v && typeof v === "object") {
                for (const [kk, vv] of Object.entries(v as object)) assert.deepEqual(outcome[k]?.[kk], vv, `${c.name}: ${JSON.stringify(outcome)}`);
            } else assert.deepEqual(outcome[k], v, `${c.name}: ${JSON.stringify(outcome)}`);
        }
        ran++;
    }
    assert(ran >= 40, `only ${ran} cases ran`);
});

test("data frames round trip", () => {
    const d = parseData(encodeData(4294967295, "é"));
    assert.deepEqual([d.c, d.text, [...d.payload]], [4294967295, true, [0xc3, 0xa9]]);
    const b = parseData(encodeData(7, new Uint8Array([1, 2])));
    assert.deepEqual([b.c, b.text, [...b.payload]], [7, false, [1, 2]]);
});

const request = (headers: [string, string][]): ActorRequest => ({ method: "GET", path: "/", headerList: headers, body: new Uint8Array() } as unknown as ActorRequest);

test("the front's helpers read the host's marks only", () => {
    assert.equal(isChannel(request([["x-wasmkeep-upgrade", "channel"]])), true);
    assert.equal(isWebSocket(request([["x-wasmkeep-upgrade", "channel"]])), false, "a sub is not a websocket");
    assert.equal(isChannelHandshake(request([["x-wasmkeep-upgrade", "channels"]])), true);
    assert.equal(isChannel(request([["sec-websocket-protocol", PROTOCOL]])), false);
    const refused = acceptChannels(request([["x-wasmkeep-upgrade", "websocket"]]), ["/rooms/*"]) as { status: number };
    assert.equal(refused.status, 400);
    const ok = acceptChannels(request([["x-wasmkeep-upgrade", "channels"]]), ["/rooms/*", "/inbox"], ["cookie"]) as { status: number; headerList: [string, string][] };
    assert.equal(ok.status, 200);
    assert.deepEqual(ok.headerList, [
        ["x-wasmkeep-channels", "v1"],
        ["x-wasmkeep-channels-path", "/rooms/*"],
        ["x-wasmkeep-channels-path", "/inbox"],
        ["x-wasmkeep-channels-keep", "cookie"],
    ]);
    assert.throws(() => acceptChannels(request([["x-wasmkeep-upgrade", "channels"]]), []));
});

class FakeClock implements Clock {
    time = 0;
    private timers = new Map<number, { at: number; fn: () => void }>();
    private id = 0;
    now() { return this.time; }
    set(fn: () => void, ms: number) { this.timers.set(++this.id, { at: this.time + ms, fn }); return this.id; }
    clear(id: unknown) { this.timers.delete(id as number); }
    advance(ms: number) {
        this.time += ms;
        for (;;) {
            const due = [...this.timers.entries()].filter(([, t]) => t.at <= this.time).sort((a, b) => a[1].at - b[1].at)[0];
            if (!due) return;
            this.timers.delete(due[0]);
            due[1].fn();
        }
    }
}

class FakeSocket implements WsLike {
    protocol = "";
    binaryType = "blob";
    onopen: (() => void) | null = null;
    onmessage: ((event: { data: unknown }) => void) | null = null;
    onclose: ((event: { code: number; reason: string }) => void) | null = null;
    onerror: (() => void) | null = null;
    sent: (string | Uint8Array)[] = [];
    closed?: number;
    open = false;
    constructor(readonly url: string, readonly protocols?: string[]) {}
    /** As a browser: nothing before open, nothing after close. */
    send(data: string | Uint8Array) {
        if (!this.open || this.closed !== undefined) throw Error("InvalidStateError");
        this.sent.push(data);
    }
    /** As a browser: no code, 1000, or 3000 to 4999. */
    close(code?: number) {
        if (code !== undefined && code !== 1000 && (code < 3000 || code > 4999)) throw Error("InvalidAccessError");
        this.closed = code ?? 1005;
    }
    /** The server's side. */
    accept(selected: string) { this.protocol = selected; this.open = true; this.onopen?.(); }
    control(f: object) { this.onmessage?.({ data: JSON.stringify(f) }); }
    data(c: number, text: string) { this.onmessage?.({ data: encodeData(c, text).buffer }); }
    drop(code: number) { this.closed ??= code; this.onclose?.({ code, reason: "" }); }
    frames() { return this.sent.filter(s => typeof s === "string").map(s => JSON.parse(s as string)); }
}

function harness() {
    const clock = new FakeClock();
    const sockets: FakeSocket[] = [];
    const client = new ChannelClient({
        url: "wss://app.example/channels",
        plain: path => `wss://app.example${path}`,
        clock,
        random: () => 0.5,
        socket: (url, protocols) => { const s = new FakeSocket(url, protocols); sockets.push(s); return s; },
    });
    return { clock, sockets, client };
}

const hello = { t: "hello", v: 1, max: 32, pending: 2, w: 65536, m: 16 };

test("channels open on one socket, pending at a time, and flow within their windows", () => {
    const { sockets, client } = harness();
    const got: [string, unknown, number][] = [];
    const chans = ["/a", "/b", "/c"].map(p => client.subscribe(p, {
        onOpen: gen => got.push([p, "open", gen]),
        onMessage: (d, gen) => got.push([p, d, gen]),
    }, { messages: 4 }));
    assert.equal(sockets.length, 1);
    const ws = sockets[0];
    assert.deepEqual(ws.protocols, [PROTOCOL]);
    ws.accept(PROTOCOL);
    assert.deepEqual(ws.sent, [], "nothing before hello");
    ws.control(hello);
    // `pending` (2) at a time.
    assert.deepEqual(ws.frames().map(f => [f.t, f.c, f.p]), [["sub", 1, "/a"], ["sub", 2, "/b"]]);
    ws.control({ t: "open", c: 1 });
    // An open frees a slot: c is sent at once.
    assert.deepEqual(ws.frames()[2], { t: "sub", c: 3, p: "/c", w: 65536, m: 4 });
    ws.control({ t: "refused", c: 2, s: 403, a: 0, r: "no" });
    assert.equal(ws.frames().length, 3);
    ws.control({ t: "open", c: 3 });
    // Data, and credit given back half a window at a time.
    ws.data(1, "x");
    ws.data(1, "y");
    assert.deepEqual(got, [["/a", "open", 1], ["/c", "open", 1], ["/a", "x", 1], ["/a", "y", 1]]);
    assert.deepEqual(ws.frames().at(-1), { t: "credit", c: 1, n: 2, m: 2 });
    // The server's window: 16 messages (hello's m), then wait for credit.
    for (let i = 0; i < 20; i++) chans[0].send(`m${i}`);
    const data = () => ws.sent.filter(s => typeof s !== "string").length;
    assert.equal(data(), 16);
    ws.control({ t: "credit", c: 1, m: 3 });
    assert.equal(data(), 19);
    // Stale frames (an unknown number) are dropped.
    ws.control({ t: "closed", c: 99, code: 1000, r: "" });
    ws.data(99, "stale");
    assert.equal(got.length, 4);
});

test("an older node: one failed attempt, plain sockets, no channels again for five minutes", () => {
    const { clock, sockets, client } = harness();
    const opened: string[] = [];
    client.subscribe("/rooms/a", { onOpen: () => opened.push("a") });
    client.subscribe("/rooms/b", { onOpen: () => opened.push("b") });
    // The node answered 101 with no protocol selected.
    sockets[0].accept("");
    assert.deepEqual(sockets[0].sent, [], "no channel frame on a socket without the protocol");
    assert.equal(sockets[0].closed, 1000);
    assert.deepEqual(sockets.slice(1).map(s => [s.url, s.protocols]), [
        ["wss://app.example/rooms/a", undefined],
        ["wss://app.example/rooms/b", undefined],
    ]);
    for (const s of sockets.slice(1)) s.accept("");
    assert.deepEqual(opened, ["a", "b"]);
    // Within five minutes a new channel is a plain socket too.
    clock.advance(FALLBACK_MS - 1);
    client.subscribe("/rooms/c");
    assert.equal(sockets.at(-1)!.url, "wss://app.example/rooms/c");
    // After them, channels are tried again.
    clock.advance(2);
    client.subscribe("/rooms/d");
    assert.equal(sockets.at(-1)!.url, "wss://app.example/channels");
});

test("a handshake that fails falls back too; plain sockets failing as well prove nothing", () => {
    const { sockets, client } = harness();
    client.subscribe("/rooms/a");
    sockets[0].onerror?.();
    assert.equal(sockets[1].url, "wss://app.example/rooms/a");
    assert.equal(client.plain, true);
    // The plain socket fails before opening: an outage, not an older node.
    sockets[1].drop(1006);
    assert.equal(client.plain, false);
});

test("a closed channel resubscribes alone; a refusal with a waits; a final close ends it", () => {
    const { clock, sockets, client } = harness();
    const ends: unknown[] = [];
    client.subscribe("/edge", { onClose: (code, r) => ends.push(["closed", code, r]) });
    client.subscribe("/other", { onClose: (code, r) => ends.push(["closed", code, r]), onRefused: (s, r) => ends.push(["refused", s, r]) });
    const ws = sockets[0];
    ws.accept(PROTOCOL);
    ws.control(hello);
    ws.control({ t: "open", c: 1 });
    ws.control({ t: "open", c: 2 });
    // The edge moved (4801): that channel alone subscribes again, soon.
    ws.control({ t: "closed", c: 1, code: 4801, r: "moved" });
    clock.advance(999);
    assert.equal(ws.frames().filter(f => f.t === "sub").length, 2);
    clock.advance(1);
    assert.deepEqual(ws.frames().at(-1), { t: "sub", c: 3, p: "/edge", w: 65536, m: 32 });
    // Refused 503 with a of 2: waits 2 s, then rule 5's delay (its second
    // try in a row: up to 1 s, half of it with this random).
    ws.control({ t: "refused", c: 3, s: 503, a: 2, r: "busy" });
    clock.advance(2000);
    assert.equal(ws.frames().filter(f => f.t === "sub").length, 3);
    clock.advance(500);
    assert.deepEqual(ws.frames().at(-1).c, 4);
    // A revocation (4403) ends the channel for good.
    ws.control({ t: "closed", c: 2, code: 4403, r: "revoked" });
    clock.advance(60000);
    assert.deepEqual(ends, [["closed", 4403, "revoked"]]);
    assert.equal(ws.frames().filter(f => f.p === "/other").length, 1);
});

test("going: channels move to a new generation, the old one is unsubscribed after the switch", () => {
    const { sockets, client } = harness();
    const got: [string, number][] = [];
    const ch = client.subscribe("/room", { onMessage: (d, gen) => got.push([d as string, gen]) });
    const old = sockets[0];
    old.accept(PROTOCOL);
    old.control(hello);
    old.control({ t: "open", c: 1 });
    old.data(1, "before");
    old.control({ t: "going", d: 30 });
    assert.equal(sockets.length, 2, "a new socket at once");
    const next = sockets[1];
    next.accept(PROTOCOL);
    next.control(hello);
    assert.deepEqual(next.frames()[0], { t: "sub", c: 1, p: "/room", w: 65536, m: 32 });
    // Until the new channel opens, the old generation still feeds the room.
    old.data(1, "still old");
    next.control({ t: "open", c: 1 });
    assert.equal(ch.generation, 2);
    assert.deepEqual(old.frames().at(-1), { t: "unsub", c: 1 });
    // From the switch on, frames of the old generation are dropped.
    old.data(1, "late old");
    next.data(1, "new");
    assert.deepEqual(got, [["before", 1], ["still old", 1], ["new", 2]]);
    // Its last channel gone, the old socket is closed by the client.
    old.control({ t: "closed", c: 1, code: 1000, r: "" });
    assert.equal(old.closed, 1000);
});

test("a lost socket resubscribes its channels on a new one after its own delay", () => {
    const { clock, sockets, client } = harness();
    client.subscribe("/a");
    client.subscribe("/b");
    sockets[0].accept(PROTOCOL);
    sockets[0].control(hello);
    sockets[0].control({ t: "open", c: 1 });
    sockets[0].control({ t: "open", c: 2 });
    sockets[0].drop(1006);
    assert.equal(sockets.length, 1);
    clock.advance(250);
    assert.equal(sockets.length, 2);
    sockets[1].accept(PROTOCOL);
    sockets[1].control(hello);
    assert.deepEqual(sockets[1].frames().map(f => [f.t, f.c, f.p]), [["sub", 1, "/a"], ["sub", 2, "/b"]]);
});

test("a protocol error from the server closes the socket with its code", () => {
    const { sockets, client } = harness();
    const errors: unknown[] = [];
    (client as unknown as { options: { onError: (e: unknown) => void } }).options.onError = e => errors.push(e);
    client.subscribe("/a");
    sockets[0].accept(PROTOCOL);
    sockets[0].onmessage?.({ data: utf8.encode("not data").buffer.slice(0, 3) });
    assert.equal(sockets[0].closed, 1005);
    assert.equal(errors.length, 1);
});

test("in the fallback a message waits for its plain socket to open", () => {
    const { sockets, client } = harness();
    const ch = client.subscribe("/rooms/a");
    sockets[0].accept("");
    ch.send("early");
    assert.deepEqual(sockets[1].sent, []);
    sockets[1].accept("");
    assert.deepEqual(sockets[1].sent, ["early"]);
    assert.throws(() => ch.close(1002), RangeError);
});

test("a path given as a function is asked again at each subscribe", () => {
    const { clock, sockets, client } = harness();
    let n = 0;
    client.subscribe(() => `/rooms/a?n=${n}`);
    const ws = sockets[0];
    ws.accept(PROTOCOL);
    ws.control(hello);
    ws.control({ t: "open", c: 1 });
    n = 42;
    ws.control({ t: "closed", c: 1, code: 4802, r: "slow" });
    clock.advance(1000);
    assert.deepEqual(ws.frames().filter(f => f.t === "sub").map(f => f.p), ["/rooms/a?n=0", "/rooms/a?n=42"]);
});

test("a node going down: each channel is subscribed once on the next socket", () => {
    const { clock, sockets, client } = harness();
    client.subscribe("/a");
    client.subscribe("/b");
    sockets[0].accept(PROTOCOL);
    sockets[0].control(hello);
    sockets[0].control({ t: "open", c: 1 });
    sockets[0].control({ t: "open", c: 2 });
    // The node stops: its channels close with 1012, one after the other,
    // then the socket.
    sockets[0].control({ t: "closed", c: 1, code: 1012, r: "node shutting down" });
    clock.advance(600);
    sockets[0].control({ t: "closed", c: 2, code: 1012, r: "node shutting down" });
    sockets[0].drop(1012);
    // /a's delay runs out first, while the node is still down: its
    // handshake fails, both channels try plain sockets, which fail too.
    clock.advance(400);
    sockets.at(-1)!.onerror?.();
    for (const s of sockets.slice(2)) s.drop(1006);
    // The node is back.
    clock.advance(500);
    const ws = sockets.at(-1)!;
    assert.deepEqual(ws.protocols, [PROTOCOL]);
    ws.accept(PROTOCOL);
    ws.control(hello);
    ws.control({ t: "open", c: 1 });
    ws.control({ t: "open", c: 2 });
    clock.advance(60000);
    assert.deepEqual(ws.frames().filter(f => f.t === "sub").map(f => f.p), ["/a", "/b"], "one sub per channel");
});

const subs = (ws: FakeSocket) => ws.frames().filter(f => f.t === "sub").map(f => f.p);

test("both sockets of a move lost one after the other: every channel subscribes again", () => {
    const { clock, sockets, client } = harness();
    const opened: string[] = [];
    client.subscribe("/a", { onOpen: () => opened.push("/a") });
    client.subscribe("/b", { onOpen: () => opened.push("/b") });
    const old = sockets[0];
    old.accept(PROTOCOL);
    old.control(hello);
    old.control({ t: "open", c: 1 });
    old.control({ t: "open", c: 2 });
    old.control({ t: "going", d: 30 });
    const next = sockets[1];
    next.accept(PROTOCOL);
    next.control(hello);
    assert.deepEqual(subs(next), ["/a", "/b"]);
    // /b has moved, /a is still on the old socket when the network goes.
    next.control({ t: "open", c: 2 });
    old.drop(1006);
    next.drop(1006);
    clock.advance(60000);
    assert.equal(sockets.length, 3);
    const ws = sockets[2];
    ws.accept(PROTOCOL);
    ws.control(hello);
    assert.deepEqual(subs(ws).sort(), ["/a", "/b"]);
    opened.length = 0;
    for (const f of ws.frames().filter(f => f.t === "sub")) ws.control({ t: "open", c: f.c });
    assert.deepEqual(opened.sort(), ["/a", "/b"]);
});

test("more channels than pending: every one opens as slots free", () => {
    const { sockets, client } = harness();
    const opened: string[] = [];
    const paths = ["/a", "/b", "/c", "/d", "/e", "/f"];
    for (const p of paths) client.subscribe(p, { onOpen: () => opened.push(p) });
    const ws = sockets[0];
    ws.accept(PROTOCOL);
    ws.control({ ...hello, pending: 4 });
    assert.deepEqual(subs(ws), paths.slice(0, 4));
    ws.control({ t: "open", c: 1 });
    assert.deepEqual(subs(ws), paths.slice(0, 5));
    ws.control({ t: "open", c: 2 });
    assert.deepEqual(subs(ws), paths);
    for (const c of [3, 4, 5, 6]) ws.control({ t: "open", c });
    assert.deepEqual(opened.sort(), paths);
});

test("an established channel that closes frees its slot for a queued one", () => {
    const { sockets, client } = harness();
    for (const p of ["/a", "/b", "/c"]) client.subscribe(p);
    const ws = sockets[0];
    ws.accept(PROTOCOL);
    ws.control({ ...hello, pending: 1, max: 1 });
    ws.control({ t: "open", c: 1 });
    assert.deepEqual(subs(ws), ["/a"], "max 1: b waits for a room");
    ws.control({ t: "closed", c: 1, code: 1000, r: "" });
    assert.deepEqual(subs(ws), ["/a", "/b"]);
});

test("cancelling pending subscriptions releases each slot once", () => {
    const { sockets, client } = harness();
    const first = ["/a", "/b", "/c", "/d"].map(p => client.subscribe(p));
    const ws = sockets[0];
    ws.accept(PROTOCOL);
    ws.control({ ...hello, pending: 4 });
    assert.deepEqual(subs(ws), ["/a", "/b", "/c", "/d"]);
    for (const ch of first) ch.close();
    // The host answers each unsub with a closed for the pending sub.
    for (const c of [1, 2, 3, 4]) ws.control({ t: "closed", c, code: 1000, r: "" });
    // A repeated closed for a gone sub must not release a slot twice.
    ws.control({ t: "closed", c: 1, code: 1000, r: "" });
    const again = ["/e", "/f", "/g", "/h", "/i"].map(p => client.subscribe(p));
    assert.deepEqual(subs(ws).slice(4), ["/e", "/f", "/g", "/h"], "four slots, no more, no fewer");
    ws.control({ t: "open", c: 5 });
    assert.deepEqual(subs(ws).slice(8), ["/i"]);
    void again;
});

test("a pending subscription cancelled before its open still releases its slot once", () => {
    const { sockets, client } = harness();
    const a = client.subscribe("/a");
    client.subscribe("/b");
    client.subscribe("/c");
    const ws = sockets[0];
    ws.accept(PROTOCOL);
    ws.control({ ...hello, pending: 2 });
    a.close();
    ws.control({ t: "open", c: 1 }); // crossed the unsub
    assert.deepEqual(subs(ws), ["/a", "/b", "/c"]);
    ws.control({ t: "closed", c: 1, code: 1000, r: "" });
    ws.control({ t: "open", c: 2 });
    ws.control({ t: "open", c: 3 });
    client.subscribe("/d");
    client.subscribe("/e");
    client.subscribe("/f");
    assert.deepEqual(subs(ws).slice(3), ["/d", "/e"], "pending 2: f waits");
});

test("a text message keeps its leading byte order mark", () => {
    const { sockets, client } = harness();
    const got: unknown[] = [];
    client.subscribe("/a", { onMessage: d => got.push(d) });
    const ws = sockets[0];
    ws.accept(PROTOCOL);
    ws.control(hello);
    ws.control({ t: "open", c: 1 });
    const frame = encodeData(1, new Uint8Array([0xef, 0xbb, 0xbf, 0x78]));
    frame[0] = 1;
    ws.onmessage?.({ data: frame.buffer });
    assert.deepEqual(got, ["\ufeffx"]);
});
