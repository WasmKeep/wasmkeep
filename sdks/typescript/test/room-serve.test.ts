import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { install } from "./host-stub";
import { decide, disconnect, message, serve, type Access, type ServeOptions } from "../src/room-serve";
import { Writer } from "../src/wire";
import type { ActorRequest, ActorResponse } from "../src/request";

const enc = new TextEncoder();
/** The room as its front sees it: what it was asked, in the words of the vectors. */
function room() {
    const asked: string[] = [];
    let after = "";
    install((address, req) => {
        const body = req.body ?? new Uint8Array(), view = new DataView(body.buffer, body.byteOffset, body.length);
        const u64 = (at: number) => view.getBigUint64(at);
        if (req.path.endsWith("/lookup")) {
            return { status: 200, headers: [], body: new Writer().u64(1).u64(0).u64(0).u64(0).bytes(enc.encode("edge/e1")).u64(1).bytes(new Uint8Array()).finish() };
        }
        if (req.path.endsWith("/history-json")) {
            const from = u64(0) === 1n;
            after = from ? ` ${u64(8)}.${u64(16)}` : "";
            asked.push(`history ${address.slice(5)} ${u64(from ? 24 : 8)}${after}`);
            return { status: 200, headers: [], body: enc.encode("{}") };
        }
        if (req.path.endsWith("/publish")) {
            asked.push(`publish ${address.slice(5)}`);
            return { status: 200, headers: [], body: new Writer().u64(1).u64(3).u64(9).u64(0).finish() };
        }
        return { status: 200, headers: [], body: new Uint8Array() };
    });
    return asked;
}
function request(line: string, body = '{"id":"k","body":"b"}'): ActorRequest {
    const [method, path, upgrade, origin, authority] = line.split(" "), headers: Record<string, string> = {};
    if (upgrade !== "-") headers["x-wasmkeep-upgrade"] = upgrade;
    if (origin !== "-") headers.origin = origin;
    if (method === "POST") headers["content-type"] = "application/json";
    return { method, path, headers, authority: authority === "-" ? undefined : authority,
        text: ((limit: number = Infinity) => enc.encode(body).length > limit ? undefined : body) as ActorRequest["text"], bytes: ((limit: number = Infinity) => enc.encode(body).length > limit ? undefined : enc.encode(body)) as ActorRequest["bytes"], json: () => JSON.parse(body) };
}
const whole = (r: ActorResponse) => r as { status: number; headers: Record<string, string>; body: string };
const options = (who: ServeOptions["who"], more: Partial<ServeOptions> = {}): ServeOptions => ({ path: "/rooms/", origins: ["https://app.example"], who, ...more });
test("what a front makes of a request to a room, shared with Rust", () => {
    const lines = readFileSync("../../crates/wasmkeep-sdk/src/broadcast/serve-vectors.txt", "utf8").split("\n").filter(l => l && !l.startsWith("#"));
    let asks = 0, bodies = 0;
    for (const line of lines) {
        const last = line.lastIndexOf("|"), want = line.slice(last + 1);
        if (line.startsWith("body|")) {
            bodies++;
            const sent = message(enc.encode(line.slice(5, last)));
            assert.equal(sent ? `${sent.id} ${sent.body}` : "400", want, line);
            continue;
        }
        asks++;
        const [, request, who] = line.split("|"), [method, target, upgrade, origin, host, ...more] = request.split(" ");
        const given = (s: string) => s === "-" ? undefined : s === "(empty)" ? "" : s;
        const option = (key: string) => more.find(m => m.startsWith(key))?.slice(key.length);
        const d = decide("/rooms/", ["https://app.example"], { method, target, upgrade: given(upgrade), origin: given(origin), host: given(host),
            https: option("proto=") === "https", content: given(option("type=") ?? "application/json") }, () => {
            assert(who !== "-", `the app is asked: ${line}`);
            const [may, name, write] = who.split(":");
            const mistakes: Record<string, unknown> = { nothing: undefined, pending: Promise.resolve({ name: "ann", write: true }), other: Number(name), name: { name: Number(name) } };
            return may in mistakes ? mistakes[may] : name === undefined ? Number(may) : { name, write: write ?? may === "write" };
        });
        let got: string = d.do === "else" ? "none" : d.do === "status" ? String(d.status) : d.do === "preflight" ? `preflight ${d.method}` : "";
        if (d.do === "ask") {
            const { op, room, name, limit, after } = d.ask;
            got = `${op} ${room} ${op === "history" ? limit : name}${op !== "publish" && after ? ` ${after.e}.${after.n}` : ""}`;
        }
        assert.equal(got + (d.shared ? " shared" : ""), want, line);
    }
    assert.deepEqual([asks, bodies], [170, 39]);
    assert.equal(message(new Uint8Array([...enc.encode('{"id":"k","body":"'), 0xff, ...enc.encode('"}')])), undefined, "no UTF-8");
});
test("a request goes to the room as it was decided", () => {
    const asked = room(), yes: ServeOptions["who"] = () => ({ name: "ann", write: true });
    const join = whole(serve(request("GET /rooms/a/join?e=2&n=7 websocket - h"), options(yes))!);
    assert.deepEqual([join.headers["x-wasmkeep-handoff-name"], join.headers["x-wasmkeep-handoff-path"].includes("ann")], ["e1", true]);
    const page = whole(serve(request("GET /rooms/a/history?after=2.7&limit=9 - - h"), options(yes))!);
    assert.deepEqual([page.status, page.headers["content-type"], page.headers["x-content-type-options"], page.headers["cache-control"]], [200, "application/json", "nosniff", "no-store"]);
    serve(request("POST /rooms/a/publish - - h"), options(yes));
    assert.deepEqual(asked, ["history a 9 2.7", "publish a"]);
    assert.equal(serve(request("GET /x - - h"), options(yes)), undefined);
    for (const [ask, status] of [["GET /rooms/a/history - https://evil.example h", 403], ["GET /rooms/a/join - - h", 426], ["DELETE /rooms/a/join - - h", 405]] as const)
        assert.equal(whole(serve(request(ask), options(yes))!).status, status, ask);
    // The front's scheme, as its proxy says.
    const http = request("GET /rooms/a/history - http://h h");
    assert.equal(whole(serve(http, options(yes))!).status, 200);
    http.headers["x-forwarded-proto"] = "https";
    assert.equal(whole(serve(http, options(yes))!).status, 403);
    assert.equal(asked.length, 3);
});
test("a `who` that says nothing usable opens no room", () => {
    const asked = room(), said: string[] = [], log = console.error;
    console.error = (s: string) => { said.push(s); };
    try {
        const ann = { name: "ann", write: true };
        for (const who of [undefined, null, {}, [], "", "ann", 0, 200, 400, 404, true, { name: "" }, { name: undefined }, { name: 7 }, { write: true }, Promise.resolve(ann), Promise.resolve(401), (async () => ann)()])
            for (const ask of ["GET /rooms/a/join websocket - h", "GET /rooms/a/history - - h", "POST /rooms/a/publish - - h"]) {
                const answer = whole(serve(request(ask), options(() => who as Access))!);
                assert.deepEqual([answer.status, answer.body], [500, ""], ask);
            }
        assert.equal(said.length, 18 * 3);
        assert(said[0].includes("none of 401, 403 and { name }"));
        assert(said[said.length - 1].includes("a Promise"));
        // Only `true` lets it write.
        for (const write of [undefined, 1, "no", Promise.resolve(false)])
            assert.equal(whole(serve(request("POST /rooms/a/publish - - h"), options(() => ({ name: "ann", write }) as Access))!).status, 403);
        assert.deepEqual(asked, []);
    }
    finally { console.error = log; }
});
test("`origins` is a list, also from a front without types", () => {
    const asked = room();
    // `includes` finds a part of a text: the first of these in it.
    for (const origins of ["https://app.example.com", { 0: "https://app.example.com", length: 1 }, new Set(["https://app.example.com"]), null])
        for (const origin of ["https://app.example.co", "https://app.example.com"])
            assert.throws(() => serve(request(`GET /rooms/a/history - ${origin} h`), options(() => ({ name: "ann" }), { origins: origins as unknown as string[] })));
    assert.deepEqual(asked, []);
});
test("a body that breaks off is 400", () => {
    const asked = room(), cut = request("POST /rooms/a/publish - - h");
    cut.bytes = (() => { throw Error("the request body is incomplete"); }) as ActorRequest["bytes"];
    assert.equal(whole(serve(cut, options(() => ({ name: "ann", write: true })))!).status, 400);
    assert.deepEqual(asked, []);
});
test("a page of an allowed site may read every answer, and no other page", () => {
    room();
    const o = options(() => ({ name: "ann", write: true })), site = "https://app.example";
    const cors = (ask: string, who = o) => {
        const { status, headers } = whole(serve(request(ask), who)!);
        return [status, headers["access-control-allow-origin"], headers["access-control-allow-credentials"], headers.vary];
    };
    assert.deepEqual(cors(`GET /rooms/a/history - ${site} h`), [200, site, "true", "origin"]);
    assert.deepEqual(cors(`POST /rooms/a/publish - ${site} h`), [200, site, "true", "origin"]);
    assert.deepEqual(cors(`GET /rooms/a/history - ${site} h`, options(() => 401)), [401, site, "true", "origin"]);
    const { status, headers, body } = whole(serve(request(`OPTIONS /rooms/a/publish - ${site} h`), options(() => { throw Error("asked"); }))!);
    assert.deepEqual([status, body, headers["access-control-allow-origin"], headers["access-control-allow-methods"], headers["access-control-allow-headers"]],
        [204, "", site, "POST", "content-type"]);
    for (const ask of ["GET /rooms/a/history - https://h h", "GET /rooms/a/history - - h", "GET /rooms/a/history - https://evil.example h", "OPTIONS /rooms/a/publish - https://evil.example h"])
        assert.deepEqual(cors(ask).slice(1), [undefined, undefined, "origin"], ask);
    assert.deepEqual(cors("GET /rooms/a/history - - h", { ...o, origins: [] })[3], undefined);
});
test("a publish answers its position, and carries the author that the front knows", () => {
    room();
    const published: string[] = [];
    const o = options(() => ({ name: "ann", write: true }), { message: (text, name, room) => {
        published.push(`${room} ${name} ${text}`);
        return text === "no" ? undefined : JSON.stringify({ by: name, text });
    } });
    const answer = whole(serve(request("POST /rooms/a/publish - - h"), o)!);
    assert.deepEqual([answer.status, answer.body, answer.headers["cache-control"]], [200, '{"e":3,"n":9}', "no-store"]);
    assert.equal(whole(serve(request("POST /rooms/a/publish - - h", '{"id":"k","body":"no"}'), o)!).status, 422);
    assert.deepEqual(published, ["a ann b", "a ann no"]);
    assert.equal(whole(serve(request("POST /rooms/a/publish - - h", JSON.stringify({ id: "k", body: "x".repeat(400000) })), o)!).status, 413);
    // The bound of a text is in bytes.
    for (const [text, status] of [["é".repeat(32768), 200], ["é".repeat(32769), 400]] as const)
        assert.equal(whole(serve(request("POST /rooms/a/publish - - h", JSON.stringify({ id: "k", body: text })), options(() => ({ name: "ann", write: true })))!).status, status);
});
test("a text that the author's name makes too long is refused, and one that the room refuses is no retry", () => {
    room();
    const long = { message: (text: string) => `ann: ${text}` };
    const send = (text: string) => whole(serve(request("POST /rooms/a/publish - - h", JSON.stringify({ id: "k", body: text })), options(() => ({ name: "ann", write: true }), long))!);
    assert.deepEqual([send("x".repeat(65531)).status, send("x".repeat(65532)).status], [200, 413]);
    install(() => ({ status: 400, headers: [], body: enc.encode("invalid") }));
    assert.deepEqual([send("x").status, send("x").headers["retry-after"]], [400, undefined]);
});
test("disconnect asks the pusher of the same room", () => {
    const asked: string[] = [];
    install((address, req) => { asked.push(`${address} ${req.path}`); return { status: 200, headers: [], body: new Writer().u64(2).u64(1).finish() }; });
    assert.deepEqual(disconnect("a", "ann"), { closed: 2, moved: 1 });
    assert.deepEqual(asked, ["pusher/a /wasmkeep-pusher/v1/disconnect"]);
});
test("a room that is away is 503 with a time to retry", () => {
    install(() => ({ status: 503, headers: [], body: enc.encode("no") }));
    for (const ask of ["GET /rooms/a/join websocket - h", "GET /rooms/a/history - - h", "POST /rooms/a/publish - - h"]) {
        const answer = whole(serve(request(ask), options(() => ({ name: "ann", write: true })))!);
        assert.deepEqual([answer.status, answer.headers["retry-after"]], [503, "1"], ask);
    }
});
