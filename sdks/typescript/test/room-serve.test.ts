import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { install } from "./host-stub";
import { serve, type Access, type ServeOptions } from "../src/room-serve";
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
    return { method, path, headers, authority: authority === "-" ? undefined : authority,
        text: ((limit: number = Infinity) => enc.encode(body).length > limit ? undefined : body) as ActorRequest["text"], bytes: (() => enc.encode(body)) as ActorRequest["bytes"], json: () => JSON.parse(body) };
}
const whole = (r: ActorResponse) => r as { status: number; headers: Record<string, string>; body: string };
const options = (who: ServeOptions["who"], more: Partial<ServeOptions> = {}): ServeOptions => ({ path: "/rooms/", origins: ["https://app.example"], who, ...more });
test("what a front makes of a request to a room, shared with Rust", () => {
    const lines = readFileSync("../../crates/wasmkeep-sdk/src/broadcast/serve-vectors.txt", "utf8").split("\n").filter(l => l && !l.startsWith("#"));
    assert.equal(lines.length, 59);
    for (const line of lines) {
        const asked = room();
        if (line.startsWith("body|")) {
            const want = line.slice(line.lastIndexOf("|") + 1);
            let sent = "";
            const answer = whole(serve(request("POST /rooms/a/publish - - h", line.slice(5, line.lastIndexOf("|"))),
                options(() => ({ name: "ann", write: true }), { message: text => { sent = text; return text; } }))!);
            assert.equal(answer.status === 200 ? want.slice(want.indexOf(" ") + 1) : String(answer.status), answer.status === 200 ? sent : want, line);
            continue;
        }
        const [, ask, who, want] = line.split("|"), [may, name] = who.split(":");
        const access: Access = name ? { name, write: may === "write" } : Number(may) as 401;
        const answer = serve(request(ask), options(() => { assert(who !== "-", line); return access; }));
        let got: string;
        if (answer === undefined) got = "none";
        else if (asked.length) got = asked[0] + (asked[0].startsWith("publish") ? ` ${name}` : "");
        else {
            const { status, headers } = whole(answer), path = headers?.["x-wasmkeep-handoff-path"];
            const q = path && new URL(path, "http://x").searchParams;
            got = q ? `join ${decodeURIComponent(/rooms\/([^/]+)/.exec(ask)![1])} ${q.get("c")}${q.has("e") ? ` ${q.get("e")}.${q.get("n")}` : ""}` : String(status);
        }
        assert.equal(got, want, line);
    }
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
        assert.equal(whole(serve(request("POST /rooms/a/publish - - h", JSON.stringify({ id: "k", body: text })), o)!).status, status);
});
test("a room that is away is 503 with a time to retry", () => {
    install(() => ({ status: 503, headers: [], body: enc.encode("no") }));
    for (const ask of ["GET /rooms/a/join websocket - h", "GET /rooms/a/history - - h", "POST /rooms/a/publish - - h"]) {
        const answer = whole(serve(request(ask), options(() => ({ name: "ann", write: true })))!);
        assert.deepEqual([answer.status, answer.headers["retry-after"]], [503, "1"], ask);
    }
});
