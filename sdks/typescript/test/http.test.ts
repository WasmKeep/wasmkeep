// src/http.ts over test/http-stub.ts: a string body is encoded to UTF-8
// once (#530: on QuickJS each encoding is interpreted and costs the
// event's CPU budget), and bytes are sent as they are.
import { test } from "node:test";
import assert from "node:assert/strict";
import { fetch, fetchAll } from "../src/http";
import { refuseNext, reset, sent } from "./http-stub";

/** Calls `f`, counting the `TextEncoder.encode` calls given `text`. */
function encodingsOf(text: string, f: () => void): number {
    const encode = TextEncoder.prototype.encode;
    let n = 0;
    TextEncoder.prototype.encode = function (this: TextEncoder, s?: string) {
        if (s === text) n += 1;
        return encode.call(this, s);
    };
    try { f(); } finally { TextEncoder.prototype.encode = encode; }
    return n;
}

const joined = (chunks: Uint8Array[]) => Uint8Array.from(chunks.flatMap((c) => [...c]));
const header = (i: number, name: string) => {
    const h = sent[i].headers.find(([k]) => k === name);
    return h && new TextDecoder().decode(h[1]);
};

test("a string body is encoded once, its length and bytes from that", () => {
    reset();
    const text = "é漢😀".repeat(5_000); // more than one 4 KiB write
    const n = encodingsOf(text, () => assert.equal(fetch("http://x.test/", { method: "POST", body: text }).status, 200));
    assert.equal(n, 1);
    const want = new TextEncoder().encode(text);
    assert.deepEqual(joined(sent[0].chunks), want);
    assert.equal(header(0, "content-length"), String(want.length));
    assert(sent[0].finished);
});

test("a batch encodes each string body once, a refused request too when retried", () => {
    reset();
    refuseNext(1);
    const text = "x".repeat(50_000);
    const n = encodingsOf(text, () => {
        const got = fetchAll([{ url: "http://x.test/a", method: "POST", body: text }, { url: "http://x.test/b" }]);
        assert.deepEqual(got.map((r) => r.ok), [true, true]);
    });
    assert.equal(n, 1);
    const posted = sent.findIndex((s) => s.chunks.length > 0);
    assert.equal(joined(sent[posted].chunks).length, 50_000);
    assert.equal(header(posted, "content-length"), "50000");
});

test("a bytes body is sent as it is, an empty or missing one not at all", () => {
    reset();
    const bytes = Uint8Array.from({ length: 10_000 }, (_, i) => i & 255);
    fetchAll([
        { url: "http://x.test/bytes", method: "PUT", body: bytes },
        { url: "http://x.test/empty", method: "POST", body: "" },
        { url: "http://x.test/none" },
    ]);
    assert.equal(sent[0].chunks[0].buffer, bytes.buffer);
    assert.deepEqual(joined(sent[0].chunks), bytes);
    assert.equal(header(0, "content-length"), "10000");
    for (const i of [1, 2]) {
        assert.equal(sent[i].chunks.length, 0);
        assert.equal(header(i, "content-length"), undefined);
        assert(sent[i].finished);
    }
});
