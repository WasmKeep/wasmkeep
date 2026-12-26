import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { install as host } from "./host-stub";
import { Client, DirectoryError, point } from "../src/directory";
import { Writer, hex, toBytes } from "../src/wire";
test("shared point vectors", () => {
    const text = readFileSync("../../crates/wasmkeep-sdk/src/directory/point-vectors.txt", "utf8");
    for (const line of text.trimEnd().split("\n")) {
        const [hex, expected] = line.split(" ");
        assert.equal(point(Uint8Array.from(hex.match(/../g) ?? [], b => parseInt(b, 16))), BigInt("0x" + expected));
    }
});
const HALF = 1n << 63n;
const entry = (w: Writer, lo: bigint, hi: bigint, target: string, version: bigint) => w.u64(lo).u64(hi ? 1 : 0).u64(hi).bytes(toBytes(target)).u64(version).bytes(new Uint8Array([7]));
test("the client sends each request and reads its answer", () => {
    const map = () => entry(entry(new Writer().u64(2).u64(2), 0n, HALF, "edge/a", 2n), HALF, 0n, "edge/b", 2n).finish();
    let sent = "";
    let answer: { status: number; body: Uint8Array } = { status: 200, body: new Uint8Array() };
    host((address, r) => {
        assert.equal(address, "directory/map");
        sent = `${r.path.split("/").at(-1)} ${hex(r.body)}`;
        return { ...answer, headers: [] };
    });
    const c = new Client("directory/map"), asks = <T>(f: () => T, op: string, body: Writer): T => { const v = f(); assert.equal(sent, `${op} ${hex(body.finish())}`); return v; };
    answer = { status: 200, body: map() };
    const meta = new Uint8Array([7]), read = asks(() => c.entries(), "entries", new Writer());
    assert.deepEqual(read, { version: 2n, entries: [{ lo: 0n, hi: HALF, target: "edge/a", version: 2n, meta }, { lo: HALF, hi: undefined, target: "edge/b", version: 2n, meta }] });
    asks(() => c.create("edge/a", meta), "create", new Writer().bytes(toBytes("edge/a")).bytes(meta));
    asks(() => c.change({ kind: "split", lo: 0n, at: HALF, target: "edge/b", meta, expect: 1n, op: "s" }), "split", new Writer().u64(0).u64(HALF).bytes(toBytes("edge/b")).bytes(meta).u64(1).bytes(toBytes("s")));
    asks(() => c.change({ kind: "merge", lo: HALF, keep: "right", expect: 2n, op: "m" }), "merge", new Writer().u64(HALF).u64(1).u64(2).bytes(toBytes("m")));
    answer = { status: 200, body: entry(new Writer().u64(2), HALF, 0n, "edge/b", 2n).finish() };
    assert.deepEqual(asks(() => c.lookup(HALF + 1n), "lookup", new Writer().u64(HALF + 1n)), { entry: read.entries[1], version: 2n });
    asks(() => c.transfer("t/app/o"), "transfer", new Writer().bytes(toBytes("t/app/o")));
    asks(() => c.delete(3n), "delete", new Writer().u64(3));
    // A 409 has the version that the map has; any other refusal its words.
    answer = { status: 409, body: new Writer().u64(9).finish() };
    assert.throws(() => c.delete(3n), e => e instanceof DirectoryError && e.status === 409 && e.version === 9n);
    answer = { status: 403, body: toBytes("not the owner") };
    assert.throws(() => c.entries(), e => e instanceof DirectoryError && e.status === 403 && e.detail === "not the owner");
    // Nothing that is no target is sent.
    sent = "";
    for (const bad of ["edge", "/a", "edge/", "edge/a\n", "edge/" + "x".repeat(1024)])
        assert.throws(() => c.create(bad), DirectoryError);
    assert.throws(() => c.create("edge/a", new Uint8Array(1025)), DirectoryError);
    assert.equal(sent, "");
    // A map that does not cover everything once is refused.
    for (const body of [new Writer().u64(1).u64(0), entry(new Writer().u64(2).u64(1), 0n, HALF, "edge/a", 2n), entry(new Writer().u64(2).u64(1), 1n, 0n, "edge/a", 2n), entry(new Writer().u64(1).u64(1), 0n, 0n, "edge/a", 2n)]) {
        answer = { status: 200, body: body.finish() };
        assert.throws(() => c.entries(), DirectoryError);
    }
});
