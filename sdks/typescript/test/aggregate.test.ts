// The client of a counting tree, against the shared vectors (ADR 0047). Its nodes are the
// Rust SDK's, as `tree.wasm`.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { install as host } from "./host-stub";
import { leafFor, AggregateError, decodeReadReply, decodeListReply, decodeStats, outcome, signedBits, type Total } from "../src/aggregate-state";
import { point, type Map as DirMap } from "../src/directory-state";
import * as aggregate from "../src/aggregate";
import { Reader, Writer, hex, toBytes } from "../src/wire";

const vectors = (name: string) => readFileSync(`../../crates/wasmkeep-sdk/src/aggregate/${name}`, "utf8").split("\n").filter(l => l !== "" && !l.startsWith("#"));
const unhex = (s: string) => Uint8Array.from(s.match(/../g) ?? [], b => parseInt(b, 16));
/** A map of one entry. */
const mapTo = (target: string): DirMap => ({ version: 1n, entries: [{ lo: 0n, hi: undefined, target, version: 1n, meta: new Uint8Array() }] });
/** The bytes that `add` sends. */
function added(amounts: [string, bigint][]): Uint8Array {
    let body = new Uint8Array();
    host((_, req) => { body = new Uint8Array(req.body); return { status: 204, headers: [], body: new Uint8Array() }; });
    new aggregate.Client("tree").add("k", amounts);
    return body;
}

test("shape vectors: the leaf that a route picks", () => {
    let routes = 0;
    for (const line of vectors("shape-vectors.txt")) {
        const p = line.split("|");
        if (p[0] !== "route")
            continue; // How a tree grows is its root's.
        routes++;
        assert.equal(leafFor(point(unhex(p[1])), Number(p[2])), Number(p[3]), line);
    }
    assert(routes > 0);
    assert.throws(() => leafFor(0n, 0));
    assert.throws(() => leafFor(0n, 4097));
    assert.equal(leafFor((1n << 64n) - 1n, 4096), 4095);
});
test("batch vectors: an add frames series and signed amounts as a batch does", () => {
    let seen = 0;
    for (const line of vectors("batch-vectors.txt")) {
        const p = line.split("|");
        if (p[0].startsWith("cut:"))
            continue;
        seen++;
        const r = new Reader(unhex(p[1])), rows: [string, bigint][] = [];
        for (let n = r.u64()!; n > 0n; n--) {
            const series = new TextDecoder().decode(r.bytes()!);
            r.u64(); // The count: an add has none.
            rows.push([series, BigInt.asIntN(64, r.u64()!)]);
        }
        const back = new Reader(added(rows));
        assert.equal(back.u64(), BigInt(rows.length));
        for (const [series, sum] of rows)
            assert.deepEqual([new TextDecoder().decode(back.bytes()!), back.u64()], [series, signedBits(sum)], line);
    }
    assert(seen > 0);
});
test("the client checks its input and its routes", () => {
    const views = new aggregate.Client("tree", { route: { leaves: 8 } });
    for (const amounts of [[], [["", 1n]], [["a\n", 1n]], [["a", 1n << 63n]], [["a", 1 as unknown as bigint]], Array.from({ length: 65 }, () => ["a", 1n] as const)])
        assert.throws(() => views.add("k", amounts as never), e => e instanceof AggregateError && e.kind === "invalid");
    assert.throws(() => new aggregate.Client("Bad Name"));
    assert.throws(() => new aggregate.Client("tree", { flushEveryMs: 100 }));
    assert.throws(() => new aggregate.Client("tree", { leafClass: "sum" }));
    assert.throws(() => views.read(Array.from({ length: 1025 }, () => "a")));
    assert.throws(() => views.list("", undefined, 0));
    // A snapshot that names a leaf of another tree or class is refused before any call.
    let calls = 0, last = "";
    host(address => { calls++; last = address; return { status: 204, headers: [], body: new Uint8Array() }; });
    const map = mapTo("leaf/tree.0");
    new aggregate.Client("tree", { route: { snapshot: map } }).add("k", [["a", 1n]]);
    assert.deepEqual([calls, last], [1, "leaf/tree.0"]);
    for (const target of ["leaf/other.0", "sum/tree.0", "leaf/tree.4096", "leaf/tree.01"]) {
        const bad = mapTo(target);
        assert.throws(() => new aggregate.Client("tree", { route: { snapshot: bad } }).add("k", [["a", 1n]]), e => e instanceof AggregateError && e.kind === "invalid");
    }
    assert.equal(calls, 1);
    // The answers of a callee are mapped to the client's errors.
    for (const [status, kind] of [[400, "invalid"], [403, "forbidden"], [409, "conflict"], [503, "full"], [500, "call"]] as const) {
        host(() => ({ status, headers: [], body: new Uint8Array() }));
        assert.throws(() => views.add("k", [["a", 1n]]), e => e instanceof AggregateError && e.kind === kind);
    }
});

// ---------------------------------------------------------------- the v1 wire

const renderTotal = (t: Total) => `${t.count},${t.sum}`;
/** What this SDK reads from an answer, as wire-vectors.txt writes it; `undefined` for what a
 * node reads. */
function wireDecoded(message: string, body: Uint8Array): string | undefined {
    const [name, arg] = message.split(":");
    switch (name) {
        case "read-reply": return decodeReadReply(body, Number(arg)).map(t => (t ? renderTotal(t) : "-")).join(";");
        case "list-reply": { const p = decodeListReply(body, Number(arg)); return [p.more ? "1" : "0", ...p.entries.map(([s, t]) => `${s},${renderTotal(t)}`)].join(";"); }
        case "stats-reply": { const s = decodeStats(body); return [s.children, s.batchesApplied, s.repeatsSkipped, s.gaps, s.batchesMissed, s.saturations, s.unconfirmed, s.series, s.wanted, s.reached].join(","); }
        case "add": case "setup": case "read": case "list": case "stats": case "batch": case "apply": case "ack": return undefined;
        default: throw new Error(`unknown message ${message}`);
    }
}
/** The bytes that this client sends for a request. */
function wireSent(message: string, want: string): Uint8Array {
    let body = new Uint8Array();
    // The answer cannot be read: only what was sent counts here.
    host((_, req) => { body = new Uint8Array(req.body); return { status: 200, headers: [], body: new Uint8Array() }; });
    const c = new aggregate.Client("tree"), [p, a, l] = want.split(",");
    const send: Record<string, () => void> = {
        add: () => c.add("k", want.split(";").map(x => { const [s, v] = x.split("="); return [s, BigInt(v)] as const; })),
        setup: () => c.setup(Number(want)), read: () => c.read(want.split(";")), list: () => c.list(p, a || undefined, Number(l)), stats: () => c.stats(),
    };
    try {
        send[message]();
    }
    catch (e) {
        assert(e instanceof AggregateError, String(e));
    }
    return body;
}
test("wire vectors: requests as they are sent, answers as they are read", () => {
    const first = new Set<string>();
    let answers = 0;
    for (const line of vectors("wire-vectors.txt")) {
        const [message, body, want] = line.split("|");
        if (["add", "setup", "read", "list", "stats"].includes(message) && !first.has(message)) {
            first.add(message);
            assert.equal(hex(wireSent(message, want)), body, line);
        }
        let got: string | undefined;
        try {
            got = wireDecoded(message, unhex(body));
        }
        catch (e) {
            assert(e instanceof AggregateError && e.kind === "invalid", `${line}: ${e}`);
            got = "invalid";
        }
        if (got === undefined)
            continue;
        answers++;
        assert.equal(got, want, line);
    }
    assert.equal(first.size, 5);
    assert(answers > 10);
});
test("client vectors: errors and the one retry on the next leaf", () => {
    const address = "leaf/tree.0";
    let nexts = 0;
    for (const line of vectors("client-vectors.txt")) {
        const p = line.split("|");
        if (p[0] === "error") {
            // `+<value>`: an `x-wasmkeep-outcome` header, its name in lower
            // then mixed case, alternately.
            const [status, ...values] = p[1].slice(7).split("+");
            const headers = values.map((v, i): [string, string] => [i % 2 === 0 ? "x-wasmkeep-outcome" : "X-WasmKeep-Outcome", v]);
            const result = p[1].startsWith("status:")
                ? { reply: { status: Number(status), body: toBytes("text"), headers } }
                : { error: ({ timeout: `call to ${address} timed out`, "invalid-address": `invalid address ${address}: bad`, reentrant: `call to ${address} would re-enter an actor already in this call chain`, "too-large": `call to ${address}: body too large` } as Record<string, string>)[p[1].slice(5)] ?? `call to ${address} failed: ${p[1].slice(5).replace(/^failed:/, "")}` };
            const o = outcome(address, result);
            assert.equal(o.error ? o.error.kind : "ok", p[2], line);
            assert.equal(o.next ? "next" : "-", p[3], line);
        }
        else {
            assert.equal(p[0], "next");
            let route: aggregate.Route;
            if (p[1].startsWith("leaves:"))
                route = { leaves: Number(p[1].slice(7)) };
            else {
                const los = p[1].slice(4).split(";").map(e => { const [lo, leaf] = e.split(":"); return [BigInt("0x" + lo), Number(leaf)] as const; });
                route = { snapshot: { version: 1n, entries: los.map(([lo, leaf], i) => ({ lo, hi: los[i + 1]?.[0], target: `leaf/tree.${leaf}`, version: 1n, meta: new Uint8Array() })) } };
            }
            const client = new aggregate.Client("tree", { route }), pt = BigInt("0x" + p[2]);
            const [first, nextPoint] = client.leafAt(pt);
            assert.equal(first, `leaf/tree.${p[3]}`, line);
            assert.equal(client.nextLeaf(pt, first, nextPoint), p[4] === "-" ? undefined : `leaf/tree.${p[4]}`, line);
            nexts++;
        }
    }
    assert(nexts > 0);
});
test("an add the leaf never ran goes to the next leaf once, with the same body", () => {
    const empty = new Uint8Array();
    const run = (route: aggregate.Route, answers: ((address: string) => { status: number; headers: [string, string][] } | "overloaded")[]) => {
        const calls: [string, string][] = [];
        host((address, req) => {
            calls.push([address, hex(req.body)]);
            const a = (answers.shift() ?? (() => ({ status: 204, headers: [] })))(address);
            if (a === "overloaded")
                throw { payload: { tag: "failed", val: "callee overloaded" } };
            return { status: a.status, headers: a.headers, body: empty };
        });
        let error: string | undefined;
        try {
            new aggregate.Client("tree", { route }).add("k", [["a", 1n]]);
        }
        catch (e) {
            error = e instanceof AggregateError ? e.kind : String(e);
        }
        return { calls, error };
    };
    const ok = () => ({ status: 204, headers: [] as [string, string][] });
    const full = () => ({ status: 503, headers: [] as [string, string][] });
    const leaf = leafFor(point("k"), 4), next = (leaf + 1) % 4;
    // Full, then served by the next leaf: the same bytes, no error.
    let r = run({ leaves: 4 }, [full, ok]);
    assert.deepEqual(r.calls.map(c => c[0]), [`leaf/tree.${leaf}`, `leaf/tree.${next}`]);
    assert.equal(r.calls[0][1], r.calls[1][1]);
    assert.equal(r.error, undefined);
    // Overloaded here, or 429 from another node: the same.
    for (const first of [() => "overloaded" as const, () => ({ status: 429, headers: [] as [string, string][] })]) {
        r = run({ leaves: 4 }, [first, ok]);
        assert.equal(r.calls.length, 2);
        assert.equal(r.error, undefined);
    }
    // Refused again: the second answer, and never a third call.
    r = run({ leaves: 4 }, [full, full, ok]);
    assert.deepEqual([r.calls.length, r.error], [2, "full"]);
    // A tree of one leaf has no next leaf; an outcome that may have run is
    // never retried.
    r = run({ leaves: 1 }, [full, ok]);
    assert.deepEqual([r.calls.length, r.error], [1, "full"]);
    for (const first of [() => ({ status: 503, headers: [["x-wasmkeep-outcome", "unknown"]] as [string, string][] }), () => ({ status: 500, headers: [] as [string, string][] }), () => ({ status: 409, headers: [] as [string, string][] })]) {
        r = run({ leaves: 4 }, [first, ok]);
        assert.equal(r.calls.length, 1);
    }
    // A snapshot: the entry at the first one's `hi`.
    const map = mapTo("leaf/tree.0");
    r = run({ snapshot: map }, [full, ok]);
    assert.deepEqual([r.calls.length, r.error], [1, "full"], "one entry: no next leaf");
});
