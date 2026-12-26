// The Rust module's four vector files, read from the Rust directory, then
// the node and client over real SQLite with several actors (ADR 0047).
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { install as host, setSelf } from "./host-stub";
import * as envStub from "./env-stub";
import * as sqlite from "./directory-storage-stub";
import * as alarmStub from "./room-alarms-stub";
import {
    newState, cloneState, merge, seal, add, apply, confirmChildren, acknowledge, flushPlan, nextAlarm, armAt, split, encodeBatch, decodeBatch, encodeApply, decodeApply,
    decodeAck, parseRole, parentOf, accepts, leafFor, makeConfig, AggregateError, MAX_SERIES, decodeAdd, decodeSetup, decodeRead, decodeList, decodeReadReply, decodeListReply,
    outcome, encodeStats, decodeStats, putTotal, signedBits, sortedKeys, SEAL_SIZE, SEALS_PER_ALARM, BATCH_SIZE, OUTBOX_SIZE, sealAll, sendBatches, encodeMeta, decodeMeta, stalled, newProgress,
    seriesOk, text, type Ack, type State, type Total, type Durable,
} from "../src/aggregate-state";
import { create, change, point, type Map as DirMap } from "../src/directory-state";
import { define, alarm as runAlarm } from "../src/aggregate";
import * as aggregate from "../src/aggregate";
import { define as defineDirectory } from "../src/directory";
import { Reader, Writer, hex, toBytes, compareBytes } from "../src/wire";
import type { ActorDefinition, ActorRequest } from "../src/index";

const vectors = (name: string) => readFileSync(`../../crates/wasmkeep-sdk/src/aggregate/${name}`, "utf8").split("\n").filter(l => l !== "" && !l.startsWith("#"));
const nums = (s: string): bigint[] => (s === "-" ? [] : s.split(",").map(n => BigInt(n)));
const unhex = (s: string) => Uint8Array.from(s.match(/../g) ?? [], b => parseInt(b, 16));
const batch = (count: bigint) => encodeBatch(new Map([["total", { count, sum: count }]]));
const config = makeConfig();
const NONE = "18446744073709551615";

test("batch vectors: merge, saturation, byte order, the 128 cut, the bytes", () => {
    const lines = vectors("batch-vectors.txt");
    assert.equal(lines.length, 7);
    for (const line of lines) {
        const p = line.split("|"), s = newState();
        if (p[0].startsWith("cut:"))
            for (let i = 0; i < Number(p[0].slice(4)); i++)
                add(s, [[`s${String(i).padStart(4, "0")}`, 1n]]);
        else
            for (const e of p[0].split(";")) {
                const a = e.split(",");
                let t = s.pending.get(a[0]);
                if (!t)
                    s.pending.set(a[0], t = { count: 0n, sum: 0n });
                merge(t, { count: BigInt(a[1]), sum: BigInt(a[2]) }, s.stats);
            }
        seal(s);
        const body = s.outbox.get(1n)!;
        assert.equal(hex(body), p[1], line.slice(0, 40));
        assert.equal(s.pending.size, Number(p[2]));
        assert.equal(s.stats.saturations, BigInt(p[3]));
        assert.equal(hex(encodeBatch(decodeBatch(body))), hex(body));
    }
    // The cut is the sender's: a decoder still takes the 1,024 series a
    // 0.16.0 node seals, and no more.
    const rows = (n: number) => new Map(Array.from({ length: n }, (_, i) => [`s${String(i).padStart(4, "0")}`, { count: 1n, sum: 1n }] as const));
    assert.equal(SEAL_SIZE, 128);
    // A seal starts after the last name sealed, wraps to the first, and
    // writes its batch in byte order.
    const wrap = newState();
    for (const [k, t] of rows(130))
        wrap.pending.set(k, t);
    wrap.progress.cursor = "s0128";
    seal(wrap);
    assert.deepEqual([...decodeBatch(wrap.outbox.get(1n)!).keys()], [...rows(127).keys(), "s0129"]);
    assert.equal(wrap.progress.cursor, "s0126");
    assert.deepEqual([...wrap.pending.keys()], ["s0127", "s0128"]);
    seal(wrap);
    assert.deepEqual([...decodeBatch(wrap.outbox.get(2n)!).keys()], ["s0127", "s0128"]);
    // The seal orders series by their UTF-8 bytes without encoding them:
    // the basic plane above the surrogates, and the planes above it.
    const names = ["a", "b", "ab", "é", "߿", "ࠀ", "퟿", "", "￿", "\u{10000}", "\u{1f600}", "\u{10ffff}", "z\u{1f600}", "z￿"];
    const byBytes = [...names].sort((x, y) => compareBytes(toBytes(x), toBytes(y)));
    assert.deepEqual(sortedKeys(new Map(names.map(n => [n, 0]))), byBytes);
    assert.equal(decodeBatch(encodeBatch(rows(BATCH_SIZE))).size, BATCH_SIZE);
    assert.throws(() => decodeBatch(encodeBatch(rows(BATCH_SIZE + 1))), AggregateError);
});

test("send vectors: one new batch per call, oldest first, stop at a failure", () => {
    const lines = vectors("send-vectors.txt");
    assert.equal(lines.length, 8);
    for (const line of lines) {
        const p = line.split("|"), [have, durable] = nums(p[1]), fails = Number(p[2]);
        const s = newState(), parent = newState();
        for (const seq of nums(p[0]))
            s.outbox.set(seq, batch(1n));
        parent.children.set("child", { have, durable });
        let n = 0;
        const { calls, failed } = sendBatches(s, batches => (++n === fails ? undefined : apply(parent, "child", batches, true)));
        assert.equal(failed, fails > 0, line);
        assert.equal(calls.map(c => c.join(",")).join(";") || "-", p[3], line);
        assert.equal([...s.outbox.keys()].join(",") || "-", p[4], line);
        assert.equal(parent.children.get("child")!.have, BigInt(p[5]), line);
        assert.equal(parent.stats.gaps, 0n, line);
    }
});

test("apply vectors: skip, apply, gap, the answer", () => {
    const lines = vectors("apply-vectors.txt");
    assert.equal(lines.length, 6);
    for (const line of lines) {
        const p = line.split("|"), initial = nums(p[0]), expected = nums(p[2]), s = newState();
        s.children.set("child", { have: initial[0], durable: initial[1] });
        const ack = apply(s, "child", new Map(nums(p[1]).map(n => [n, batch(1n)])), true);
        assert.deepEqual([ack.have, ack.durable, s.stats.batchesApplied, s.stats.repeatsSkipped, s.stats.gaps, s.stats.batchesMissed], expected, line);
        assert.equal(s.totals.get("total")?.count ?? 0n, s.stats.batchesApplied);
    }
});

test("flush vectors: the durable point, the send, the deletes, the next alarm", () => {
    const lines = vectors("flush-vectors.txt");
    assert.equal(lines.length, 17);
    for (const line of lines) {
        const p = line.split("|"), a = nums(p[0]), s = newState();
        for (let i = 0n; i < a[0]; i++)
            s.pending.set(`s${String(i).padStart(4, "0")}`, { count: 1n, sum: 1n });
        for (let i = 1n; i <= a[1]; i++)
            s.outbox.set(i, batch(1n));
        s.nextSeq = a[1] + 1n;
        s.confirmWait = Number(a[2]);
        s.stats.wanted = a[3];
        s.stats.reached = a[4];
        s.children.set("child", { have: 2n, durable: 1n });
        const parent = a[5] !== 0n, outcome = p[1] as Durable;
        assert.equal(["ready", "uploading", "stopped"].includes(outcome), true);
        const plan = flushPlan(s, parent, outcome, 1000), expected = p[3].split(",");
        assert.equal(Number(plan.seal), Number(expected[0]), line);
        assert.equal(Number(plan.send), Number(expected[1]), line);
        // COMMIT and replication are independent: exec-durable may commit
        // locally and then report uploading.
        const durableSnapshot = cloneState(s);
        let sealedNow = 0;
        if (plan.seal && p[4] === "1")
            sealedNow = sealAll(s);
        const committed = cloneState(s);
        let deleted = 0, next: number | undefined;
        if (outcome === "ready") {
            confirmChildren(s);
            if (plan.send && p[2] !== "failed") {
                const old = s.outbox.size;
                acknowledge(s, { have: a[1] + 1n, durable: BigInt(p[2]) });
                deleted = old - s.outbox.size;
            }
            next = nextAlarm(s, config, 1000, p[2] === "failed", plan.seal, deleted > 0);
        }
        else
            next = plan.retry;
        if (outcome !== "ready" && p[4] === "1" && plan.seal) {
            assert.equal(s.nextSeq, a[1] + 1n + BigInt(sealedNow), line);
            assert.equal(sealedNow, Math.min(Math.ceil(Number(a[0]) / SEAL_SIZE), OUTBOX_SIZE - Number(a[1]), SEALS_PER_ALARM), line);
            assert.equal(s.outbox.has(a[1] + 1n), true);
            assert.equal(plan.send, false);
            // A retry can seal another batch, never rewrite one or reuse its sequence.
            const retry = flushPlan(s, parent, "uploading", 1050);
            assert.equal(retry.send, false);
            if (retry.seal)
                sealAll(s);
            for (const [seq, body] of committed.outbox)
                assert.equal(hex(s.outbox.get(seq)!), hex(body));
            if (committed.pending.size === 0)
                assert.equal(s.nextSeq, committed.nextSeq);
            // Losing the locally committed seal is safe: nothing was sent.
            const restored = cloneState(durableSnapshot);
            sealAll(restored);
            assert.equal(restored.nextSeq, committed.nextSeq);
            assert.deepEqual([...restored.outbox.keys()], [...committed.outbox.keys()]);
            assert.equal(flushPlan(restored, parent, "ready", 1100).send, true);
        }
        assert.equal(deleted, Number(expected[2]), line);
        assert.equal(String(next ?? NONE), expected[3], line);
        assert.equal(Number(plan.stopped), Number(expected[4]));
        assert.equal(s.children.get("child")!.durable, outcome === "ready" ? 2n : 1n);
    }
});

const initialMap = (): DirMap => create("t/sum/tree", `leaf/tree.0`, new Uint8Array()).map;
test("shape vectors: the widest-first cut, names, the fan-in, the route", () => {
    const lines = vectors("shape-vectors.txt");
    assert.equal(lines.length, 28);
    for (const line of lines) {
        const p = line.split("|");
        if (p[0] === "shape") {
            const n = Number(p[1]), cuts: string[] = [];
            let state = create("t/sum/tree", "leaf/tree.0", new Uint8Array());
            while (state.map.entries.length < n) {
                const c = split(config, "tree", state.map);
                assert.equal(c.kind, "split");
                if (c.kind === "split")
                    cuts.push(`${c.lo.toString(16).padStart(16, "0")},${c.at.toString(16).padStart(16, "0")},${c.target}`);
                state = change(state, "t/sum/tree", c);
            }
            assert.equal(cuts.join(";"), p[2]);
            const parents = Array.from({ length: n }, (_, i) => `leaf/tree.${i}>${parentOf(config, "tree", { kind: "leaf", n: i })}`).join(";");
            assert.equal(parents, p[3]);
        }
        else {
            assert.equal(p[0], "route");
            assert.equal(leafFor(point(unhex(p[1])), Number(p[2])), Number(p[3]), line);
        }
    }
});

test("bounds, refusals that change nothing, roles and malformed wire", () => {
    const s = newState();
    for (let i = 0; i < MAX_SERIES; i++)
        s.pending.set(`s${i}`, { count: 1n, sum: 1n });
    const before = cloneState(s);
    assert.throws(() => add(s, [["new", 1n]]), e => e instanceof AggregateError && e.kind === "full");
    assert.deepEqual(s, before);
    assert.throws(() => apply(s, "child", new Map([[1n, batch(1n)]]), false), e => e instanceof AggregateError && e.kind === "full");
    assert.deepEqual(s, before);
    for (let i = 0; i < 4; i++)
        assert.equal(seal(s), true);
    assert.equal(seal(s), false);
    // A node loads only the series an add or an apply touches: `others`
    // counts the rest, and the bound stays exact.
    const part = newState();
    assert.throws(() => add(part, [["new", 1n]], MAX_SERIES), e => e instanceof AggregateError && e.kind === "full");
    assert.deepEqual(part, newState());
    add(part, [["new", 1n], ["new", 2n]], MAX_SERIES - 1);
    add(part, [["new", 1n]], MAX_SERIES - 1);
    assert.deepEqual(part.pending.get("new"), { count: 3n, sum: 4n });
    assert.throws(() => apply(newState(), "child", new Map([[1n, batch(1n)]]), false, MAX_SERIES), e => e instanceof AggregateError && e.kind === "full");
    apply(newState(), "child", new Map([[1n, batch(1n)]]), false, MAX_SERIES - 1);
    // A batch the node holds is skipped without being decoded; one it does
    // not is decoded, and refused if malformed.
    const held = newState();
    apply(held, "child", new Map([[1n, batch(1n)]]), true);
    apply(held, "child", new Map([[1n, new Uint8Array([1])], [2n, batch(1n)]]), true);
    assert.equal(held.totals.get("total")!.count, 2n);
    assert.throws(() => apply(held, "child", new Map([[3n, new Uint8Array([1])]]), true));
    for (const name of ["", "a\n", "a".repeat(129)])
        assert.throws(() => add(newState(), [[name, 1n]]));
    assert.throws(() => add(newState(), [["a", 1n << 63n]]));
    const root = newState();
    apply(root, "child", new Map([[1n, batch(1n)]]), true);
    assert.equal(root.children.get("child")!.durable, 0n);
    confirmChildren(root);
    assert.equal(root.children.get("child")!.durable, 1n);

    for (const caller of ["t/stranger/tree.0", "x/leaf/tree.0", "t/leaf/other.0", "t/leaf/tree.00", "t/leaf/tree.64", "t/sum/tree", "t/sum/tree.m0", "t/leaf/tree.4096", "t/leaf/tree.0/extra"])
        assert.equal(accepts(config, "tree", { kind: "root" }, "t", caller), false, caller);
    assert.equal(accepts(config, "tree", { kind: "root" }, "t", "t/leaf/tree.63"), true);
    assert.equal(accepts(config, "tree", { kind: "root" }, "t", "t/sum/tree.m63"), true);
    assert.equal(accepts(config, "tree", { kind: "middle", j: 1 }, "t", "t/leaf/tree.64"), true);
    assert.equal(accepts(config, "tree", { kind: "middle", j: 1 }, "t", "t/leaf/tree.128"), false);
    assert.equal(parentOf(config, "tree", { kind: "leaf", n: 4095 }), "sum/tree.m63");
    assert.deepEqual(parseRole(config, "sum", "tree.m3"), { tree: "tree", role: { kind: "middle", j: 3 } });
    assert.throws(() => leafFor(0n, 0));
    assert.throws(() => leafFor(0n, 4097));
    assert.equal(leafFor((1n << 64n) - 1n, 4096), 4095);

    const b = batch(1n);
    for (let n = 0; n < b.length; n++)
        assert.throws(() => decodeBatch(b.slice(0, n)));
    // A later version's byte after the batch is ignored (wire-vectors.txt, rule 1).
    assert.deepEqual(decodeBatch(Uint8Array.from([...b, 0])), decodeBatch(b));
    assert.throws(() => decodeBatch(new Writer().u64(2).bytes(toBytes("z")).u64(1).u64(1).bytes(toBytes("a")).u64(1).u64(1).finish()));
    assert.throws(() => decodeAck(new Writer().u64(1).u64(2).finish()));
    assert.throws(() => decodeApply(new Writer().u64(2).u64(1).bytes(b).u64(1).bytes(b).finish()));
    assert.throws(() => decodeApply(encodeApply(new Map([[0n, b]]))));
});

test("the confirm wait doubles to 60 s and a failed send resets it", () => {
    const s = newState();
    s.outbox.set(1n, batch(1n));
    for (const wait of [4000, 8000, 16000, 32000, 60000, 60000])
        assert.equal(nextAlarm(s, config, 10, false, false), 10 + wait);
    assert.equal(nextAlarm(s, config, 10, true, false), 2010);
    assert.equal(s.confirmWait, 0);
    acknowledge(s, { have: 1n, durable: 0n });
    assert.equal(s.outbox.size, 1);
    acknowledge(s, { have: 1n, durable: 1n });
    assert.equal(nextAlarm(s, config, 10, false, false), undefined);
    // An answer that confirms a batch starts the wait over (#728): under
    // steady adds the outbox is never empty, and the wait climbed to 60 s.
    s.outbox.set(2n, batch(1n)).set(3n, batch(1n));
    for (const wait of [4000, 8000, 16000])
        assert.equal(nextAlarm(s, config, 10, false, false), 10 + wait);
    acknowledge(s, { have: 3n, durable: 1n });
    assert.equal(nextAlarm(s, config, 10, false, false), 10 + 32000);
    acknowledge(s, { have: 3n, durable: 2n });
    assert.equal(nextAlarm(s, config, 10, false, false), 10 + 4000);
});

test("a parent that loses applies between two calls of one alarm gets them again", () => {
    // After the first call the parent's node dies and comes back at its
    // durable state; the next call carries the first batch again.
    const child = newState(), durable = newState();
    for (let seq = 1n; seq <= 3n; seq++)
        child.outbox.set(seq, batch(1n));
    let parent = cloneState(durable), call = 0;
    const { calls, failed } = sendBatches(child, batches => {
        if (++call === 2)
            parent = cloneState(durable);
        return apply(parent, "child", batches, true);
    });
    assert.equal(failed, false);
    assert.deepEqual(calls, [[1n], [1n, 2n], [1n, 2n, 3n]]);
    assert.equal(parent.totals.get("total")!.count, 3n);
    assert.equal(parent.stats.gaps, 0n);
});

test("a sender is stalled after five failed sends or ten flushes without a confirmation", () => {
    const s = newState();
    assert.equal(stalled(s, config, 1_000_000), false);
    s.outbox.set(1n, batch(1n));
    s.progress.progressAt = 1_000_000;
    assert.equal(stalled(s, config, 1_000_000 + 19_999), false);
    assert.equal(stalled(s, config, 1_000_000 + 20_000), true);
    s.progress.progressAt = 1_000_000;
    let n = 0;
    for (; n < 5; n++) {
        assert.equal(stalled(s, config, 1_000_001), false);
        sendBatches(s, () => undefined);
    }
    assert.equal(stalled(s, config, 1_000_001), true);
    sendBatches(s, () => ({ have: 1n, durable: 0n }));
    assert.equal(s.progress.failedSends, 0);
    // The progress rides after the stats in the meta row; a row 0.16.0
    // wrote (the stats alone) reads as no progress yet.
    const p = { failedSends: 3, progressAt: 1234, warnedAt: 5678, cursor: "page:\u00e9" };
    assert.deepEqual(decodeMeta(encodeMeta(s.stats, p)), { stats: s.stats, progress: p });
    assert.deepEqual(decodeMeta(encodeStats(s.stats)), { stats: s.stats, progress: newProgress() });
    assert.deepEqual(decodeStats(encodeMeta(s.stats, p)), s.stats);
});

// A durable snapshot includes every write up to the durable point, among
// them the applies a middle just sealed; a rollback discards only later writes.
interface Model { live: State; durable: State; kept: bigint[]; durableKept: bigint[] }
const fresh = (): Model => ({ live: newState(), durable: newState(), kept: [0n, 0n], durableKept: [0n, 0n] });
const makeDurable = (n: Model) => { n.durable = cloneState(n.live); n.durableKept = [...n.kept]; };
function modelAlarm(nodes: Model[], i: number, deliver: boolean, answer: boolean) {
    const parent = [4, 3, 3, 4, undefined][i];
    if (parent !== undefined)
        sealAll(nodes[i].live);
    makeDurable(nodes[i]);
    confirmChildren(nodes[i].live);
    // The node's own sends: a lost answer is a failed call, after the
    // parent applied it; the sender stops there.
    if (parent !== undefined && deliver)
        sendBatches(nodes[i].live, batches => {
            const ack = apply(nodes[parent].live, `child${i}`, batches, parent === 4);
            return answer ? ack : undefined;
        });
}
test("random adds, alarms, lost answers, repeats and rollbacks never overcount", () => {
    for (const rollback of [false, true])
        for (let seed = 1n; seed <= 12n; seed++) {
            let rng = seed;
            const next = () => { rng ^= BigInt.asUintN(64, rng << 13n); rng ^= rng >> 7n; rng = BigInt.asUintN(64, rng ^ (rng << 17n)); return rng; };
            const nodes = Array.from({ length: 5 }, fresh), made = [0n, 0n];
            const saved: [number, number, Map<bigint, Uint8Array>][] = [];
            for (let step = 0; step < 1000; step++) {
                const r = next(), i = Number((r >> 8n) % 5n);
                switch (Number(r % 9n)) {
                    case 0: case 1: case 2: {
                        const leaf = i % 3, series = step % 2;
                        add(nodes[leaf].live, [[`s${series}`, 1n]]);
                        nodes[leaf].kept[series]++;
                        made[series]++;
                        if (r % 11n === 0n)
                            makeDurable(nodes[leaf]);
                        break;
                    }
                    case 3: case 4:
                        modelAlarm(nodes, i, true, r % 3n === 0n);
                        break;
                    case 5:
                        modelAlarm(nodes, i, false, false);
                        if (i < 4 && nodes[i].live.outbox.size > 0)
                            saved.push([i, i === 0 || i === 3 ? 4 : 3, new Map(nodes[i].live.outbox)]);
                        break;
                    case 6:
                        if (rollback) {
                            nodes[i].live = cloneState(nodes[i].durable);
                            nodes[i].kept = [...nodes[i].durableKept];
                        }
                        break;
                    case 7:
                        if (saved.length > 0) {
                            const [child, parent, b] = saved[Number((r >> 16n) % BigInt(saved.length))];
                            apply(nodes[parent].live, `child${child}`, b, parent === 4);
                        }
                        break;
                }
                for (let j = 0; j < 2; j++) {
                    const t = nodes[4].live.totals.get(`s${j}`) ?? { count: 0n, sum: 0n };
                    assert.equal(t.count <= made[j], true, `seed=${seed} step=${step}`);
                    assert.equal(t.sum, t.count);
                }
            }
            for (let round = 0; round < 12; round++)
                for (let i = 0; i < 5; i++)
                    modelAlarm(nodes, i, true, true);
            for (let j = 0; j < 2; j++)
                assert.equal(nodes[4].live.totals.get(`s${j}`)!.count, nodes.slice(0, 3).reduce((n, m) => n + m.kept[j], 0n), `seed=${seed} rollback=${rollback}`);
            assert.equal(nodes.slice(0, 4).every(n => n.live.pending.size === 0 && n.live.outbox.size === 0), true);
            assert.equal(nodes.every(n => n.live.stats.gaps === 0n), true);
        }
});

// ----------------------------------------------------- real nodes, one process

const TENANT = "t";
const classes: Record<string, ActorDefinition> = { leaf: define(), sum: define(), directory: defineDirectory() };
const stack: string[] = [];
const alarmOf = new Map<string, bigint | undefined>();
const started = new Set<string>();
function enter(address: string) {
    const outer = stack.at(-1);
    if (outer !== undefined)
        alarmOf.set(outer, alarmStub.pending);
    stack.push(address);
    const at = alarmOf.get(address);
    if (at === undefined)
        alarmStub.clearAlarm();
    else
        alarmStub.setAlarm(at);
    sqlite.use(address);
    const [class_, name] = [address.slice(0, address.indexOf("/")), address.slice(address.indexOf("/") + 1)];
    setSelf({ tenant: TENANT, class: class_, name });
    if (!started.has(address)) {
        started.add(address);
        classes[class_].init!();
    }
}
function leave() {
    alarmOf.set(stack.pop()!, alarmStub.pending);
    const outer = stack.at(-1);
    if (outer === undefined)
        return;
    const at = alarmOf.get(outer);
    if (at === undefined)
        alarmStub.clearAlarm();
    else
        alarmStub.setAlarm(at);
    sqlite.use(outer);
    setSelf({ tenant: TENANT, class: outer.slice(0, outer.indexOf("/")), name: outer.slice(outer.indexOf("/") + 1) });
}
function within<T>(address: string, f: () => T): T {
    enter(address);
    try { return f(); }
    finally { leave(); }
}
const request = (path: string, body: Uint8Array, caller: string): ActorRequest => ({ method: "POST", path, headers: caller ? { "x-wasmkeep-caller": caller } : {}, bytes: () => body, text: () => "", json: <T>() => ({}) as T });
function deliver(address: string, path: string, body: Uint8Array, caller: string) {
    return within(address, () => {
        const r = classes[address.slice(0, address.indexOf("/"))].fetch!(request(path, body, caller));
        assert(typeof r === "object" && !(r instanceof Uint8Array));
        return { status: r.status ?? 200, headers: [] as [string, string][], body: typeof r.body === "string" ? toBytes(r.body) : (r.body as Uint8Array | undefined) ?? new Uint8Array() };
    });
}
function reset() {
    stack.length = 0;
    alarmOf.clear();
    started.clear();
    sqlite.install(":memory:");
    host((address, req) => deliver(address, req.path, req.body, `${TENANT}/${stack.at(-1) ?? "_front/main"}`));
}
const fire = (address: string) => within(address, () => { alarmStub.clearAlarm(); classes[address.slice(0, address.indexOf("/"))].alarm!(); });
const hasAlarm = (address: string) => (stack.length === 0 && alarmOf.get(address) !== undefined);
/** Runs a node's alarms until it has none (at most `max`). */
function drain(address: string, max = 200) {
    for (let i = 0; i < max && hasAlarm(address); i++)
        fire(address);
    assert.equal(hasAlarm(address), false, `${address} still has an alarm`);
}
const tick = (leaves: string[]) => { for (const l of leaves) if (hasAlarm(l)) fire(l); };
const sql = (address: string, statement: string) => within(address, () => sqlite.query(statement, []).values);

test("three leaves and a root: 1,000 adds, the totals, a replay, a stranger", () => {
    reset();
    const views = new aggregate.Client("tree", { route: { leaves: 3 } });
    views.setup(3);
    drain("sum/tree");
    assert.equal(views.stats().reached, 3n);
    assert.equal(views.stats().wanted, 3n);
    const used = new Set<string>();
    for (let i = 0; i < 1000; i++) {
        views.add(`user${i}`, [["total", 1n], ["page:a", 2n], ["neg", -3n]]);
        used.add(`leaf/tree.${leafFor(point(`user${i}`), 3)}`);
    }
    assert.equal(used.size, 3);
    views.addDurable("payer", [["paid", 250n]]);
    const leaves = ["leaf/tree.0", "leaf/tree.1", "leaf/tree.2"];
    tick(leaves);
    // The first leaf's batch, sent again by hand, is skipped.
    const first = sql("leaf/tree.0", "SELECT seq,body FROM wasmkeep_aggregate_outbox ORDER BY seq").map(([seq, body]) => ({ seq: (seq as { val: bigint }).val, body: (body as { val: Uint8Array }).val }));
    assert.equal(first.length >= 1, true);
    const replay = deliver("sum/tree", "/wasmkeep-aggregate/v1/apply", encodeApply(new Map(first.map(f => [f.seq, f.body]))), `${TENANT}/leaf/tree.0`);
    assert.equal(replay.status, 200);
    drain("sum/tree");
    tick(leaves);
    drain("sum/tree");
    const [total, page, neg, paid, none] = views.read(["total", "page:a", "neg", "paid", "nope"]);
    assert.deepEqual(total, { count: 1000n, sum: 1000n });
    assert.deepEqual(page, { count: 1000n, sum: 2000n });
    assert.deepEqual(neg, { count: 1000n, sum: -3000n });
    assert.deepEqual(paid, { count: 1n, sum: 250n });
    assert.equal(none, undefined);
    const stats = views.stats();
    assert.equal(stats.gaps, 0n);
    assert.equal(stats.repeatsSkipped >= 1n, true);
    assert.equal(stats.children, 3n);
    assert.deepEqual(views.list("page:"), { entries: [["page:a", { count: 1000n, sum: 2000n }]], more: false });
    const page1 = views.list("", undefined, 2);
    assert.equal(page1.entries.length, 2);
    assert.equal(page1.more, true);
    assert.equal(views.list("", page1.entries[1][0], 10).entries[0][0], "paid");
    // Once the parent has confirmed, every leaf's outbox is empty.
    tick(leaves);
    tick(leaves);
    for (const l of leaves)
        assert.deepEqual(sql(l, "SELECT seq FROM wasmkeep_aggregate_outbox"), []);
    // A caller that is not a child of the root is refused.
    for (const caller of [`${TENANT}/leaf/tree.65`, `${TENANT}/leaf/other.0`, `${TENANT}/_front/main`, ""])
        assert.equal(deliver("sum/tree", "/wasmkeep-aggregate/v1/apply", encodeApply(new Map([[1n, batch(1n)]])), caller).status, caller === "" ? 403 : 403);
    // Bad input answers 400 and changes nothing.
    assert.equal(deliver("leaf/tree.0", "/wasmkeep-aggregate/v1/add", new Uint8Array([0]), "t/_front/main").status, 400);
    assert.equal(deliver("leaf/tree.0", "/wasmkeep-aggregate/v1/read", new Uint8Array(), "t/_front/main").status, 400);
    assert.equal(deliver("sum/tree", "/other", new Uint8Array(), "t/_front/main").status, 400);
});

test("growing to 70 leaves puts a middle between leaf 64 and the root", () => {
    reset();
    const views = new aggregate.Client("big", { route: { leaves: 70 } });
    views.setup(70);
    drain("sum/big");
    assert.equal(views.stats().reached, 70n);
    assert.throws(() => views.setup(8), e => e instanceof AggregateError && e.kind === "conflict");
    assert.throws(() => views.setup(0));
    // A leaf of the second group and one of the first.
    let key = 0;
    const want = (n: number) => { while (leafFor(point(`k${key}`), 70) !== n) key++; return `k${key}`; };
    views.add(want(65), [["total", 5n]]);
    views.add(want(3), [["total", 7n]]);
    fire("leaf/big.65");
    fire("leaf/big.3");
    // Leaf 3 reports to the root, leaf 65 to the middle, which has not sent yet.
    assert.deepEqual(views.read(["total"])[0], { count: 1n, sum: 7n });
    // The middle is not told anything: it was sent an apply and has an alarm.
    assert.equal(hasAlarm("sum/big.m1"), true);
    fire("sum/big.m1");
    drain("sum/big");
    assert.deepEqual(views.read(["total"])[0], { count: 2n, sum: 12n });
    // The root's flush confirmed the middle's batch; the middle's next alarm deletes it and rests.
    fire("sum/big.m1");
    assert.equal(hasAlarm("sum/big.m1"), false);
    assert.deepEqual(sql("sum/big.m1", "SELECT seq FROM wasmkeep_aggregate_outbox"), []);
    // The root refuses a leaf of the second group, which reports to the middle.
    assert.equal(deliver("sum/big", "/wasmkeep-aggregate/v1/apply", encodeApply(new Map([[1n, batch(1n)]])), `${TENANT}/leaf/big.65`).status, 403);
});

test("an interrupted seal is sent again with the same bytes, and counted once", () => {
    reset();
    const views = new aggregate.Client("tree", { route: { leaves: 1 } });
    views.setup(1);
    drain("sum/tree");
    views.add("a", [["total", 1n]]);
    views.add("b", [["total", 1n]]);
    const c = makeConfig();
    assert.throws(() => within("leaf/tree.0", () => runAlarm(c, () => { throw new Error("interrupted after the durable seal"); })));
    const sealed = sql("leaf/tree.0", "SELECT seq,hex(body) FROM wasmkeep_aggregate_outbox");
    assert.equal(sealed.length, 1);
    assert.equal(views.read(["total"])[0], undefined);
    fire("leaf/tree.0");
    drain("sum/tree");
    // The same sealed batch, sent once more by an old caller, is skipped.
    assert.deepEqual(views.read(["total"])[0], { count: 2n, sum: 2n });
    const meta = sql("leaf/tree.0", "SELECT next_seq FROM wasmkeep_aggregate_meta");
    assert.equal((meta[0][0] as { val: bigint }).val, 2n);
    assert.equal(views.stats().gaps, 0n);
});

test("steady adds flush every flushEveryMs, not on the confirm wait (#728)", () => {
    const realNow = Date.now;
    let clock = 1_000_000;
    Date.now = () => clock;
    try {
        reset();
        const views = new aggregate.Client("tree", { route: { leaves: 1 } });
        views.setup(1);
        drain("sum/tree");
        const nodes = ["leaf/tree.0", "sum/tree"];
        const due = () => { for (const n of nodes) while (hasAlarm(n) && alarmOf.get(n)! <= BigInt(clock)) fire(n); };
        const start = clock;
        let adds = 0n;
        // An alarm due at T runs before an add arriving at T.
        for (; clock < start + 60_000; clock += 100) {
            due();
            if ((clock - start) % 500 === 0) {
                views.add(`k${adds}`, [["total", 1n]]);
                adds++;
            }
        }
        const applied = views.stats().batchesApplied;
        assert.equal(applied >= 25n, true, `${applied} batches applied at the root in 60 s`);
        // Adds stop: the last batch is confirmed after a flush and one
        // confirm wait from its start (4 s), not one climbed to 60 s.
        const stop = clock, left = () => sql("leaf/tree.0", "SELECT seq FROM wasmkeep_aggregate_outbox UNION ALL SELECT series FROM wasmkeep_aggregate_pending").length;
        for (; left() > 0 && clock < stop + 120_000; clock += 100)
            due();
        assert.equal(clock - stop <= 6_000, true, `the leaf's last batch was confirmed ${clock - stop} ms after the last add`);
        // The rest arrives, and the confirm wait still backs off.
        for (let i = 0; i < 400 && nodes.some(hasAlarm); i++) {
            clock = Math.max(clock, ...nodes.filter(hasAlarm).map(n => Number(alarmOf.get(n)!)));
            due();
        }
        assert.equal(nodes.some(hasAlarm), false);
        assert.deepEqual(views.read(["total"])[0], { count: adds, sum: adds });
        assert.equal(views.stats().gaps, 0n);
        assert.deepEqual(sql("leaf/tree.0", "SELECT series FROM wasmkeep_aggregate_pending"), []);
        assert.deepEqual(sql("leaf/tree.0", "SELECT seq FROM wasmkeep_aggregate_outbox"), []);
    }
    finally {
        Date.now = realNow;
    }
});

test("every series ships under steady adds to more series than a cycle moves (ADR 0047, section 9)", () => {
    // The page views' shape: each add is `total` and one of 1,000 pages;
    // `total` sorts after every `page:` name. A seal that always took the
    // first names in byte order sealed the same pages every cycle, and
    // `total` reached the root only after the adds stopped.
    const realNow = Date.now;
    let clock = 1_000_000;
    Date.now = () => clock;
    try {
        reset();
        const views = new aggregate.Client("tree", { route: { leaves: 1 } });
        views.setup(1);
        drain("sum/tree");
        const nodes = ["leaf/tree.0", "sum/tree"];
        const due = () => { for (const n of nodes) while (hasAlarm(n) && alarmOf.get(n)! <= BigInt(clock)) fire(n); };
        const start = clock;
        let adds = 0, at20 = 0;
        for (; clock < start + 30_000; clock += 100) {
            due();
            for (let i = 0; i < 10; i++, adds++)
                views.add(`k${adds}`, [["total", 1n], [`page:${String(adds % 1000).padStart(4, "0")}`, 1n]]);
            if (clock - start === 20_000)
                at20 = adds;
        }
        // Under load, `total` has reached the root, and not long ago.
        const total = Number(views.read(["total"])[0]?.count ?? 0n);
        assert.equal(total >= at20, true, `the root's total is ${total} 10 s after ${at20} adds`);
        // After the stop every series is there within 10 s.
        const stop = clock;
        for (; Number(views.read(["total"])[0]?.count ?? 0n) < adds && clock < stop + 60_000; clock += 100)
            due();
        assert.equal(clock - stop <= 10_000, true, `the total reached the root ${clock - stop} ms after the stop`);
        const pages = views.list("page:", undefined, 1000).entries;
        assert.equal(pages.length, 1000);
        assert.equal(pages.reduce((n, [, t]) => n + t.count, 0n), BigInt(adds));
    }
    finally {
        Date.now = realNow;
    }
});

test("an add pulls a later alarm in and never pushes an earlier one out", () => {
    assert.equal(armAt(undefined, 10, config), 2010);
    assert.equal(armAt(null, 10, config), 2010);
    assert.equal(armAt(60_000n, 10, config), 2010);
    assert.equal(armAt(2010n, 10, config), undefined);
    assert.equal(armAt(500n, 10, config), undefined);
});

test("the client checks its input and its routes", () => {
    reset();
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
    const map = initialMap();
    new aggregate.Client("tree", { route: { snapshot: map } }).add("k", [["a", 1n]]);
    assert.deepEqual([calls, last], [1, "leaf/tree.0"]);
    for (const target of ["leaf/other.0", "sum/tree.0", "leaf/tree.4096", "leaf/tree.01"]) {
        const bad = create("t/sum/tree", target, new Uint8Array()).map;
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
const renderRows = (rows: Map<string, Total>) => [...rows].map(([s, t]) => `${s},${renderTotal(t)}`).join(";");
/** What this SDK's decoder of `message` reads from `body`, as wire-vectors.txt writes it. */
function wireDecoded(message: string, body: Uint8Array): string {
    const [name, arg] = message.split(":");
    switch (name) {
        case "add": return decodeAdd(body).map(([s, v]) => `${s}=${v}`).join(";");
        case "setup": return decodeSetup(body).toString();
        case "read": return decodeRead(body).join(";");
        case "list": return decodeList(body).join(",");
        case "stats": return "ok";
        case "batch": return renderRows(decodeBatch(body));
        case "apply": return [...decodeApply(body)].map(([seq, b]) => `${seq}:${renderRows(decodeBatch(b))}`).join(";");
        case "ack": { const a = decodeAck(body); return `${a.have},${a.durable}`; }
        case "read-reply": return decodeReadReply(body, Number(arg)).map(t => (t ? renderTotal(t) : "-")).join(";");
        case "list-reply": { const p = decodeListReply(body, Number(arg)); return [p.more ? "1" : "0", ...p.entries.map(([s, t]) => `${s},${renderTotal(t)}`)].join(";"); }
        case "stats-reply": { const s = decodeStats(body); return [s.children, s.batchesApplied, s.repeatsSkipped, s.gaps, s.batchesMissed, s.saturations, s.unconfirmed, s.series, s.wanted, s.reached].join(","); }
        default: throw new Error(`unknown message ${message}`);
    }
}
/** The bytes this SDK writes for each message's first line. */
function wireEncoded(message: string, decoded: string): Uint8Array {
    const total = (s: string): Total => { const [c, v] = s.split(","); return { count: BigInt(c), sum: BigInt(v) }; };
    const rows = (s: string) => new Map(s.split(";").map(r => { const i = r.indexOf(","); return [r.slice(0, i), total(r.slice(i + 1))] as const; }));
    const w = new Writer();
    switch (message.split(":")[0]) {
        case "add": { const a = decoded.split(";").map(x => x.split("=")); w.u64(a.length); for (const [s, v] of a) w.bytes(toBytes(s)).u64(signedBits(BigInt(v))); break; }
        case "setup": w.u64(BigInt(decoded)); break;
        case "read": { const n = decoded.split(";"); w.u64(n.length); for (const s of n) w.bytes(toBytes(s)); break; }
        case "list": { const [p, a, l] = decoded.split(","); w.bytes(toBytes(p)).bytes(toBytes(a)).u64(BigInt(l)); break; }
        case "stats": break;
        case "batch": return encodeBatch(rows(decoded));
        case "apply": return encodeApply(new Map(decoded.split(";").map(b => { const i = b.indexOf(":"); return [BigInt(b.slice(0, i)), encodeBatch(rows(b.slice(i + 1)))] as const; })));
        case "ack": { const [h, d] = decoded.split(","); w.u64(BigInt(h)).u64(BigInt(d)); break; }
        case "read-reply": for (const t of decoded.split(";")) { if (t === "-") w.u64(0); else { w.u64(1); putTotal(w, total(t)); } } break;
        case "list-reply": { const [more, ...rs] = decoded.split(";"); w.u64(BigInt(more)).u64(rs.length); for (const r of rs) { const i = r.indexOf(","); w.bytes(toBytes(r.slice(0, i))); putTotal(w, total(r.slice(i + 1))); } break; }
        case "stats-reply": { const v = decoded.split(",").map(BigInt); return encodeStats({ children: v[0], batchesApplied: v[1], repeatsSkipped: v[2], gaps: v[3], batchesMissed: v[4], saturations: v[5], unconfirmed: v[6], series: v[7], wanted: v[8], reached: v[9] }); }
        default: throw new Error(`unknown message ${message}`);
    }
    return w.finish();
}
test("wire vectors: the v1 bytes, trailing bytes ignored, short bodies refused", () => {
    const first = new Set<string>();
    const lines = vectors("wire-vectors.txt");
    assert(lines.length > 40);
    for (const line of lines) {
        const [message, body, want] = line.split("|");
        let got: string;
        try {
            got = wireDecoded(message, unhex(body));
        }
        catch (e) {
            assert(e instanceof AggregateError && e.kind === "invalid", `${line}: ${e}`);
            got = "invalid";
        }
        assert.equal(got, want, line);
        const name = message.split(":")[0];
        if (!first.has(name)) {
            first.add(name);
            assert.equal(hex(wireEncoded(message, want)), body, line);
        }
    }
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
    const map = initialMap();
    r = run({ snapshot: map }, [full, ok]);
    assert.deepEqual([r.calls.length, r.error], [1, "full"], "one entry: no next leaf");
});

/** `decodeRead` as it was before #734: a decoder and `seriesOk` per name. */
function decodeReadPerName(body: Uint8Array): string[] {
    const r = new Reader(body), n = r.u64();
    if (n === undefined || n > 1024n)
        throw new AggregateError("invalid");
    const names: string[] = [];
    for (let i = 0n; i < n; i++) {
        const name = text(r);
        if (!seriesOk(name))
            throw new AggregateError("invalid");
        names.push(name);
    }
    return names;
}
test("a read's names decode in one pass as they did one by one (#734)", () => {
    const body = (names: Uint8Array[], extra: number[] = []) => {
        const w = new Writer().u64(names.length);
        for (const b of names)
            w.bytes(b);
        return Uint8Array.from([...w.finish(), ...extra]);
    };
    const s = (v: string) => toBytes(v);
    const long = (i: number) => s(`series/${String(i).padStart(6, "0")}/${"abcdefghij".repeat(10)}`);
    const many = Array.from({ length: 1000 }, (_, i) => long(i));
    const cases: [string, Uint8Array][] = [
        ["none", body([])],
        ["ascii", body([s("total"), s("page:42"), s(" ~")])],
        ["128 bytes", body([s("a".repeat(128))])],
        ["129 bytes", body([s("a".repeat(129))])],
        ["empty", body([s("")])],
        ["non-ASCII", body([s("café"), s("日本"), s("😀"), s("é".repeat(64))])],
        ["128 bytes of non-ASCII", body([s("é".repeat(64))])],
        ["130 bytes of non-ASCII", body([s("é".repeat(65))])],
        ["a byte-order mark kept", body([Uint8Array.from([0xef, 0xbb, 0xbf, 0x61])])],
        ["C0 control", body([s("a"), s("b\x1f")])],
        ["DEL", body([s("a\x7f")])],
        ["C1 control", body([s("a\u0085")])],
        ["NUL", body([Uint8Array.from([0x61, 0x00])])],
        ["invalid UTF-8", body([Uint8Array.from([0x61, 0xff])])],
        ["overlong", body([Uint8Array.from([0xc0, 0xaf])])],
        ["lone surrogate", body([Uint8Array.from([0xed, 0xa0, 0x80])])],
        ["trailing bytes", body([s("total")], [0, 0, 0, 1, 0x41])],
        ["cut in a length", body([s("total")]).slice(0, 15)],
        ["cut in a name", body([s("total")]).slice(0, 16)],
        ["count above the names", Uint8Array.from([...new Writer().u64(2).bytes(s("a")).finish()])],
        ["1,024 names", body(Array.from({ length: 1024 }, () => s("x")))],
        ["1,025 names", Uint8Array.from([...new Writer().u64(1025).finish()])],
        // Over 8 KiB of names, one byte to decode or refuse in the last.
        ["1,000 long names", body(many)],
        ["1,000 long names, the last non-ASCII", body([...many.slice(0, 999), s("série")])],
        ["1,000 long names, the last a control", body([...many.slice(0, 999), s("x\x01")])],
    ];
    for (const [what, b] of cases) {
        let want: string[] | string;
        try {
            want = decodeReadPerName(b);
        }
        catch (e) {
            want = (e as AggregateError).kind;
        }
        let got: string[] | string;
        try {
            got = decodeRead(b);
        }
        catch (e) {
            assert(e instanceof AggregateError, what);
            got = e.kind;
        }
        assert.deepEqual(got, want, what);
    }
    assert.equal(decodeRead(body(many)).length, 1000);
});

test("a leaf that was put back loses none of the adds that come after", () => {
    reset();
    const INCARNATION = "WASMKEEP_HOST_INCARNATION";
    envStub.set(INCARNATION, "aa.0");
    try {
        const views = new aggregate.Client("tree", { route: { leaves: 1 } });
        views.setup(1);
        drain("sum/tree");
        const leaf = "leaf/tree.0";
        const add = () => {
            views.add("u", [["total", 1n]]);
            for (let i = 0; i < 3; i++) {
                tick([leaf]);
                drain("sum/tree");
            }
        };
        const total = () => views.read(["total"])[0]!.count;
        add();
        const restore = within(leaf, () => sqlite.moment());
        for (let i = 0; i < 5; i++)
            add();
        assert.equal(total(), 6n);
        within(leaf, restore);
        envStub.set(INCARNATION, "aa.1");
        for (let i = 0; i < 3; i++)
            add();
        assert.equal(total(), 9n);
        const { gaps, batchesMissed } = views.stats();
        assert.deepEqual([gaps, batchesMissed], [1n, 0n]);
    }
    finally {
        envStub.set(INCARNATION, undefined);
    }
});
