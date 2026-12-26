// A group whose pusher and directory do not have the same list (ADR 0040, amendment of
// 2026-12-26): the cases that both SDKs read, agree-vectors.txt.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Agreeing, plan, relaysFor, type Listed, type Rule } from "../src/room-agree";
import { Scaling, type Child, type Command, type ScaleIO, type ScaleState } from "../src/room-scale";
import type { Change } from "../src/directory-state";

const sixteenth = (s: string) => BigInt(`0x${s}`) << 60n;
const edges = (s: string): Child[] => s.split(" ").filter(s => s !== "-").map(s => {
    const [name, range] = s.split(":"), [lo, hi] = range.split("-");
    return { name: `edge/${name}`, lo: sixteenth(lo), hi: hi ? sixteenth(hi) : undefined };
});
const list = (s: string): Listed => ({ version: BigInt(s.split(" ")[0]), entries: edges(s.slice(s.indexOf(" ") + 1)) });
interface Case {
    name: string;
    state: ScaleState;
    map?: Listed;
    rule: Rule;
    children: Child[];
    end: Child[];
    changes: string;
}
const lines = () => readFileSync("../../crates/wasmkeep-sdk/src/broadcast/agree-vectors.txt", "utf8").trim().split("\n");
const cases = (): Case[] => lines().filter(l => l && !"#@".includes(l[0])).map(line => {
    const [name, own, op, map, rule, children, end, changes] = line.split(" ; ");
    const { version, entries } = list(own);
    const state: ScaleState = { children: entries, version, next: 9 };
    if (op !== "-") {
        const [kind, step, a, b] = op.split(" ");
        state.op = { id: "edge/r.op7", kind: kind as "split" | "merge", step: Number(step), a: edges(a)[0], b: edges(b)[0], expect: version, started: 0 };
    }
    return { name, state, map: map === "none" ? undefined : list(map), rule: rule as Rule, children: edges(children), end: edges(end), changes: changes === "-" ? "" : changes };
});

/** A group in memory. */
class Group implements ScaleIO {
    edges = new Map<string, { lo: bigint; hi?: bigint; drains: boolean; by?: number }>();
    number = 0;
    /** Edges may be there that no list names. */
    unlisted = false;
    private has?: number;
    said: string[] = [];
    calls = 0;
    diesAt = Infinity;
    back = true;
    saved: string;
    directory?: Listed;
    constructor(state: ScaleState, directory?: Listed) {
        this.directory = directory;
        this.saved = this.text(state);
        for (const c of state.children)
            this.edges.set(c.name, { lo: c.lo, hi: c.hi, drains: false });
    }
    private text(s: ScaleState) { return JSON.stringify(s, (_, v) => typeof v === "bigint" ? { big: v.toString() } : v); }
    private call() {
        if (++this.calls > this.diesAt)
            throw Error("dead");
    }
    load(): ScaleState { return JSON.parse(this.saved, (_, v) => v && typeof v === "object" && "big" in v ? BigInt(v.big) : v); }
    save(s: ScaleState) {
        this.call();
        // Whoever is in no list any more is gone by now.
        for (const name of this.edges.keys())
            assert(this.unlisted || s.children.some(c => c.name === name) || this.directory?.entries.some(e => e.name === name), `${name} is left behind`);
        this.saved = this.text(s);
    }
    map() { return this.directory && { version: this.directory.version, entries: this.directory.entries.map(e => ({ ...e })) }; }
    settled() {
        this.call();
        this.back = false;
    }
    execute(c: Command) {
        this.call();
        if (c.kind === "range" || c.kind === "init") {
            const has = this.edges.get(c.child.name)?.by;
            if (has !== undefined && has > this.number) {
                this.has = Math.max(this.has ?? 0, has);
                throw Error("a later range");
            }
            // The same `init` again.
            if (c.kind === "range" || has !== this.number)
                this.edges.set(c.child.name, { lo: c.child.lo, hi: c.child.hi, drains: false, by: this.number });
        }
        else if (c.kind === "drain") {
            const edge = this.edges.get(c.child.name);
            if (edge)
                edge.drains = true;
        }
        else if (c.kind === "end") {
            assert(c.force && this.edges.get(c.child.name)?.drains !== false, c.child.name);
            this.edges.delete(c.child.name);
        }
        else if (c.kind === "create") {
            this.directory ??= { version: 1n, entries: [{ name: c.child.name, lo: 0n, hi: undefined }] };
            this.said.push(`create ${c.child.name.slice(5)}`);
        }
        else if (c.kind === "change")
            this.change(c.change);
    }
    countsFrom(next: number) { this.number = next; }
    later() {
        const has = this.has;
        this.has = undefined;
        return has;
    }
    private change(c: Change) {
        const map = this.directory!;
        assert.equal(c.expect, map.version);
        const i = map.entries.findIndex(e => e.lo === c.lo);
        const nibble = (n: bigint) => (n >> 60n).toString(16);
        if (c.kind === "split") {
            this.said.push(`split ${nibble(c.lo)} ${nibble(c.at)} ${c.target.slice(5)}`);
            const old = map.entries[i];
            assert(c.at > old.lo && (old.hi === undefined || c.at < old.hi));
            map.entries.splice(i, 1, { ...old, hi: c.at }, { name: c.target, lo: c.at, hi: old.hi });
        }
        else {
            this.said.push(`merge ${nibble(c.lo)} ${c.keep}`);
            assert(i > 0);
            const [left, right] = map.entries.slice(i - 1, i + 1);
            map.entries.splice(i - 1, 2, { name: (c.keep === "left" ? left : right).name, lo: left.lo, hi: right.hi });
        }
        map.version++;
    }
}
/** Works until the group agrees, as one instance of the pusher does; false if it died. */
function agrees(g: Group, back: boolean, now: number): boolean {
    const scaling = new Scaling(g, "edge/r", 10), a = new Agreeing(), s = scaling.state();
    if (back)
        a.isBack();
    try {
        for (let i = 0; i < 1000; i++)
            if (!scaling.agree(a, s, now) || !a.pass)
                return true;
    }
    catch (e) {
        assert.equal((e as Error).message, "dead");
        return false;
    }
    throw Error("it never ends");
}
const bare = (cs: Child[]) => cs.map(c => [c.name, c.lo, c.hi]);
function isWhole(g: Group, children: Child[], name: string) {
    assert.deepEqual(bare(g.directory!.entries), bare(children), `${name}: the directory`);
    const s = g.load();
    assert.deepEqual(bare(s.children), bare(children), `${name}: the pusher`);
    assert.equal(s.version, g.directory!.version, name);
    assert.equal(s.op, undefined, name);
    const there = [...g.edges].map(([n, e]) => [n, e.lo, e.hi]).sort();
    assert.deepEqual(there, bare(children).sort(), `${name}: the edges`);
    assert([...g.edges.values()].every(e => !e.drains), name);
}

test("whose list holds, and what becomes of the other", () => {
    assert(cases().length > 10);
    for (const c of cases()) {
        const p = plan(c.state, c.map);
        assert.equal(p.rule, c.rule, c.name);
        assert.deepEqual(bare(p.children), bare(c.children), c.name);
        assert.deepEqual(bare(p.end), bare(c.end), c.name);
        const g = new Group(c.state, c.map);
        assert(agrees(g, true, 1_000_000), c.name);
        isWhole(g, c.children, c.name);
        assert.equal(g.said.join(", "), c.changes, c.name);
        // Past the clock: no name and no number comes again.
        assert(g.load().next >= 1_000_000_000, c.name);
        assert.equal(g.back, false);
    }
});
test("a pass that was cut anywhere is made good by the next instance", () => {
    for (let i = 0; i < cases().length; i++)
        for (let at = 0;; at++) {
            const c = cases()[i], g = new Group(c.state, c.map), name = `${c.name} at ${at}`;
            g.diesAt = at;
            if (agrees(g, true, 1_000_000))
                break;
            g.diesAt = Infinity;
            assert(agrees(g, true, 2_000_000), name);
            // A directory that came forward half way may have the higher version by then.
            isWhole(g, c.rule === "pusher" ? g.directory!.entries : c.children, name);
        }
});
test("a group that agrees costs one look, and an edge that refused gets its range again", () => {
    const c = cases()[0], g = new Group(c.state, c.map);
    assert(agrees(g, false, 1_000_000));
    assert.equal(g.calls, 0);
    g.edges.set("edge/b", { lo: 0n, hi: 1n, drains: false });
    const scaling = new Scaling(g, "edge/r", 10), a = new Agreeing();
    assert.equal(scaling.agree(a, scaling.state(), 1_000_000, ["edge/b"]), true);
    assert.equal(a.pass, undefined);
    isWhole(g, c.children, c.name);
    assert.equal(g.load().next, 9, "nothing new was named");
});
// Works as the pusher's alarm does until there is nothing to do: it looks first, boots if
// there is nothing, and looks again when an edge refuses somebody.
function works(g: Group, clock: number) {
    const scaling = new Scaling(g, "edge/r", 10), a = new Agreeing();
    a.due = true;
    for (let i = 0; i < 100; i++) {
        const s = scaling.state();
        g.number = s.next;
        const told = s.children.filter(c => {
            const edge = g.edges.get(c.name)!;
            return edge.lo !== c.lo || edge.hi !== c.hi;
        }).map(c => c.name);
        if ((a.due || a.pass || (!s.op && told.length)) && scaling.agree(a, s, clock, told))
            continue;
        if (!scaling.begin(s, clock))
            return;
        g.number = s.next;
        try {
            scaling.step(s, clock);
        }
        catch {
            assert(scaling.goesAbove(s, clock));
        }
    }
    throw Error("it never ends");
}
test("an edge with a later number gets its range all the same", () => {
    // Without a word that it ignored one, it would keep a wrong range for good.
    const given = lines().filter(l => l.startsWith("@"));
    assert.equal(given.length, 4);
    for (const line of given) {
        const [name, own, map, next, has, clock] = line.slice(1).split(" ; ");
        const { version, entries } = list(own), directory = map === "none" ? undefined : list(map);
        const g = new Group({ children: entries, version, next: Number(next) }, directory);
        g.unlisted = !directory;
        // Those of the directory; or, of a group that is gone, the first that a new
        // pusher names.
        for (const edge of directory?.entries.map(e => e.name) ?? ["edge/r.e1"])
            g.edges.set(edge, { lo: 0n, hi: 1n, drains: false, by: Number(has) });
        works(g, Number(clock));
        const s = g.load();
        assert(s.children.length, name);
        isWhole(g, s.children, name);
        assert(s.next > Number(has), name);
    }
});
test("the relays follow the list", () => {
    const many = (n: number): Child[] => Array.from({ length: n }, (_, i) => ({ name: `edge/e${i}`, lo: BigInt(i) << 58n, hi: i + 1 < n ? BigInt(i + 1) << 58n : undefined }));
    for (const [own, found] of [[1, 40], [40, 3]]) {
        const relays = relaysFor(many(own).map(c => c.name), [], "relay/r", { next: 5 });
        const g = new Group({ children: many(own), relays, version: 1n, next: 9 }, { version: 50n, entries: many(found) });
        assert(agrees(g, true, 1_000_000));
        isWhole(g, many(found), `${own} edges, ${found} in the directory`);
        const now = g.load().relays!;
        assert.equal(now.length, found > 16 ? 3 : 0);
        assert(now.every(r => r.edges.length <= 16));
        assert.equal(now.flatMap(r => r.edges).length, found > 16 ? 40 : 0);
    }
});
test("when it looks", () => {
    const s: ScaleState = { children: edges("a:0-"), version: 1n, next: 9, split: 100_000 };
    const minute = (n: number) => n * 60_000;
    // The first round of an instance: in one minute of ten, or if the room was empty.
    const first = (now: number, empty: boolean, told = false) => new Agreeing().isDue(s, now, empty, told);
    assert(first(minute(20), false) && !first(minute(21), false) && first(minute(21), true));
    const a = new Agreeing();
    assert(!a.isDue(s, minute(21), false, false));
    assert(!a.isDue(s, minute(30), true, false));
    assert(a.isDue(s, minute(31), false, false), "ten minutes on");
    assert(!a.isDue(s, minute(31) + 29_000, false, true), "just looked");
    assert(a.isDue(s, minute(31) + 30_000, false, true), "an edge refused somebody");
    // Just after a split the old edge refuses who was looked up before.
    assert(!first(104_999, false, true) && first(105_000, false, true));
    a.due = true;
    assert(a.isDue(s, minute(31) + 31_000, false, false));
});
