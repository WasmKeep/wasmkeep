/** A group whose parts no longer agree (ADR 0040, amendment of 2026-12-26): the
 * pusher, the directory or an edge was put back or deleted by itself, or the whole app
 * from a backup, which copies each actor at its own moment. Clients follow the directory;
 * an edge refuses who is outside its own range, and gets no message if the pusher does not
 * list it. Nothing here is stored but the outcome, so a pass that was cut starts again.
 * The Rust SDK's `scaling::agree` is this one's counterpart, with the same cases
 * (`agree-vectors.txt`). */
import type { Child, Command, Relay, ScaleState } from "./room-scale";
import type { Change } from "./directory-state";

/** The directory's map: its ranges, in order. */
export interface Listed {
    version: bigint;
    entries: Child[];
}
/** Whose list the group goes by. `directory`: it made changes that the pusher does not
 * know. `pusher`: the directory lacks changes, or is gone; it is brought forward, so that
 * no client loses its connection. */
export type Rule = "same" | "directory" | "pusher";
export interface Plan {
    rule: Rule;
    children: Child[];
    /** Edges that only the pusher knew. */
    end: Child[];
}
const bare = (c: Child): Child => ({ name: c.name, lo: c.lo, hi: c.hi });
const byRange = (a: Child, b: Child) => a.lo < b.lo ? -1 : a.lo > b.lo ? 1 : 0;

/** The pusher's list without the change that is under way. A split that the directory
 * did not take is given up: nobody was sent to its new edge. A merge is carried on: the
 * edge that it empties has no client. */
function settled(s: ScaleState): { own: Child[]; end: Child[] } {
    let own = s.children.map(bare);
    const end: Child[] = [];
    const o = s.op;
    if (o?.kind === "boot")
        own = [bare(o.a)];
    else if (o?.kind === "split" && o.step < 2) {
        own = own.filter(c => c.name !== o.b.name);
        end.push(bare(o.b));
    }
    else if (o?.kind === "split")
        own = own.map(c => c.name === o.a.name ? { ...c, hi: o.b.lo } : c);
    else if (o) {
        const { a, b } = o;
        const lo = a.lo < b.lo ? a.lo : b.lo;
        const hi = a.hi === undefined || b.hi === undefined ? undefined : a.hi > b.hi ? a.hi : b.hi;
        own = own.filter(c => c.name !== a.name).map(c => c.name === b.name ? { ...c, lo, hi } : c);
        end.push(bare(a));
    }
    return { own: own.sort(byRange), end };
}
const equal = (a: Child[], b: Child[]) => a.length === b.length && a.every((c, i) => c.name === b[i].name && c.lo === b[i].lo && c.hi === b[i].hi);

export function plan(s: ScaleState, map: Listed | undefined): Plan {
    const { own, end } = settled(s);
    if (!map)
        return { rule: "pusher", children: own, end };
    const rule = equal(map.entries, own) ? "same" : !own.length || map.version >= s.version ? "directory" : "pusher";
    if (rule !== "directory")
        return { rule, children: own, end };
    const names = new Set(map.entries.map(e => e.name));
    if (names.size !== map.entries.length)
        throw Error("the directory names an edge twice");
    const gone = new Map([...own, ...end].filter(c => !names.has(c.name)).map(c => [c.name, c]));
    return { rule, children: map.entries.map(bare), end: [...gone.values()] };
}

/** The next change that brings the directory's `map` nearer to `children`, which cover the
 * same space; undefined once it has them. First what is one too many goes, then what is
 * missing comes: so no edge is named twice. */
export function forward(map: Listed, children: Child[], op: string): Change | undefined {
    const { version: expect, entries } = map;
    const of = (point: bigint) => children.filter(c => c.lo <= point).at(-1)!;
    const right = (e: Child) => of(e.lo).name === e.name;
    const starts = (lo: bigint) => children.some(c => c.lo === lo);
    const i = entries.findIndex((e, i) => i > 0 && !starts(e.lo));
    if (i > 0)
        return { kind: "merge", lo: entries[i].lo, keep: right(entries[i]) && !right(entries[i - 1]) ? "right" : "left", expect, op };
    const split = (lo: bigint, at: bigint, target: string): Change => ({ kind: "split", lo, at, target, meta: new Uint8Array(), expect, op });
    const missing = children.find(c => !entries.some(e => e.lo === c.lo));
    if (missing)
        return split(entries.filter(e => e.lo < missing.lo).at(-1)!.lo, missing.lo, missing.name);
    // The same ranges. One that has another edge gets the right one for its upper half,
    // and the lower half joins that: the cut is where no range of `children` starts.
    const wrong = entries.find(e => !right(e));
    return wrong && split(wrong.lo, wrong.lo + ((wrong.hi ?? 1n << 64n) - wrong.lo) / 2n, of(wrong.lo).name);
}

/** The relays for the edges `names`: those of `old` that still have one, and new ones of at
 * most 16, whose numbers `s.next` gives. None up to 12 edges; from 13 to 16 only if there
 * were some. */
export function relaysFor(names: string[], old: Relay[], prefix: string, s: { next: number }): Relay[] {
    if (names.length <= 12)
        return [];
    const wanted = new Set(names);
    const relays = old.map(r => ({ ...r, edges: r.edges.filter(n => wanted.has(n)) })).filter(r => r.edges.length);
    if (names.length <= 16 && !old.length)
        return [];
    const have = new Set(relays.flatMap(r => r.edges));
    for (const name of names) {
        if (have.has(name))
            continue;
        let r = [...relays].sort((a, b) => a.edges.length - b.edges.length)[0];
        if (!r || r.edges.length === 16) {
            r = { name: `${prefix}.r${s.next++}`, edges: [] };
            relays.push(r);
        }
        r.edges.push(name);
    }
    return relays;
}

export interface Pass {
    plan: Plan;
    relays: Relay[];
    next: number;
    version: bigint;
    /** The relays that are new, the edges' ranges, then the edges to end. */
    commands: Command[];
    done: number;
    /** Both lists were the same: only edges that refused somebody get their range again. */
    again: boolean;
}
/** Calls to edges in one event: a publish waits behind them. */
export const AT_ONCE = 8;
/** An idle room with clients has a round each minute, often by a new instance. */
const EVERY = 600_000;
/** Clients that come just after a split are sent to the old edge for a moment. */
const AFTER_CHANGE = 5_000;
const AFTER_LOOK = 30_000;

/** What a pusher's instance keeps in memory of this: when it looks at the directory, and
 * how far a pass is. */
export class Agreeing {
    /** When this instance last looked, or began. */
    private looked?: number;
    /** To look now: a change that the directory refused, a pusher that was put back, a pass
     * that failed. */
    due = false;
    back = false;
    pass?: Pass;
    get began() { return this.looked !== undefined; }
    isBack() { this.back = this.due = true; }
    /** Whether to look, in the round at `now` that answered this: `empty`, no edge has a
     * client; `told`, an edge refused one as outside its range, or a push as unknown. */
    isDue(s: ScaleState, now: number, empty: boolean, told: boolean): boolean {
        const first = this.looked === undefined;
        const since = now - (this.looked ??= now);
        const quiet = !s.op && now - Math.max(s.split ?? -Infinity, s.merge ?? -Infinity) >= AFTER_CHANGE;
        const due = this.due
            // Somebody came to an empty room: what if they do not get in?
            || (first && !s.op && (empty || Math.floor(now / 60_000) % (EVERY / 60_000) === 0))
            || (quiet && since >= EVERY)
            || (quiet && told && (first || since >= AFTER_LOOK));
        if (due)
            this.looked = now;
        return due;
    }
}
