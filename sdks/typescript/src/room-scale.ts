import { AT_ONCE, forward, plan, relaysFor, type Agreeing, type Listed, type Pass } from "./room-agree";
import type { Change } from "./directory-state";
/** ADR 0040 R4/R5: deterministic scaling and a durable, replayable operation. */
export interface Child {
    name: string;
    lo: bigint;
    hi?: bigint;
    sockets?: number;
}
export interface Decision {
    kind: 'split' | 'merge';
    a: number;
    b?: number;
}
/** ADR 0040, section 7 (amendment of 2026-11-28). A split is judged on
 * the count of this round; it waits for the window after a merge, unless
 * the edge is at `cap` (it refuses clients). A merge is judged on `held`,
 * the highest count each child answered over the whole window (undefined:
 * not answered for that long; without `held`, `sockets` stands for it),
 * and waits for the window after a split or a merge. Only an edge that
 * held no socket over the whole window drains into its neighbour
 * (amendment of 2026-12-14): a drain closes its sockets with 4801, and an
 * edge low but not empty keeps its clients rather than send them to
 * reconnect. */
export function decide(children: Child[], cap: number, now: number, split?: number, merge?: number, hysteresis = 60000, held?: (number | undefined)[]): Decision | undefined {
    const within = (t?: number) => t !== undefined && now - t < hysteresis;
    for (let a = 0; a < children.length; a++) {
        const c = children[a];
        if (c.sockets !== undefined && c.sockets * 100 >= cap * 80 && (!within(merge) || c.sockets >= cap) && (c.hi ?? (1n << 64n)) - c.lo > 1n)
            return { kind: 'split', a };
    }
    if (within(split) || within(merge))
        return;
    const count = (i: number) => held ? held[i] : children[i].sockets;
    for (let a = 0; a < children.length; a++) {
        if (count(a) !== 0)
            continue;
        const neighbors = [a - 1, a + 1].filter(i => i >= 0 && i < children.length && count(i) !== undefined)
            .sort((i, j) => count(i)! - count(j)!);
        const b = neighbors[0];
        if (b !== undefined && count(b)! * 100 <= cap * 60)
            return { kind: 'merge', a, b };
    }
}
/** The counts one child answered over the scale window, for the merge
 * rule (ADR 0040, section 7, amendments of 2026-11-28). The pusher's
 * `Round` keeps it, and `ScaleHost.run` keeps a copy in the pusher's own
 * storage (`wasmkeep_room_windows`), so a pusher that hibernates between
 * idle rounds, or moves, goes on with it. A range that changed, or a
 * round in which the child was asked and gave no count, starts it again.
 * The counts are kept per quarter of the window, the highest of each, so
 * at most 6 entries a child; a count above what any merge allows is kept
 * as that bound, so a count rising past it changes nothing to keep. */
export class ScaleWindow {
    private range: [bigint, bigint | undefined] = [0n, undefined];
    private since?: number;
    /** [slice, first answer in it, highest count in it], oldest first. */
    private slices: [number, number, number][] = [];
    /** Changed since it was last kept. */
    dirty = false;
    /** Takes this round's `count` (`asked`: the child was asked this round
     * or is a suspect, so no count is a missed answer; otherwise it was
     * left out, and nothing is taken) and answers the highest count the
     * child held over the whole `window`, at least: from its last answer
     * at or before the window's start to now. Undefined until it answered
     * for that long. */
    observe(lo: bigint, hi: bigint | undefined, count: number | undefined, asked: boolean, now: number, window: number, cap: number): number | undefined {
        // A newest count older than two windows (a long gap, an earlier
        // build that ran meanwhile and did not keep it) or from the future
        // (a clock that went back) is no window to go on with.
        const newest = this.slices.at(-1);
        const stale = newest !== undefined && (now < newest[1] || now - newest[1] > window * 2);
        if (this.range[0] !== lo || this.range[1] !== hi || (count === undefined && asked) || stale) {
            const fresh = this.range[0] === lo && this.range[1] === hi && this.since === undefined && !this.slices.length;
            if (!fresh) {
                this.range = [lo, hi];
                this.since = undefined;
                this.slices = [];
                this.dirty = true;
            }
        }
        if (count !== undefined) {
            // Above 60 % of cap no merge is allowed, whatever the neighbour.
            const n = Math.min(count, Math.floor(cap * 60 / 100) + 1);
            if (this.since === undefined) {
                this.since = now;
                this.dirty = true;
            }
            const slice = Math.floor(now / Math.max(Math.floor(window / 4), 1));
            const last = this.slices.at(-1);
            if (last && last[0] === slice) {
                if (n > last[2]) {
                    last[2] = n;
                    this.dirty = true;
                }
            }
            else {
                this.slices.push([slice, now, n]);
                this.dirty = true;
            }
        }
        const start = Math.max(now - window, 0);
        while (this.slices.length > 1 && this.slices[1][1] <= start) {
            this.slices.shift();
            this.dirty = true;
        }
        if (this.since === undefined || now - this.since < window)
            return;
        return Math.max(...this.slices.map(s => s[2]));
    }
    /** The kept form: `lo hi since` (`-` for none), then `slice first
     * highest` per slice, in decimal, separated by spaces. */
    encode(): string {
        return [this.range[0].toString(), this.range[1]?.toString() ?? '-', this.since?.toString() ?? '-', ...this.slices.flatMap(s => s.map(String))].join(' ');
    }
    /** `encode`'s form read back; undefined if it is not one. */
    static decode(s: string): ScaleWindow | undefined {
        const p = s.split(' ');
        const int = (t: string) => /^[0-9]+$/.test(t);
        const opt = (t: string) => t === '-' || int(t);
        if (p.length < 3 || (p.length - 3) % 3 !== 0 || !int(p[0]) || !opt(p[1]) || !opt(p[2]) || !p.slice(3).every(int))
            return;
        const w = new ScaleWindow();
        w.range = [BigInt(p[0]), p[1] === '-' ? undefined : BigInt(p[1])];
        w.since = p[2] === '-' ? undefined : Number(p[2]);
        for (let i = 3; i < p.length; i += 3)
            w.slices.push([Number(p[i]), Number(p[i + 1]), Number(p[i + 2])]);
        return w;
    }
}
export class Suspect {
    failures = 0;
    due = 0;
    fail(now: number) { this.due = now + 2000 * 2 ** Math.min(this.failures++, 3); }
    success() { this.failures = 0; this.due = 0; }
}
export interface Relay {
    name: string;
    edges: string[];
}
export interface Operation {
    relays?: Relay[];
    id: string;
    kind: 'boot' | 'split' | 'merge';
    step: number;
    a: Child;
    b: Child;
    expect: bigint;
    started: number;
}
export interface ScaleState {
    relays?: Relay[];
    refused?: number;
    children: Child[];
    next: number;
    version: bigint;
    split?: number;
    merge?: number;
    op?: Operation;
}
export type Command = {
    kind: 'relay-init' | 'relay-end';
    name: string;
} | {
    kind: 'init' | 'range' | 'drain';
    child: Child;
} | {
    kind: 'end';
    child: Child;
    force: boolean;
} | {
    kind: 'create';
    child: Child;
} | {
    kind: 'split' | 'merge';
    op: Operation;
} | {
    kind: 'change';
    change: Change;
};
export interface ScaleIO {
    load(): ScaleState | undefined;
    /** Atomically persist metadata and the operation row, durably. */
    save(state: ScaleState): void;
    execute(command: Command): void;
    /** The directory's map; undefined: it has none. */
    map?(): Listed | undefined;
    /** The group was made to agree in this life of the pusher. */
    settled?(): void;
    /** What the pusher counts goes on from `next`: an edge ignores a range that was
     * given under a lower number, by a pusher that has moved since. */
    countsFrom?(next: number): void;
    /** The highest number that an edge answered since the last time, instead of taking what
     * it was given under a lower one. */
    later?(): number | undefined;
}
export class Scaling {
    /** The highest count of each child over the window, by name, as the
     * pusher's round saw them; undefined outside a round (each child's
     * `sockets` stands for it then). */
    held?: Map<string, number>;
    constructor(readonly io: ScaleIO, readonly prefix: string, readonly capacity = 500, readonly relayPrefix = prefix, readonly hysteresis = 60000) {
        if (!Number.isInteger(capacity) || capacity < 1 || capacity > 500)
            throw Error('invalid edge capacity');
        if (!Number.isSafeInteger(hysteresis) || hysteresis < 0)
            throw Error('invalid hysteresis');
    }
    state(): ScaleState { return this.io.load() ?? { children: [], next: 0, version: 0n }; }
    /** One durable step. A failed reply or save repeats the same command. */
    step(s: ScaleState, now: number): void {
        const o = s.op!;
        if (o.kind === 'boot') {
            if (o.step === 0) {
                this.io.execute({ kind: 'init', child: o.a });
                s.children = [{ ...o.a }];
            }
            else {
                this.io.execute({ kind: 'create', child: o.a });
                s.version = 1n;
                s.op = undefined;
            }
        }
        else if (o.kind === 'split') {
            if (o.step === 0) {
                for (const r of o.relays ?? [])
                    if (!(s.relays ?? []).some(old => old.name === r.name))
                        this.io.execute({ kind: 'relay-init', name: r.name });
                // Upgrade R4 configurations before relays become active.
                if (!(s.relays ?? []).length && (o.relays ?? []).length)
                    for (const child of s.children)
                        this.io.execute({ kind: 'range', child });
                this.io.execute({ kind: 'init', child: o.b });
                s.relays = o.relays;
                if (!s.children.some(c => c.name === o.b.name))
                    s.children.push({ ...o.b });
            }
            else if (o.step === 1) {
                this.io.execute({ kind: 'split', op: o });
                s.version = o.expect + 1n;
            }
            else {
                const a = { ...o.a, hi: o.b.lo };
                this.io.execute({ kind: 'range', child: a });
                s.children = s.children.map(c => c.name === a.name ? a : c);
                s.split = now;
                s.op = undefined;
            }
        }
        else {
            const union = { ...o.b, lo: o.a.lo < o.b.lo ? o.a.lo : o.b.lo, hi: o.a.hi === undefined || o.b.hi === undefined ? undefined : (o.a.hi > o.b.hi ? o.a.hi : o.b.hi) };
            if (o.step === 0) {
                this.io.execute({ kind: 'range', child: union });
                s.children = s.children.map(c => c.name === union.name ? union : c);
            }
            else if (o.step === 1) {
                this.io.execute({ kind: 'merge', op: o });
                s.version = o.expect + 1n;
            }
            else if (o.step === 2)
                this.io.execute({ kind: 'drain', child: o.a });
            else {
                this.io.execute({ kind: 'end', child: o.a, force: now - o.started >= 30000 });
                for (const r of s.relays ?? [])
                    if (!(o.relays ?? []).some(next => next.name === r.name))
                        this.io.execute({ kind: 'relay-end', name: r.name });
                s.relays = o.relays;
                s.children = s.children.filter(c => c.name !== o.a.name);
                s.merge = now;
                s.op = undefined;
            }
        }
        // Every touched count requires a subsequent push; never use init/range counts for another decision.
        s.children = s.children.map(c => ({ ...c, sockets: undefined }));
        s.children.sort((a, b) => a.lo < b.lo ? -1 : a.lo > b.lo ? 1 : 0);
        if (s.op)
            s.op.step++;
        this.io.save(s);
    }
    begin(s: ScaleState, now: number): boolean {
        if (s.op)
            return true;
        const held = this.held;
        const d = decide(s.children, this.capacity, now, s.split, s.merge, this.hysteresis, held && s.children.map(c => held.get(c.name)));
        if (d?.kind === 'split' && s.children.length >= 256) {
            s.refused = (s.refused ?? 0) + 1;
            this.io.save(s);
            throw Error('room edge ceiling: 256');
        }
        if (s.children.length && !d)
            return false;
        if (!Number.isSafeInteger(s.next) || s.next > Number.MAX_SAFE_INTEGER - 2)
            throw Error('scale child counter exhausted');
        const id = `${this.prefix}.op${s.next++}`;
        const a: Child = s.children.length ? { ...s.children[d!.a] } : { name: `${this.prefix}.e${s.next++}`, lo: 0n };
        const b: Child = d?.kind === 'split' ? { name: `${this.prefix}.e${s.next++}`, lo: a.lo + ((a.hi ?? (1n << 64n)) - a.lo) / 2n, hi: a.hi } : d ? { ...s.children[d.b!] } : a;
        a.sockets = undefined;
        b.sockets = undefined;
        const names = d?.kind === 'split' ? [...s.children.map(c => c.name), b.name] : d?.kind === 'merge' ? s.children.filter(c => c.name !== a.name).map(c => c.name) : [a.name];
        const relays = relaysFor(names, s.relays ?? [], this.relayPrefix, s);
        s.op = { relays, id, kind: d?.kind ?? 'boot', step: 0, a, b, expect: s.version, started: now };
        this.io.save(s);
        return true;
    }
    /** One piece of a pass that makes the group agree (ADR 0040, amendment of
     * 2026-12-26), begun if none is under way: false if there is nothing to do. The edges
     * get their range, those that nobody names are ended, a directory that is behind is
     * brought forward, and only then the outcome is stored. `told`: the edges that
     * refused somebody. */
    agree(a: Agreeing, s: ScaleState, now: number, told: string[] = []): boolean {
        let failed: { with: unknown } | undefined, did = false;
        try {
            did = this.agreeOnce(a, s, now, told);
        }
        catch (e) {
            failed = { with: e };
        }
        // Asked in any case: a pass over a group that agrees goes on without an edge.
        if (this.goesAbove(s, now)) {
            a.pass = undefined;
            a.due = true;
            return true;
        }
        if (failed)
            throw failed.with;
        return did;
    }
    /** An edge has a range from a later number than this pusher counts: the counter goes on
     * from above that, and from the clock, and is stored. False if none said so. */
    goesAbove(s: ScaleState, now: number): boolean {
        const has = this.io.later?.();
        if (has === undefined)
            return false;
        const stored = this.state(), next = Math.max(has + 1, Math.floor(now) * 1000);
        s.next = stored.next = Math.max(stored.next, next);
        this.io.save(stored);
        console.error(`room group: an edge has number ${has}, the pusher goes on from ${next}`);
        return true;
    }
    private agreeOnce(a: Agreeing, s: ScaleState, now: number, told: string[]): boolean {
        let pass = a.pass;
        // Whatever fails, the next try reads the directory again.
        a.pass = undefined;
        a.due = true;
        const did = !!(pass ??= this.pass(a.back, s, now, told));
        if (pass && this.goOn(pass, s, now)) {
            a.pass = pass;
            return true;
        }
        if (a.back)
            this.io.settled?.();
        a.due = a.back = false;
        return did;
    }
    private pass(back: boolean, s: ScaleState, now: number, told: string[]): Pass | undefined {
        if (!this.io.map)
            throw Error("this group's directory cannot be read");
        const map = this.io.map();
        const p = plan(s, map);
        // Nothing yet: the group boots.
        if (!p.children.length)
            return;
        const version = map?.version ?? 0n;
        const same = p.rule === "same" && !s.op && !back;
        if (same && !told.length) {
            if (s.version !== version) {
                s.version = version;
                this.io.save(s);
            }
            return;
        }
        // A counter that was put back would give names and numbers again: the clock, in
        // microseconds, which no counter reaches by counting.
        const next = { next: same ? s.next : Math.max(s.next, Math.floor(now) * 1000) };
        const relays = relaysFor(p.children.map(c => c.name), s.relays ?? [], this.relayPrefix, next);
        const known = new Set((s.relays ?? []).map(r => r.name));
        const commands: Command[] = [
            ...relays.filter(r => !known.has(r.name)).map(r => ({ kind: "relay-init" as const, name: r.name })),
            ...p.children.filter(c => !same || told.includes(c.name)).map(child => ({ kind: "range" as const, child })),
            ...p.end.flatMap(child => [{ kind: "drain" as const, child }, { kind: "end" as const, child, force: true }]),
        ];
        console.error(`room group: ${p.rule} decides, ${p.children.length} edges, ${p.end.length} to end`);
        return { plan: p, relays, next: next.next, version, commands, done: 0, again: same };
    }
    /** False once the outcome is stored. */
    private goOn(pass: Pass, s: ScaleState, now: number): boolean {
        this.io.countsFrom?.(pass.next);
        const some = pass.commands.slice(pass.done, pass.done + AT_ONCE);
        for (const command of some) {
            try {
                this.io.execute(command);
            }
            catch (e) {
                if (!pass.again)
                    throw e;
                // The lists agree: this edge is asked again after its next refusal.
                console.error(`room group: an edge has no range yet: ${e instanceof Error ? e.message : String(e)}`);
            }
        }
        pass.done += some.length;
        if (pass.done < pass.commands.length)
            return true;
        if (pass.plan.rule === "pusher") {
            if (some.length)
                return true;
            const map = this.io.map!();
            if (!map) {
                this.io.execute({ kind: "create", child: pass.plan.children[0] });
                return true;
            }
            const change = forward(map, pass.plan.children, `${this.prefix}.agree${Math.floor(now)}.${map.version}`);
            if (change) {
                this.io.execute({ kind: "change", change });
                return true;
            }
            pass.version = map.version;
        }
        const old = s.relays ?? [];
        s.relays = pass.relays;
        s.children = pass.plan.children.map(c => ({ ...c }));
        s.next = pass.next;
        s.version = pass.version;
        s.op = undefined;
        this.io.save(s);
        for (const r of old)
            if (!pass.relays.some(n => n.name === r.name))
                try {
                    this.io.execute({ kind: "relay-end", name: r.name });
                }
                catch { /* A relay keeps nothing: one that stays does no harm. */ }
        return false;
    }
}
