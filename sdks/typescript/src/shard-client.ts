/** Routed calls retry only explicit ownership refusals, never ambiguous calls. */
import { subscribeDuration } from 'wasi:clocks/monotonic-clock@0.2.12';
import { getRandomU64 } from 'wasi:random/random@0.2.12';
import { Client as Directory } from './directory-client';
import { lookup, type Map, type Entry, type Keep } from './directory-state';
import { call, callKnown } from './call';
import { dispose } from './stream-error';
import { Reader, Writer, toBytes } from './wire';
import { analyze, decodeShardView, reportClean, shardViewSize, type Line, type ShardView } from './shard-restore';
import { repairRun, encodeStep, encodeRaise, stepShard } from './shard-repair';
import { encodeAccepted, between, newerList, type Newer } from './shard-newer';
import { asideDecision, encodeAside, type AsideHow } from './shard-aside';
import { advice } from './shard-advice';
import { autoOff, checkPolicy, decodeAutoStatus, encodeAuto, type AutoStatus, type Policy } from './shard-auto';
import { putHi, Names, ShardError, invalid, PREFIX, RETRY_FOR_MS, shapeShard, checkShape, widestCut, encodeAsk, decodeKeeperStatus, decodeShardStatus, followsHint, num, bytes, end, eq, type Answer, type Route, type Kind, type KeeperStatus, type ShardStatus } from './shard-state';
export interface Io {
    nowMs(): number;
    sleepMs(ms: number): void;
    random(): bigint;
    lookup(p: bigint): {
        entry: Entry;
        version: bigint;
    };
    entries(): Map;
}
export function pause(ms: number): void { const p = subscribeDuration(BigInt(ms) * 1000000n); try {
    p.block();
}
finally {
    dispose(p);
} }
function directoryCall<T>(f: () => T): T {
    try { return f(); }
    catch (e) { throw new ShardError('call', `directory: ${e instanceof Error ? e.message : e}`); }
}
export function liveIo(names: Names): Io { const d = new Directory(names.directory()); return { nowMs: () => Date.now(), sleepMs: pause, random: getRandomU64, lookup: p => directoryCall(() => d.lookup(p)), entries: () => directoryCall(() => d.entries()) }; }
export function targetOf(names: Names, target: string): string { if (names.shardNumber(target) === undefined)
    throw new ShardError('invalid', `the map names ${target}, not a shard of it`); return target; }
export interface Snapshot {
    map?: Map;
}
export type Attempt<T> = {
    served: T;
} | {
    refused: Answer;
};
export function routed<T>(names: Names, route: Route, snapshot: Snapshot, point: bigint, retryForMs: number, io: Io, attempt: (target: string) => Attempt<T>): T {
    names.validate();
    const deadline = io.nowMs() + retryForMs;
    const read = (): [
        string,
        bigint
    ] => {
        if (route.kind === 'snapshot') {
            const m = io.entries();
            snapshot.map = m;
            return [targetOf(names, lookup(m, point).target), m.version];
        }
        const { entry, version } = io.lookup(point);
        return [targetOf(names, entry.target), version];
    };
    let target: string, known: bigint | undefined;
    if (route.kind === 'shape')
        target = names.shard(shapeShard(route.count, point));
    else if (route.kind === 'snapshot' && snapshot.map) {
        target = targetOf(names, lookup(snapshot.map, point).target);
        known = snapshot.map.version;
    }
    else
        [target, known] = read();
    let wait = 50, justRead = false, hinted = false, first = true;
    for (;;) {
        // The retry time bounds every attempt after the first, whatever led
        // to it (a hint, a read of the map, a wait).
        if (!first && io.nowMs() >= deadline)
            throw new ShardError('closed');
        first = false;
        const reply = attempt(target);
        if ('served' in reply)
            return reply.served;
        const a = reply.refused;
        // The hint, once per request: the shard it names checks its own rows.
        if (a.kind === 'moved' && a.hint !== undefined && !hinted && followsHint(names, target, a.hint)) {
            hinted = true;
            target = a.hint;
            continue;
        }
        if (a.kind === 'moved' && !justRead && route.kind !== 'directory' && (known === undefined || known < a.version)) {
            [target, known] = read();
            justRead = true;
            continue;
        }
        const now = io.nowMs();
        if (now >= deadline)
            throw new ShardError('closed');
        const jitter = Number(io.random() % BigInt(wait / 2 + 1));
        const delay = a.kind === 'closed' ? Number(a.delayMs > 800n ? 800n : a.delayMs) : 0;
        io.sleepMs(Math.min(Math.max(wait / 2 + jitter, delay), deadline - now));
        wait = Math.min(wait * 2, 800);
        [target, known] = read();
        justRead = false;
    }
}
export interface Status {
    keeper: KeeperStatus;
    source?: ShardStatus;
    /** Each shard the map names, in the map's order, with its rows and
     * their bytes (`undefined`: the shard did not answer, or its store does
     * not count). */
    shards: ShardSize[];
}
/** What `Admin.summary()` reports. */
export interface Summary {
    keeper: KeeperStatus;
    /** The published map. */
    map: Map;
    /** The keeper's policy (ADR 0049, amendment of 2026-12-18): off, on with
     * what its last reading found, or stopped with the reason. A keeper
     * before 0.17 is read as off. */
    auto: AutoStatus;
}
/** What `Admin.source()` reports. */
export interface SourceSummary {
    keeper: KeeperStatus;
    /** The published map. */
    map: Map;
    /** The source's status of the change in progress. */
    source?: ShardStatus;
}
/** A shard's size, as `Admin.sizes()` and `Admin.status()` report it. */
export interface ShardSize {
    shard: string;
    rows: bigint | undefined;
    bytes: bigint | undefined;
}
/** What `Admin.check()` found (ADR 0049, section 9). `clean` is computed
 * (`reportClean`): never true without `highest`, or with a shard, the
 * keeper or the directory silent. */
export interface Report {
    highest: bigint | undefined;
    lines: Line[];
    /** What was read: each shard of `0..=highest` (`undefined`: silent),
     * the keeper's status and the map. */
    shards: (ShardView | undefined)[];
    keeper: KeeperStatus | undefined;
    map: Map | undefined;
    clean: boolean;
}
/** The most shards `Admin.check()` visits. */
export const MAX_CHECKED = 65535n;
/** How long one `moveBoundary` call works before it answers `not-built`. */
const SETUP_FOR_MS = 20000;
/** The next step of `Admin.moveBoundary()`. */
export type BoundaryStep = {
    kind: 'done';
} | {
    kind: 'split';
    lo: bigint;
    at: bigint;
} | {
    kind: 'merge';
    lo: bigint;
    keep: Keep;
};
/** The next step of moving the boundary at the end of the entry at `lo` to
 * `at`, from the map and the keeper's last change (`last`: its source and
 * target addresses). Moving it left is a split of the entry at `at`, then a
 * merge of the new entry into its right neighbour; moving it right is a
 * split of the next entry at `at`, then a merge of its lower part into the
 * entry at `lo`. After the first half of a left move the map looks like a
 * plain split; it is told apart by the keeper's last change (the entry at
 * `lo`'s shard gave the entry at `at` its range) and by a right neighbour
 * of the entry at `at`. So a `moveBoundary` run just after a plain split by
 * the same shard at the same point reads as its own first half and merges. */
export function boundaryStep(map: Map, last: [
    string,
    string
] | undefined, lo: bigint, at: bigint): BoundaryStep {
    const i = map.entries.findIndex(e => e.lo === lo);
    if (i < 0)
        throw new ShardError('refused', 'the map has no entry at that lo');
    const e = map.entries[i], b = e.hi;
    if (b === undefined)
        throw new ShardError('invalid', 'the last entry has no boundary after it');
    const next = map.entries[i + 1] ?? invalid();
    if (at <= lo || (next.hi !== undefined && at > next.hi))
        throw new ShardError('invalid', "at must lie above lo and at most at the next entry's end");
    if (at === b) {
        const pending = last !== undefined && last[0] === e.target && last[1] === next.target && map.entries[i + 2] !== undefined;
        return pending ? { kind: 'merge', lo: at, keep: 'right' } : { kind: 'done' };
    }
    if (at < b)
        return { kind: 'split', lo, at };
    return next.hi === at ? { kind: 'merge', lo: b, keep: 'left' } : { kind: 'split', lo: b, at };
}
/** `f()`, or `undefined` if it failed with a shard error (a silent actor). */
function quiet<T>(f: () => T): T | undefined {
    try {
        return f();
    }
    catch (e) {
        if (e instanceof ShardError)
            return undefined;
        throw e;
    }
}
export function answerError(status: number, body: Uint8Array): ShardError {
    const text = new TextDecoder().decode(body).trim();
    return new ShardError(status === 400 ? 'invalid' : status === 403 ? 'forbidden' : status === 409 ? text.startsWith('busy') ? 'busy' : text.startsWith('conflict') ? 'conflict' : 'refused' : 'call',
        status === 400 || status === 403 || status === 409 ? text || undefined : `answered ${status}: ${text}`);
}
/** What a keeper that has no map yet says over one that looks new, before it
 * stores anything (ADR 0058, section 4). */
const ASK_FIRST_SHARD = 'ask the first shard whether the map has lived';
/** Operator/app calls. Expose these only behind your application's access rule. */
export class Admin {
    private names: Names;
    constructor(cls: string, map: string) { this.names = new Names(cls, map); }
    withDirectoryClass(cls: string): this { this.names = this.names.withDirectoryClass(cls); return this; }
    /** `again`: for a request that is sent again after a `503`, whatever became
     * of it; else an answer of unknown outcome is a failed call. */
    private ask(address: string, op: string, body: Uint8Array = new Uint8Array(), again = false): {
        status: number;
        body: Uint8Array;
    } {
        const r = (again ? call : callKnown)(address, 'POST', PREFIX + op, [], body);
        if ('error' in r)
            throw new ShardError('call', r.error);
        return r.reply;
    }
    private call(address: string, op: string, body: Uint8Array = new Uint8Array()): Uint8Array {
        const r = this.ask(address, op, body);
        if (r.status !== 200)
            throw answerError(r.status, r.body);
        return r.body;
    }
    /** The same, asked again while it answers `503`, until `deadline`. */
    private callUntil(deadline: number, address: string, op: string, body: Uint8Array): Uint8Array {
        for (;;) {
            const r = this.ask(address, op, body, true);
            if (r.status === 200)
                return r.body;
            if (r.status !== 503 || Date.now() >= deadline)
                throw answerError(r.status, r.body);
            pause(50);
        }
    }
    entries(): Map { this.names.validate(); return directoryCall(() => new Directory(this.names.directory()).entries()); }
    /** The body asks a keeper of 0.19 for all that it says, which reads the first
     * number alone, and one of 0.20 for what it says besides. */
    private keeperStatus(): KeeperStatus { return decodeKeeperStatus(this.call(this.names.keeper(), 'status', new Writer().u64(19).u64(20).finish())); }
    private shardStatus(address: string): ShardStatus { return decodeShardStatus(this.call(address, 'status')); }
    private inspect(address: string): ShardView { return decodeShardView(this.call(address, 'inspect')); }
    /** What the keeper and the directory hold: the change in progress and
     * the last 64 changes, and the published map. Two calls, neither to a
     * shard, so it stays cheap to poll while the shards are loaded or one of
     * them is copying a range. The two are read one after the other, so
     * around a commit they can each be on either side of it. `source()` adds
     * the source's view, `status()` that and every shard's size. */
    summary(): Summary {
        this.names.validate();
        return { keeper: this.keeperStatus(), map: this.entries(), auto: this.policy() };
    }
    /** The keeper's policy alone: one call, to the keeper. A keeper before
     * 0.17 has no `policy` route and is read as off. */
    policy(): AutoStatus {
        this.names.validate();
        const r = callKnown(this.names.keeper(), 'POST', PREFIX + 'policy', [], new Uint8Array());
        if ('error' in r)
            throw new ShardError('call', r.error);
        if (r.reply.status === 404)
            return autoOff();
        if (r.reply.status !== 200)
            throw answerError(r.reply.status, r.reply.body);
        return decodeAutoStatus(r.reply.body);
    }
    /** Gives the map a policy (ADR 0049, amendment of 2026-12-18): its keeper
     * then reads every shard's size at each interval and splits a shard
     * above `splitAbove`, or merges two small neighbours, one change at a
     * time, as an operator would. It stops, and `summary()` says why, rather
     * than insist; only this call starts it again. Refused out of its bounds,
     * when a shard reports no size, or by a keeper without a policy (a class
     * on an SDK before 0.17, or on this SDK, whose keeper has none yet). */
    auto(policy: Policy): AutoStatus {
        this.names.validate();
        checkPolicy(policy);
        const first = this.entries().entries[0];
        if (first && shardViewSize(this.inspect(first.target)) === undefined)
            throw new ShardError('refused', `${first.target} reports no size: a map whose store counts no bytes cannot have a policy`);
        if (first) {
            // And names where to cut: a shard before 0.17 has no `middle`.
            const m = callKnown(first.target, 'POST', PREFIX + 'middle', [], putHi(new Writer().u64(first.lo), first.hi).finish());
            if ('error' in m)
                throw new ShardError('call', m.error);
            if (m.reply.status === 404 || m.reply.status === 501)
                throw new ShardError('refused', `${first.target} names no middle (${m.reply.status}): its class runs an SDK before 0.17, or its store cannot split`);
        }
        return this.sendAuto(policy);
    }
    /** Turns the policy off. A change it started finishes, unless cancelled. */
    autoOff(): AutoStatus { this.names.validate(); return this.sendAuto(undefined); }
    private sendAuto(policy?: Policy): AutoStatus {
        const r = callKnown(this.names.keeper(), 'POST', PREFIX + 'auto', [], encodeAuto(policy));
        if ('error' in r)
            throw new ShardError('call', r.error);
        if (r.reply.status === 404)
            throw new ShardError('refused', 'the keeper has no policy: its class runs an SDK without one');
        if (r.reply.status !== 200)
            throw answerError(r.reply.status, r.reply.body);
        return decodeAutoStatus(r.reply.body);
    }
    /** `summary()` and the source's view of the change in progress: one call
     * more, to the source, which answers between two events of the change
     * (so it can wait for one page). No size is counted. */
    source(): SourceSummary {
        this.names.validate();
        const keeper = this.keeperStatus(), source = keeper.current && this.shardStatus(keeper.current.source);
        return { keeper, map: this.entries(), source };
    }
    /** The rows and bytes of each shard the map names, in the map's order:
     * one call per shard, each of which counts its rows (a scan of its
     * store). For an operator, not for a poller under load. */
    sizes(): ShardSize[] { return this.sizesOf(this.entries()); }
    private sizesOf(map: Map): ShardSize[] {
        const shards: ShardSize[] = [];
        for (const e of map.entries) {
            if (shards.some(s => s.shard === e.target))
                continue;
            // A shard of an SDK before 0.16 has no `inspect`: no size.
            const view = quiet(() => this.inspect(e.target)), size = view && shardViewSize(view);
            shards.push({ shard: e.target, rows: size?.[0], bytes: size?.[1] });
        }
        return shards;
    }
    /** The keeper's view (the change in progress, the last 64 changes), the
     * source's, and the rows and bytes of each shard the map names:
     * `source()` and `sizes()`. Every shard is asked, so a poller under load
     * should call `summary()` or `source()`. */
    status(): Status {
        const s = this.source();
        return { keeper: s.keeper, source: s.source, shards: this.sizesOf(s.map) };
    }
    /** After a restore (ADR 0049, section 9): reads shards `0` to `highest`
     * (the highest shard number the bucket holds, from a listing of the
     * shard class's actors: `wasmkeep actor list`), the keeper and the
     * directory, and reports each range served by two shards, by none, held
     * `incoming`, or held by a shard the directory does not name. The
     * report is never clean without `highest`, or with a shard, the keeper
     * or the directory silent. Reads only; a shard number above the real
     * highest is created as an empty actor.
     * @deprecated Goes in 0.21: `new shard.Operator(cls, map).check(highest)`, which calls the map's operator. */
    check(highest?: bigint): Report {
        this.names.validate();
        if (highest !== undefined && highest > MAX_CHECKED)
            throw new ShardError('invalid', `check visits at most ${MAX_CHECKED} shards`);
        const keeper = quiet(() => this.keeperStatus()), map = quiet(() => this.entries());
        // Without the number, the shards the map names are read, and the
        // report says the inventory is unknown.
        let visit = highest;
        if (visit === undefined && map) {
            let most: bigint | undefined;
            for (const e of map.entries) {
                const n = this.names.shardNumber(e.target);
                if (n !== undefined && (most === undefined || n > most))
                    most = n;
            }
            visit = most !== undefined && most <= MAX_CHECKED ? most : undefined;
        }
        const shards: (ShardView | undefined)[] = [];
        if (visit !== undefined)
            for (let n = 0n; n <= visit; n++)
                shards.push(quiet(() => this.inspect(this.names.shard(n))));
        const lines = analyze(this.names, highest, shards, keeper, map);
        return { highest, lines, shards, keeper, map, clean: reportClean({ highest, lines }) };
    }
    /** After a restore, with the map held (ADR 0049, section 9): `check`
     * with `highest`, then the record's one rule, until the report is clean,
     * with no change left to end (#835), or nothing more can be done by it. The directory decides who serves,
     * rows travel only by the protocol (a move, the one change a held shard
     * steps), and nothing is deleted outside it: of two copies it sets aside
     * the one the directory does not name, and keeps an `incoming` range it
     * cannot open. Returns the last report: what is left in it is the
     * operator's. Refused without a complete report or with a shard not
     * held; `not-built` when a move outlasts this call's time (run it
     * again).
     *
     * If shards have rows that the map leaves behind, it throws a `NewerError`
     * before its first step (ADR 0058, section 5): export those shards, compare,
     * and call it again with that error's `list` as `accepted`. It then goes on,
     * and leaves those rows aside.
     * @deprecated Goes in 0.21: `shard.Operator`, as `check`. */
    repair(highest: bigint, accepted: Newer[] = []): Report {
        this.names.validate();
        const deadline = Date.now() + SETUP_FOR_MS, names = this.names;
        return repairRun(names, {
            report: () => this.check(highest),
            apply: (step, of) => {
                if (step.kind === 'raise')
                    this.call(names.keeper(), 'raise', encodeRaise(step.op, step.shard, step.read));
                else if (step.kind === 'abandon')
                    this.call(names.keeper(), 'abandon', new Writer().u64(step.op).finish());
                else
                    this.call(names.shard(stepShard(step) ?? invalid()), 'repair', encodeStep(step, of) ?? invalid());
            },
            wait: () => { pause(50); return Date.now() < deadline; },
            newer: (report, steps, known) => newerList(names, report, steps, known, BigInt(Date.now()), (to, op, body) => this.callUntil(deadline, to, op, body)),
            between: (report, shard, named, range) => between(names, report, shard, named, range, BigInt(Date.now()), (to, op, body) => this.callUntil(deadline, to, op, body)),
            accept: list => {
                const r = this.ask(names.keeper(), 'accept-exactly', encodeAccepted(list));
                // A keeper before 0.20 keeps no list: the next repair shows it again.
                if (r.status !== 200 && r.status !== 404)
                    throw answerError(r.status, r.body);
            },
        }, accepted);
    }
    /** What to do about a report of `check` or `repair`, in words: what its
     * lines do not say of the rows at stake, then one instruction. Empty when
     * there is nothing to add.
     * @deprecated Goes in 0.21: an answer of `shard.Operator` has it. */
    advice(report: Report): string[] { return advice(this.names, report); }
    /** Clears the `aside` range of shard `shard` that starts at `lo` (#686), for
     * a held map only: serves it again there, if no complete copy is elsewhere,
     * or deletes its rows, if the map's shards serve all of it. Runs `check`
     * first, with the highest shard number, as `repair`. Deleting is refused,
     * with nothing deleted, when the range holds more rows than you say you have
     * looked at, or its shard was put back since. If it stops before the end,
     * make the same call again. `advice` writes these calls out.
     * @deprecated Goes in 0.21: `shard.Operator`, as `check`. */
    clearAside(highest: bigint, shard: bigint, lo: bigint, how: AsideHow): void {
        const report = this.check(highest), [hi, call] = asideDecision(this.names, report, shard, lo, how);
        const body = encodeAside(report, shard, lo, hi, call, highest), deadline = Date.now() + SETUP_FOR_MS;
        for (;;) {
            const r = this.ask(this.names.shard(shard), 'aside', body, true);
            if (r.status === 200 && new Reader(r.body).u64() === 1n)
                return;
            if (r.status === 404)
                throw new ShardError('refused', `${this.names.shard(shard)} cannot clear a range: its class is written in TypeScript, or built with an older Rust SDK`);
            if (r.status === 503)
                pause(50);
            else if (r.status !== 200)
                throw answerError(r.status, r.body);
            if (Date.now() >= deadline)
                throw new ShardError('not-built', 'the range still holds rows; run it again');
        }
    }
    private waitUntil(op: bigint, deadline: number): void {
        for (;;) {
            if (this.keeperStatus().current?.op !== op || Date.now() >= deadline)
                return;
            pause(20);
        }
    }
    /** Moves the boundary at the end of the entry at `lo` to `at`: a split
     * and a merge, one after the other (`lo < at`, and `at` at most the next
     * entry's end). Waits for each; returns once the entry at `lo` ends at
     * `at` and the entry after it starts there. Run again, it reads the map
     * and the keeper's last change and goes on (`boundaryStep`); `not-built`
     * if it did not finish in this call's time. */
    moveBoundary(lo: bigint, at: bigint): void {
        this.names.validate();
        const deadline = Date.now() + SETUP_FOR_MS;
        for (;;) {
            const k = this.keeperStatus();
            if (k.current)
                this.waitUntil(k.current.op, deadline);
            else {
                const map = this.entries();
                let last: KeeperStatus['changes'][number] | undefined;
                for (const g of k.changes)
                    if (!last || g.op > last.op)
                        last = g;
                const step = boundaryStep(map, last && [last.source, last.target], lo, at);
                if (step.kind === 'done')
                    return;
                this.waitUntil(step.kind === 'split' ? this.split(step.lo, step.at) : this.merge(step.lo, step.keep), deadline);
            }
            if (Date.now() >= deadline)
                throw new ShardError('not-built', 'the boundary is still moving; run moveBoundary again');
        }
    }
    /** Asks the source of the change `op` (what `split` or `merge` answered, or
     * `status` says) to cancel it; false if it is not in progress. After an
     * error it is not known whether the change is cancelled: call it again. */
    cancel(op: bigint): boolean { const g = this.keeperStatus().current; if (g?.op !== op)
        return false; this.call(g.source, 'cancel', new Writer().u64(g.op).bytes(new Uint8Array()).finish()); return true; }
    split(lo: bigint, at: bigint): bigint {
        const e = this.entries().entries.find(e => e.lo === lo);
        if (!e)
            throw new ShardError('refused', 'the map has no entry at that lo');
        if (at <= lo || (e.hi !== undefined && at >= e.hi))
            throw new ShardError('invalid');
        return this.start(e.target, lo, e.hi, { kind: 'split', at });
    }
    merge(lo: bigint, keep: Keep): bigint { const e = this.entries().entries.find(e => e.lo === lo); if (!e)
        throw new ShardError('refused', 'the map has no entry at that lo'); return this.start(e.target, lo, e.hi, { kind: 'merge', keep }); }
    private start(source: string, lo: bigint, hi: bigint | undefined, kind: Kind): bigint {
        targetOf(this.names, source);
        const rd = new Reader(this.call(source, 'start', encodeAsk({ lo, hi, kind }).finish())), request = bytes(rd);
        end(rd);
        const deadline = Date.now() + RETRY_FOR_MS;
        for (;;) {
            const s = this.shardStatus(source), c = s.change;
            if (c && eq(c.request, request) && c.op !== undefined)
                return c.op;
            const outcome = s.outcomes.find(o => eq(o[0], request));
            if (outcome) {
                if (outcome[1] !== undefined && outcome[2] === 'done')
                    return outcome[1];
                throw new ShardError(outcome[2].startsWith('refused: busy') ? 'busy' : 'refused', outcome[2]);
            }
            if (Date.now() >= deadline)
                throw new ShardError('call', 'the change was not granted in time');
            pause(20);
        }
    }
    /** Has the keeper set the map up. A keeper that has no map yet, over one that
     * looks new, wants to know from the first shard whether it has lived: asked
     * from here, since the keeper and that shard would wait for each other. */
    private setUp(count: bigint): Uint8Array {
        const body = () => new Writer().u64(count).bytes(toBytes(this.names.directoryClass)), keeper = this.names.keeper();
        let r = this.ask(keeper, 'setup', body().finish());
        if (r.status === 409 && new TextDecoder().decode(r.body).startsWith(ASK_FIRST_SHARD)) {
            const said = this.ask(this.names.shard(0n), 'lived');
            // One of code from before the question: not known.
            if (said.status !== 200 && said.status !== 404)
                throw answerError(said.status, said.body);
            const lived = said.status === 404 || num(new Reader(said.body)) !== 0n;
            r = this.ask(keeper, 'setup', body().u64(lived ? 1 : 0).finish());
        }
        if (r.status !== 200)
            throw answerError(r.status, r.body);
        return r.body;
    }
    setup(n: number | bigint): bigint {
        this.names.validate();
        const count = checkShape(n), rd = new Reader(this.setUp(count));
        let have = num(rd);
        end(rd);
        const deadline = Date.now() + 20000;
        while (have < count) {
            const g = this.keeperStatus().current;
            const cut = g ? undefined : widestCut(this.entries());
            const op = g?.op ?? (cut ? this.split(...cut) : (() => { throw new ShardError('invalid'); })());
            while (this.keeperStatus().current?.op === op && Date.now() < deadline)
                pause(20);
            have = BigInt(this.entries().entries.length);
            if (Date.now() >= deadline && have < count)
                break;
        }
        if (have < count)
            throw new ShardError('not-built', `the map has ${have} of ${count} entries; run setup again`);
        return have;
    }
}
