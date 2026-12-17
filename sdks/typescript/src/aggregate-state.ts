// Pure aggregation-tree state and v1 framing (ADR 0047), the same bytes and
// the same decisions as the Rust SDK's `aggregate` module. No host imports.
import { Reader, Writer, toBytes, compareBytes } from "./wire";
import { lookup as lookupEntry, type Map, type Change } from "./directory-state";

export const PREFIX = "/wasmkeep-aggregate/v1/";
export const MAX_SERIES = 16_384;
export const BATCH_SIZE = 1024;
export const OUTBOX_SIZE = 4;
export const MAX_LEAVES = 4096;
export const FAN_IN = 64;
const U64_MAX = 0xffff_ffff_ffff_ffffn;
const I64_MAX = 0x7fff_ffff_ffff_ffffn;
const I64_MIN = -0x8000_0000_0000_0000n;

/** A series' add count and signed sum. Each saturates independently. */
export interface Total {
    count: bigint;
    sum: bigint;
}

export type ErrorKind = "full" | "forbidden" | "conflict" | "invalid" | "storage" | "call";
export class AggregateError extends Error {
    constructor(readonly kind: ErrorKind, message?: string) {
        super(message ?? kind);
        this.name = "AggregateError";
    }
}
export function invalid(): never { throw new AggregateError("invalid", "invalid aggregation request or reply"); }

/** Node classes and the flush interval. Every participant must agree. */
export interface Config {
    leafClass: string;
    sumClass: string;
    directoryClass: string;
    /** Default 2,000; 200 through 60,000 milliseconds. */
    flushEveryMs: number;
}
export type ConfigOptions = Partial<Config>;
export function makeConfig(options: ConfigOptions = {}): Config {
    const c: Config = { leafClass: "leaf", sumClass: "sum", directoryClass: "directory", flushEveryMs: 2000, ...options };
    for (const class_ of [c.leafClass, c.sumClass, c.directoryClass])
        if (!nameOk(class_, 48))
            invalid();
    if (c.leafClass === c.sumClass || c.leafClass === c.directoryClass || c.sumClass === c.directoryClass
        || !Number.isInteger(c.flushEveryMs) || c.flushEveryMs < 200 || c.flushEveryMs > 60_000)
        invalid();
    return c;
}
export const leafAddress = (c: Config, tree: string, n: number) => `${c.leafClass}/${tree}.${n}`;
export const rootAddress = (c: Config, tree: string) => `${c.sumClass}/${tree}`;
export const directoryAddress = (c: Config, tree: string) => `${c.directoryClass}/agg:${tree}`;

export function nameOk(s: string, max: number): boolean {
    return s.length > 0 && s.length <= max && /^[a-z0-9_-]+$/.test(s);
}
export function seriesOk(s: string): boolean {
    return s.length > 0 && toBytes(s).length <= 128 && !/[\x00-\x1f\x7f-\x9f]/.test(s);
}
export function amountOk(v: bigint): boolean { return v >= I64_MIN && v <= I64_MAX; }

/** The leaf `Leaves(n)` picks: `(point * n) >> 64`. */
export function leafFor(point: bigint, n: number): number {
    if (!Number.isInteger(n) || n < 1 || n > MAX_LEAVES)
        invalid();
    return Number((point * BigInt(n)) >> 64n);
}
/** A canonical decimal index in `[min, max)`. */
export function parseIndex(s: string, min: number, max: number): number {
    if (!/^(0|[1-9][0-9]*)$/.test(s) || s.length > 6)
        invalid();
    const n = Number(s);
    if (n < min || n >= max)
        invalid();
    return n;
}

// ---------------------------------------------------------------- framing

export function number(r: Reader): bigint { const n = r.u64(); if (n === undefined)
    return invalid(); return n; }
export function text(r: Reader): string {
    const b = r.bytes();
    if (b === undefined)
        return invalid();
    try {
        return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(b);
    }
    catch {
        return invalid();
    }
}
/** The end of the fields a `v1` decoder knows. The bytes after them are a
 * later version's optional fields and are ignored (ADR 0047, section 8): a
 * decoder never reads them as items or as other fields. A body cut short has
 * already failed in the field it ended in. */
export function end(_r: Reader): void { /* Trailing bytes are ignored. */ }
/** Signed values travel as their two's-complement bits. */
export const signedBits = (v: bigint): bigint => BigInt.asUintN(64, v);
export const fromBits = (v: bigint): bigint => BigInt.asIntN(64, v);
export function readTotal(r: Reader): Total {
    const count = number(r), sum = fromBits(number(r));
    return { count, sum };
}
export function putTotal(w: Writer, t: Total): void { w.u64(t.count).u64(signedBits(t.sum)); }

/** UTF-8 byte order of the keys, as Rust orders a `BTreeMap<String, _>`. */
export function sortedKeys<V>(m: ReadonlyMap<string, V>): string[] {
    return [...m.keys()].map(k => [k, toBytes(k)] as const).sort((a, b) => compareBytes(a[1], b[1])).map(([k]) => k);
}
const sortedSeqs = <V>(m: ReadonlyMap<bigint, V>): bigint[] => [...m.keys()].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

// ------------------------------------------------------------------ stats

/** Local node counters; the root's describe its own applies. */
export interface Stats {
    children: bigint;
    batchesApplied: bigint;
    repeatsSkipped: bigint;
    gaps: bigint;
    batchesMissed: bigint;
    saturations: bigint;
    unconfirmed: bigint;
    series: bigint;
    wanted: bigint;
    /** The directory's size, as the root's alarm last saw it. */
    reached: bigint;
}
const STAT_FIELDS: (keyof Stats)[] = ["children", "batchesApplied", "repeatsSkipped", "gaps", "batchesMissed", "saturations", "unconfirmed", "series", "wanted", "reached"];
export const newStats = (): Stats => ({ children: 0n, batchesApplied: 0n, repeatsSkipped: 0n, gaps: 0n, batchesMissed: 0n, saturations: 0n, unconfirmed: 0n, series: 0n, wanted: 0n, reached: 0n });
export function encodeStats(s: Stats): Uint8Array {
    const w = new Writer();
    for (const f of STAT_FIELDS)
        w.u64(s[f]);
    return w.finish();
}
export function decodeStats(body: Uint8Array): Stats {
    const r = new Reader(body), s = newStats();
    for (const f of STAT_FIELDS)
        s[f] = number(r);
    end(r);
    return s;
}
const sat = (a: bigint, b: bigint): bigint => (a + b > U64_MAX ? U64_MAX : a + b);

// ------------------------------------------------------------------ state

export interface Ack {
    have: bigint;
    durable: bigint;
}
export interface State {
    pending: Map_<Total>;
    totals: Map_<Total>;
    outbox: globalThis.Map<bigint, Uint8Array>;
    children: globalThis.Map<string, Ack>;
    nextSeq: bigint;
    confirmWait: number;
    stats: Stats;
}
type Map_<V> = globalThis.Map<string, V>;
export const newState = (): State => ({ pending: new globalThis.Map(), totals: new globalThis.Map(), outbox: new globalThis.Map(), children: new globalThis.Map(), nextSeq: 1n, confirmWait: 0, stats: newStats() });
const copyTotals = (m: Map_<Total>): Map_<Total> => new globalThis.Map([...m].map(([k, t]) => [k, { ...t }]));
export function cloneState(s: State): State {
    return {
        pending: copyTotals(s.pending),
        totals: copyTotals(s.totals),
        outbox: new globalThis.Map(s.outbox),
        children: new globalThis.Map([...s.children].map(([k, a]) => [k, { ...a }])),
        nextSeq: s.nextSeq,
        confirmWait: s.confirmWait,
        stats: { ...s.stats },
    };
}

/** Saturating merge; `stats.saturations` counts each count or sum that hit its bound. */
export function merge(into: Total, delta: Total, stats: Stats): void {
    const count = into.count + delta.count, sum = into.sum + delta.sum;
    if (count > U64_MAX)
        stats.saturations = sat(stats.saturations, 1n);
    if (sum > I64_MAX || sum < I64_MIN)
        stats.saturations = sat(stats.saturations, 1n);
    into.count = count > U64_MAX ? U64_MAX : count;
    into.sum = sum > I64_MAX ? I64_MAX : sum < I64_MIN ? I64_MIN : sum;
}
function entry(m: Map_<Total>, k: string): Total {
    let t = m.get(k);
    if (!t) {
        t = { count: 0n, sum: 0n };
        m.set(k, t);
    }
    return t;
}

export function encodeBatch(rows: ReadonlyMap<string, Total>): Uint8Array {
    const w = new Writer().u64(rows.size);
    for (const s of sortedKeys(rows)) {
        w.bytes(toBytes(s));
        putTotal(w, rows.get(s)!);
    }
    return w.finish();
}
export function decodeBatch(body: Uint8Array): Map_<Total> {
    const r = new Reader(body), n = number(r);
    if (n === 0n || n > BigInt(BATCH_SIZE))
        invalid();
    const rows: Map_<Total> = new globalThis.Map();
    let last: Uint8Array = new Uint8Array();
    for (let i = 0n; i < n; i++) {
        const s = text(r), t = readTotal(r), bytes = toBytes(s);
        if (!seriesOk(s) || compareBytes(bytes, last) <= 0 || t.count === 0n)
            invalid();
        last = bytes;
        rows.set(s, t);
    }
    end(r);
    return rows;
}
export function encodeApply(outbox: ReadonlyMap<bigint, Uint8Array>): Uint8Array {
    const w = new Writer().u64(outbox.size);
    for (const s of sortedSeqs(outbox))
        w.u64(s).bytes(outbox.get(s)!);
    return w.finish();
}
export function decodeApply(body: Uint8Array): globalThis.Map<bigint, Uint8Array> {
    const r = new Reader(body), n = number(r);
    if (n === 0n || n > BigInt(OUTBOX_SIZE))
        invalid();
    const out = new globalThis.Map<bigint, Uint8Array>();
    let last = 0n;
    for (let i = 0n; i < n; i++) {
        const s = number(r);
        if (s <= last || s > I64_MAX)
            invalid();
        last = s;
        const b = r.bytes();
        if (b === undefined)
            invalid();
        decodeBatch(b);
        out.set(s, b.slice());
    }
    end(r);
    return out;
}
/** `read`'s answer for `asked` series: each present (`1`, then its total)
 * or absent (`0`). */
export function decodeReadReply(body: Uint8Array, asked: number): (Total | undefined)[] {
    const r = new Reader(body), out: (Total | undefined)[] = [];
    for (let i = 0; i < asked; i++) {
        const present = number(r);
        if (present > 1n)
            invalid();
        out.push(present === 0n ? undefined : readTotal(r));
    }
    end(r);
    return out;
}
/** `list`'s answer for a `limit`: whether more follow, then the series. */
export function decodeListReply(body: Uint8Array, limit: number): { entries: [string, Total][]; more: boolean } {
    const r = new Reader(body), more = number(r);
    if (more > 1n)
        invalid();
    const n = number(r);
    if (n > BigInt(limit))
        invalid();
    const entries: [string, Total][] = [];
    for (let i = 0n; i < n; i++)
        entries.push([text(r), readTotal(r)]);
    end(r);
    return { entries, more: more === 1n };
}
/** An `add`'s (or `add-durable`'s) amounts: 1 to 64. */
export function decodeAdd(body: Uint8Array): [string, bigint][] {
    const r = new Reader(body), n = number(r);
    if (n === 0n || n > 64n)
        invalid();
    const amounts: [string, bigint][] = [];
    for (let i = 0n; i < n; i++)
        amounts.push([text(r), fromBits(number(r))]);
    end(r);
    return amounts;
}
/** `setup`'s leaf count, unchecked. */
export function decodeSetup(body: Uint8Array): bigint {
    const r = new Reader(body), n = number(r);
    end(r);
    return n;
}
/** `read`'s series names: at most 1,024, each a valid series. */
export function decodeRead(body: Uint8Array): string[] {
    const r = new Reader(body), n = number(r);
    if (n > 1024n)
        invalid();
    const names: string[] = [];
    for (let i = 0n; i < n; i++) {
        const name = text(r);
        if (!seriesOk(name))
            invalid();
        names.push(name);
    }
    end(r);
    return names;
}
/** `list`'s prefix, `after` (empty: from the start) and limit, checked. */
export function decodeList(body: Uint8Array): [string, string, bigint] {
    const r = new Reader(body), prefix = text(r), after = text(r), n = number(r);
    end(r);
    if (toBytes(prefix).length > 128 || /[\x00-\x1f\x7f-\x9f]/.test(prefix) || (after !== "" && !seriesOk(after)) || n < 1n || n > 1024n)
        invalid();
    return [prefix, after, n];
}
/** A call's answer or failure (the text `call` gives) as the client reports
 * it, and whether an add tries the next leaf after it: only when the leaf
 * never ran the add (its queue was full, here or on another node, or a
 * `503` that is not of unknown outcome: the leaf's series were full, or the
 * host refused before the event ran). A call that failed otherwise or timed
 * out may have been applied, so it is never retried. */
export function outcome(address: string, result: { reply: { status: number; body: Uint8Array; headers?: [string, string][] } } | { error: string }): { body?: Uint8Array; error?: AggregateError; next: boolean } {
    if ("error" in result)
        // The host's words for a full queue on this node (`actors.call`).
        return { error: new AggregateError("call", result.error), next: result.error === `call to ${address} failed: callee overloaded` };
    const { status, body, headers } = result.reply;
    // The host's mark on an answer for a request that may have run.
    const unknown = (headers ?? []).some(([k, v]) => k.toLowerCase() === "x-wasmkeep-outcome" && v === "unknown");
    switch (status) {
        case 200:
        case 204: return { body, next: false };
        case 503:
            if (unknown)
                return { error: new AggregateError("call", `aggregate answered 503 of unknown outcome: ${new TextDecoder().decode(body)}`), next: false };
            return { error: new AggregateError("full"), next: true };
        case 400: return { error: new AggregateError("invalid", "invalid aggregation request or reply"), next: false };
        case 403: return { error: new AggregateError("forbidden"), next: false };
        case 409: return { error: new AggregateError("conflict"), next: false };
        // 429: the queue of a leaf on another node was full; never when the
        // host says the outcome is unknown.
        default: return { error: new AggregateError("call", `aggregate answered ${status}: ${new TextDecoder().decode(body)}`), next: status === 429 && !unknown };
    }
}
export function decodeAck(body: Uint8Array): Ack {
    const r = new Reader(body), a = { have: number(r), durable: number(r) };
    end(r);
    if (a.durable > a.have || a.have > I64_MAX)
        invalid();
    return a;
}

export function add(s: State, amounts: ReadonlyArray<readonly [string, bigint]>): void {
    if (amounts.length === 0 || amounts.length > 64 || amounts.some(([k, v]) => !seriesOk(k) || !amountOk(v)))
        invalid();
    const next = copyTotals(s.pending), stats = { ...s.stats };
    for (const [k, v] of amounts)
        merge(entry(next, k), { count: 1n, sum: v }, stats);
    if (next.size > MAX_SERIES)
        throw new AggregateError("full");
    s.pending = next;
    s.stats.saturations = stats.saturations;
}
/** Turns up to 1,024 pending series (in byte order) into the next batch. */
export function seal(s: State): boolean {
    if (s.pending.size === 0 || s.outbox.size >= OUTBOX_SIZE)
        return false;
    if (s.nextSeq >= I64_MAX)
        throw new AggregateError("full");
    const rows: Map_<Total> = new globalThis.Map();
    for (const k of sortedKeys(s.pending).slice(0, BATCH_SIZE))
        rows.set(k, s.pending.get(k)!);
    s.outbox.set(s.nextSeq, encodeBatch(rows));
    s.nextSeq += 1n;
    for (const k of rows.keys())
        s.pending.delete(k);
    return true;
}
/** A child's request. Atomic: on any error the state is unchanged. */
export function apply(s: State, child: string, batches: ReadonlyMap<bigint, Uint8Array>, root: boolean): Ack {
    decodeApply(encodeApply(batches));
    const next = cloneState(s);
    const ack = { ...(next.children.get(child) ?? { have: 0n, durable: 0n }) };
    for (const seq of sortedSeqs(batches)) {
        if (seq <= ack.have) {
            next.stats.repeatsSkipped = sat(next.stats.repeatsSkipped, 1n);
            continue;
        }
        if (seq > ack.have + 1n) {
            next.stats.gaps = sat(next.stats.gaps, 1n);
            next.stats.batchesMissed = sat(next.stats.batchesMissed, seq - ack.have - 1n);
        }
        const rows = root ? next.totals : next.pending;
        for (const [k, t] of decodeBatch(batches.get(seq)!))
            merge(entry(rows, k), t, next.stats);
        if (!root && rows.size > MAX_SERIES)
            throw new AggregateError("full");
        ack.have = seq;
        next.stats.batchesApplied = sat(next.stats.batchesApplied, 1n);
    }
    next.children.set(child, ack);
    Object.assign(s, next);
    return { ...ack };
}
/** After a durable point: every applied batch is in the bucket. */
export function confirmChildren(s: State): void {
    for (const a of s.children.values())
        a.durable = a.have;
}
export function acknowledge(s: State, ack: Ack): void {
    for (const seq of [...s.outbox.keys()])
        if (seq <= ack.durable)
            s.outbox.delete(seq);
}
export function statsOf(s: State, root: boolean): Stats {
    let unconfirmed = 0n;
    for (const a of s.children.values())
        if (a.have - a.durable > unconfirmed)
            unconfirmed = a.have - a.durable;
    return { ...s.stats, children: BigInt(s.children.size), series: BigInt(root ? s.totals.size : s.pending.size), unconfirmed };
}

// ------------------------------------------------------------------- plan

export type Durable = "ready" | "uploading" | "stopped";
export interface FlushPlan {
    seal: boolean;
    send: boolean;
    retry?: number;
    stopped: boolean;
}
export function flushPlan(s: State, parent: boolean, outcome: Durable, now: number): FlushPlan {
    const doSeal = parent && s.pending.size > 0 && s.outbox.size < OUTBOX_SIZE;
    return {
        seal: doSeal,
        send: parent && outcome === "ready" && (doSeal || s.outbox.size > 0),
        retry: outcome === "uploading" ? now + 50 : undefined,
        stopped: outcome === "stopped",
    };
}
/** The alarm an add or apply sets (ms), or undefined to leave `existing` as it
 * is: the flush interval from now, pulling a later alarm (a confirm wait) in,
 * never pushing an earlier one out (#728). */
export function armAt(existing: bigint | null | undefined, now: number, c: Config): number | undefined {
    const at = now + c.flushEveryMs;
    return existing == null || existing > BigInt(at) ? at : undefined;
}
/** The next alarm (ms), or undefined for none. */
export function nextAlarm(s: State, c: Config, now: number, failed: boolean, sealed: boolean): number | undefined {
    let delay: number;
    if (s.stats.reached < s.stats.wanted || (sealed && s.pending.size > 0))
        delay = 0;
    else if (s.pending.size > 0 || failed)
        delay = c.flushEveryMs;
    else if (s.outbox.size > 0) {
        const wait = s.confirmWait === 0 ? Math.min(c.flushEveryMs * 2, 60_000) : s.confirmWait;
        s.confirmWait = Math.min(wait * 2, 60_000);
        return now + wait;
    }
    else {
        s.confirmWait = 0;
        return undefined;
    }
    s.confirmWait = 0;
    return now + delay;
}
/** The root's next step toward `wanted` leaves: split the widest range, lowest first among equals. */
export function split(c: Config, tree: string, map: Map): Change {
    if (map.entries.length === 0 || map.entries.length >= MAX_LEAVES)
        invalid();
    const width = (e: Map["entries"][number]) => (e.hi ?? 1n << 64n) - e.lo;
    let best = map.entries[0];
    for (const e of map.entries)
        if (width(e) > width(best))
            best = e;
    const at = (best.lo + (best.hi ?? 1n << 64n)) / 2n, n = map.entries.length;
    return { kind: "split", lo: best.lo, at, target: leafAddress(c, tree, n), meta: new Uint8Array(), expect: map.version, op: `s${n}` };
}
export { lookupEntry };

// ------------------------------------------------------------------ roles

export type Role = { kind: "leaf"; n: number } | { kind: "middle"; j: number } | { kind: "root" };
export function parseRole(c: Config, class_: string, name: string): { tree: string; role: Role } {
    let tree: string, role: Role;
    if (class_ === c.leafClass) {
        const dot = name.indexOf(".");
        if (dot < 0)
            return invalid();
        tree = name.slice(0, dot);
        role = { kind: "leaf", n: parseIndex(name.slice(dot + 1), 0, MAX_LEAVES) };
    }
    else if (class_ === c.sumClass) {
        const m = name.indexOf(".m");
        if (m >= 0) {
            tree = name.slice(0, m);
            role = { kind: "middle", j: parseIndex(name.slice(m + 2), 1, FAN_IN) };
        }
        else {
            tree = name;
            role = { kind: "root" };
        }
    }
    else
        return invalid();
    if (!nameOk(tree, 48))
        invalid();
    return { tree, role };
}
export function parentOf(c: Config, tree: string, role: Role): string | undefined {
    if (role.kind === "root")
        return undefined;
    if (role.kind === "leaf" && role.n >= FAN_IN)
        return `${c.sumClass}/${tree}.m${Math.floor(role.n / FAN_IN)}`;
    return rootAddress(c, tree);
}
/** Whether `caller` (`tenant/class/name`) is a child this node accepts applies from. */
export function accepts(c: Config, tree: string, role: Role, tenant: string, caller: string): boolean {
    const a = caller.indexOf("/");
    if (a < 0)
        return false;
    const b = caller.indexOf("/", a + 1);
    if (b < 0 || caller.slice(0, a) !== tenant)
        return false;
    let child: { tree: string; role: Role };
    try {
        child = parseRole(c, caller.slice(a + 1, b), caller.slice(b + 1));
    }
    catch {
        return false;
    }
    if (child.tree !== tree)
        return false;
    if (role.kind === "root")
        return (child.role.kind === "leaf" && child.role.n < FAN_IN) || child.role.kind === "middle";
    if (role.kind === "middle")
        return child.role.kind === "leaf" && Math.floor(child.role.n / FAN_IN) === role.j;
    return false;
}
