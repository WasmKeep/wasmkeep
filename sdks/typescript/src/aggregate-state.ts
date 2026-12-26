// Pure aggregation-tree state and v1 framing (ADR 0047), the same bytes and
// the same decisions as the Rust SDK's `aggregate` module. No host imports.
import { Reader, Writer, lossy, toBytes, compareBytes, outcomeUnknown } from "./wire";
import { lookup as lookupEntry, type Map, type Change } from "./directory-state";

export const PREFIX = "/wasmkeep-aggregate/v1/";
export const MAX_SERIES = 16_384;
/** The most series a decoder accepts in one batch (the wire's bound). */
export const BATCH_SIZE = 1024;
/** The most series a node seals into one batch (#728): one batch is what a
 * parent applies in one event. A 0.16.1 QuickJS root applies 128 new
 * series in about 34 M fuel; the seal's own cost bounds it at the child. */
export const SEAL_SIZE = 128;
export const OUTBOX_SIZE = 4;
/** Batches one alarm seals at most: on QuickJS a seal costs about 0.5 M
 * fuel a series (#728). An alarm whose answers freed room in the outbox
 * seals again at once. */
export const SEALS_PER_ALARM = 1;
/** Apply calls one alarm makes at most: one per batch, and one to learn
 * what the parent holds. */
export const MAX_CALLS = OUTBOX_SIZE + 1;
/** A child whose numbers skip this many or more was put back and goes on from the
 * clock, in microseconds: a restore takes at least 31 s. */
const PUT_BACK = 1n << 20n;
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
const CONTROL = /[\x00-\x1f\x7f-\x9f]/;
export function seriesOk(s: string): boolean {
    return s.length > 0 && toBytes(s).length <= 128 && !CONTROL.test(s);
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
let utf8: TextDecoder | undefined;
/** Strict UTF-8, or `invalid`. One decoder for every string: building one
 * per series cost a root's apply more than the series' arithmetic (#728). */
function utf8Text(b: Uint8Array): string {
    try {
        utf8 ??= new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
        return utf8.decode(b);
    }
    catch {
        return invalid();
    }
}
export function text(r: Reader): string {
    const b = r.bytes();
    if (b === undefined)
        return invalid();
    return utf8Text(b);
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

/** UTF-16 code units in code point order (which is UTF-8 byte order): a
 * surrogate sorts above every other unit of the basic plane. */
const rank = (u: number): number => (u >= 0xd800 && u < 0xe000 ? u + 0x2000 : u >= 0xe000 ? u - 0x800 : u);
/** Two strings in UTF-8 byte order, without encoding them. */
export function compareUtf8(a: string, b: string): number {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
        const x = a.charCodeAt(i), y = b.charCodeAt(i);
        if (x !== y)
            return rank(x) - rank(y);
    }
    return a.length - b.length;
}
/** UTF-8 byte order of the keys, as Rust orders a `BTreeMap<String, _>`. */
export function sortedKeys<V>(m: ReadonlyMap<string, V>): string[] {
    return [...m.keys()].sort(compareUtf8);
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
/** A sender's progress, kept after the stats in the meta row's blob (a
 * reader of 0.16.0 stops at the stats): its apply calls that failed in a
 * row, when the parent last confirmed a batch of it (or its outbox was
 * empty), and when it last logged that it is stalled (times in ms; 0 is
 * never); and the last series it sealed, where the next seal starts. */
export interface Progress {
    failedSends: number;
    progressAt: number;
    warnedAt: number;
    cursor: string;
}
export const newProgress = (): Progress => ({ failedSends: 0, progressAt: 0, warnedAt: 0, cursor: "" });
export function encodeMeta(s: Stats, p: Progress): Uint8Array {
    const w = new Writer();
    for (const f of STAT_FIELDS)
        w.u64(s[f]);
    return w.u64(p.failedSends).u64(p.progressAt).u64(p.warnedAt).bytes(toBytes(p.cursor)).finish();
}
export function decodeMeta(body: Uint8Array): { stats: Stats; progress: Progress } {
    const r = new Reader(body), stats = newStats();
    for (const f of STAT_FIELDS)
        stats[f] = number(r);
    // Absent in a row 0.16.0 wrote.
    const [failedSends, progressAt, warnedAt] = [r.u64(), r.u64(), r.u64()].map(v => Number(v ?? 0n));
    const b = r.bytes();
    let cursor = "";
    try {
        cursor = b === undefined ? "" : utf8Text(b);
    }
    catch { /* Start from the first series. */ }
    return { stats, progress: { failedSends, progressAt, warnedAt, cursor } };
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
    progress: Progress;
}
type Map_<V> = globalThis.Map<string, V>;
export const newState = (): State => ({ pending: new globalThis.Map(), totals: new globalThis.Map(), outbox: new globalThis.Map(), children: new globalThis.Map(), nextSeq: 1n, confirmWait: 0, stats: newStats(), progress: newProgress() });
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
        progress: { ...s.progress },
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
        // The name's bytes once: decoded, checked and ordered as they came.
        const bytes = r.bytes();
        if (bytes === undefined)
            invalid();
        const s = utf8Text(bytes), t = readTotal(r);
        if (bytes.length === 0 || bytes.length > 128 || CONTROL.test(s) || compareBytes(bytes, last) <= 0 || t.count === 0n)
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
/** An apply's batches by sequence, each decoded (and so checked). */
export function decodeApply(body: Uint8Array): globalThis.Map<bigint, Uint8Array> {
    const out = splitApply(body);
    for (const b of out.values())
        decodeBatch(b);
    return out;
}
/** An apply's framing: its batches by sequence, in order, not decoded. A
 * node decodes only the batches it has not applied, once each (#728). */
export function splitApply(body: Uint8Array): globalThis.Map<bigint, Uint8Array> {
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
        out.set(s, b);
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
/** Bytes as a string of one code unit each (Latin-1), converted natively
 * 8 KiB at a time. */
function latin1(b: Uint8Array): string {
    let s = "";
    for (let at = 0; at < b.length; at += 8192)
        s += String.fromCharCode.apply(null, b.subarray(at, at + 8192) as unknown as number[]);
    return s;
}
/** Whether every byte is printable ASCII (0x20 to 0x7e): text with no
 * control character, its own UTF-8. Native minimum and maximum over 8 KiB
 * at a time: on QuickJS a regular expression costs about 0.4 K fuel a
 * character (#734). */
function printableAscii(b: Uint8Array): boolean {
    for (let at = 0; at < b.length; at += 8192) {
        const chunk = b.subarray(at, at + 8192) as unknown as number[];
        if (Math.min.apply(null, chunk) < 0x20 || Math.max.apply(null, chunk) > 0x7e)
            return false;
    }
    return true;
}
/** `read`'s series names: at most 1,024, each a valid series (#734). One
 * pass frames them and checks their lengths on the bytes they came as
 * (strict UTF-8 decodes to as many bytes). Names all of printable ASCII,
 * the usual case, become text in one native conversion and are checked in
 * two native passes; others are decoded one by one and tested for control
 * characters. A decoder and `seriesOk` per name (which encodes the name
 * again and runs a regular expression over it) cost a QuickJS root about
 * 0.4 M fuel a long name, most of a read of 1,000. */
export function decodeRead(body: Uint8Array): string[] {
    const n = number(new Reader(body));
    if (n > 1024n)
        invalid();
    const starts: number[] = [], lengths: number[] = [];
    let at = 8, total = 0;
    for (let i = 0; i < Number(n); i++) {
        if (body.length - at < 4)
            invalid();
        const len = ((body[at] << 24) | (body[at + 1] << 16) | (body[at + 2] << 8) | body[at + 3]) >>> 0;
        at += 4;
        if (len === 0 || len > 128 || body.length - at < len)
            invalid();
        starts.push(at);
        lengths.push(len);
        at += len;
        total += len;
    }
    // The bytes after the names are a later version's fields (`end`).
    const packed = new Uint8Array(total);
    let o = 0;
    for (let i = 0; i < starts.length; i++) {
        packed.set(body.subarray(starts[i], starts[i] + lengths[i]), o);
        o += lengths[i];
    }
    const names: string[] = [];
    if (printableAscii(packed)) {
        const text = latin1(packed);
        o = 0;
        for (const len of lengths) {
            names.push(text.slice(o, o + len));
            o += len;
        }
        return names;
    }
    for (let i = 0; i < starts.length; i++)
        names.push(utf8Text(body.subarray(starts[i], starts[i] + lengths[i])));
    // A control character is one code unit: none spans two joined names.
    if (CONTROL.test(names.join("")))
        invalid();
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
    const unknown = outcomeUnknown(headers);
    switch (status) {
        case 200:
        case 204: return { body, next: false };
        case 503:
            if (unknown)
                return { error: new AggregateError("call", `aggregate answered 503 of unknown outcome: ${lossy(body)}`), next: false };
            return { error: new AggregateError("full", lossy(body) || undefined), next: true };
        case 400: return { error: new AggregateError("invalid", lossy(body) || "invalid aggregation request or reply"), next: false };
        case 403: return { error: new AggregateError("forbidden", lossy(body) || undefined), next: false };
        case 409: return { error: new AggregateError("conflict", lossy(body) || undefined), next: false };
        // 429: the queue of a leaf on another node was full; never when the
        // host says the outcome is unknown.
        default: return { error: new AggregateError("call", `aggregate answered ${status}: ${lossy(body)}`), next: status === 429 && !unknown };
    }
}
export function decodeAck(body: Uint8Array): Ack {
    const r = new Reader(body), a = { have: number(r), durable: number(r) };
    end(r);
    if (a.durable > a.have || a.have > I64_MAX)
        invalid();
    return a;
}

/** Adds to `s.pending`, which need hold only the series of `amounts` (a
 * node loads those alone, #728): `others` is how many pending series it
 * does not hold. Atomic: on any error the state is unchanged. */
export function add(s: State, amounts: ReadonlyArray<readonly [string, bigint]>, others = 0): void {
    if (amounts.length === 0 || amounts.length > 64 || amounts.some(([k, v]) => !seriesOk(k) || !amountOk(v)))
        invalid();
    const touched: Map_<Total> = new globalThis.Map(), stats = { ...s.stats };
    for (const [k, v] of amounts) {
        let t = touched.get(k);
        if (!t) {
            const old = s.pending.get(k);
            t = old ? { ...old } : { count: 0n, sum: 0n };
            touched.set(k, t);
        }
        merge(t, { count: 1n, sum: v }, stats);
    }
    let size = others + s.pending.size;
    for (const k of touched.keys())
        if (!s.pending.has(k))
            size++;
    if (size > MAX_SERIES)
        throw new AggregateError("full");
    for (const [k, t] of touched)
        s.pending.set(k, t);
    s.stats.saturations = stats.saturations;
}
/** Pending's names in the order the seals take them: from the first above
 * the cursor (the last name sealed), in byte order, wrapping to the first.
 * So every series is sealed in its turn, whatever its name: from the first
 * name each time, the same names were sealed every cycle and a name late
 * in byte order waited for the adds to stop (#728). */
export function sealOrder(s: State): string[] {
    const keys = sortedKeys(s.pending), c = s.progress.cursor;
    const i = c === "" ? 0 : keys.findIndex(k => compareUtf8(k, c) > 0);
    return i <= 0 ? keys : [...keys.slice(i), ...keys.slice(0, i)];
}
/** Turns up to `SEAL_SIZE` pending series, the next in `sealOrder`, into
 * the next batch (in byte order, as the wire requires). A node loads only
 * the series it can seal, and one more to know some are left (#728). */
export function seal(s: State): boolean {
    return sealFrom(s, sealOrder(s), 0) > 0;
}
/** `seal` of `order` from `at`; how many it took. */
function sealFrom(s: State, order: string[], at: number): number {
    if (at >= order.length || s.outbox.size >= OUTBOX_SIZE)
        return 0;
    if (s.nextSeq >= I64_MAX)
        throw new AggregateError("full");
    const next = order.slice(at, at + SEAL_SIZE), taken = [...next].sort(compareUtf8), w = new Writer().u64(taken.length);
    s.progress.cursor = next[next.length - 1];
    for (const k of taken) {
        w.bytes(toBytes(k));
        putTotal(w, s.pending.get(k)!);
    }
    s.outbox.set(s.nextSeq, w.finish());
    s.nextSeq += 1n;
    for (const k of taken)
        s.pending.delete(k);
    return taken.length;
}
/** Seals up to `SEALS_PER_ALARM` batches, while the outbox has room and
 * something is pending, under one durable point; how many batches. */
export function sealAll(s: State): number {
    const order = sealOrder(s);
    let n = 0;
    for (let at = 0, took; n < SEALS_PER_ALARM && (took = sealFrom(s, order, at)) > 0; at += took)
        n++;
    return n;
}
/** A child's batches by sequence, in order: those it holds already
 * (`undefined`, never decoded), and the others decoded, each once. */
export type Incoming = globalThis.Map<bigint, Map_<Total> | undefined>;
export function incoming(s: State, child: string, batches: ReadonlyMap<bigint, Uint8Array>): Incoming {
    const have = s.children.get(child)?.have ?? 0n, out: Incoming = new globalThis.Map();
    for (const seq of sortedSeqs(batches))
        out.set(seq, seq <= have ? undefined : decodeBatch(batches.get(seq)!));
    return out;
}
/** A child's request. Atomic: on any error the state is unchanged. A batch
 * the child sent before and this node applied is skipped without being
 * decoded. */
export function apply(s: State, child: string, batches: ReadonlyMap<bigint, Uint8Array>, root: boolean, others = 0): Ack {
    if (batches.size === 0 || batches.size > OUTBOX_SIZE)
        invalid();
    return applyIncoming(s, child, incoming(s, child, batches), root, others);
}
/** `apply`, the batches decoded (`incoming`). On a middle, `s.pending`
 * need hold only the series of those batches: `others` is how many
 * pending series it does not hold. */
export function applyIncoming(s: State, child: string, batches: Incoming, root: boolean, others = 0): Ack {
    const next = cloneState(s);
    const ack = { ...(next.children.get(child) ?? { have: 0n, durable: 0n }) };
    for (const [seq, decoded] of batches) {
        if (seq <= ack.have) {
            next.stats.repeatsSkipped = sat(next.stats.repeatsSkipped, 1n);
            continue;
        }
        if (seq > ack.have + 1n) {
            next.stats.gaps = sat(next.stats.gaps, 1n);
            // A child that was put back goes on from the clock, and nobody knows
            // how many of its batches are missing.
            const missed = seq - ack.have - 1n;
            if (missed < PUT_BACK)
                next.stats.batchesMissed = sat(next.stats.batchesMissed, missed);
        }
        if (decoded === undefined)
            invalid();
        const rows = root ? next.totals : next.pending;
        for (const [k, t] of decoded)
            merge(entry(rows, k), t, next.stats);
        if (!root && others + rows.size > MAX_SERIES)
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
/** A parent's answer: the batches at or below `durable` are deleted. When
 * any is, the parent is confirming again, and the confirm wait starts over
 * (under steady adds it otherwise climbed to 60 s, #728). */
export function acknowledge(s: State, ack: Ack, now = 0): void {
    let deleted = false;
    for (const seq of [...s.outbox.keys()])
        if (seq <= ack.durable) {
            s.outbox.delete(seq);
            deleted = true;
        }
    if (deleted) {
        s.confirmWait = 0;
        s.progress.progressAt = now;
    }
}
/** The sequences of the next apply call, or undefined for none. `held` is
 * the `have` the parent last answered in this alarm (undefined before the
 * first answer). The first call carries the oldest batch alone; each next
 * one the outbox up to the first batch the parent does not hold. The
 * batches before it are repeats the parent skips without decoding them,
 * but a parent that lost them since (its node died and its plain commits
 * with it) applies them again, in order, so no batch is ever skipped
 * (#728). */
export function nextApply(outbox: ReadonlyMap<bigint, Uint8Array>, held: bigint | undefined): bigint[] | undefined {
    const seqs = sortedSeqs(outbox);
    if (seqs.length === 0)
        return undefined;
    if (held === undefined)
        return [seqs[0]];
    const i = seqs.findIndex(seq => seq > held);
    return i < 0 ? undefined : seqs.slice(0, i + 1);
}
/** One alarm's sends: `nextApply`'s calls, at most `MAX_CALLS`, each
 * `deliver`ed (its answer, or undefined when the call failed). Stops at the
 * first failure: a later batch must never reach the parent before an
 * earlier one. The sequences of each call made, and whether one failed. */
export function sendBatches(s: State, deliver: (batches: globalThis.Map<bigint, Uint8Array>) => Ack | undefined, now = 0): { calls: bigint[][]; failed: boolean } {
    const calls: bigint[][] = [];
    let held: bigint | undefined, failed = false;
    for (let seqs = nextApply(s.outbox, held); seqs !== undefined && calls.length < MAX_CALLS; seqs = nextApply(s.outbox, held)) {
        calls.push(seqs);
        const ack = deliver(new globalThis.Map(seqs.map(seq => [seq, s.outbox.get(seq)!])));
        if (ack === undefined) {
            failed = true;
            break;
        }
        acknowledge(s, ack, now);
        // The parent holds what it was sent, or more; anything else (a
        // parent behind its own answer) waits for the next alarm.
        if (ack.have < seqs[seqs.length - 1])
            break;
        held = ack.have;
    }
    if (failed)
        s.progress.failedSends = Math.min(s.progress.failedSends + 1, 1_000_000);
    else if (calls.length > 0)
        s.progress.failedSends = 0;
    return { calls, failed };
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
export function nextAlarm(s: State, c: Config, now: number, failed: boolean, sealed: boolean, freed = false): number | undefined {
    let delay: number;
    // Rows pending and room in the outbox, after a seal or an answer that
    // made room (`freed`): seal again at once. A full outbox waits for its
    // parent's confirmation (#728).
    if (failed)
        delay = c.flushEveryMs;
    else if (s.stats.reached < s.stats.wanted || ((sealed || freed) && s.pending.size > 0 && s.outbox.size < OUTBOX_SIZE))
        delay = 0;
    else if (s.pending.size > 0)
        delay = c.flushEveryMs;
    else if (s.outbox.size > 0) {
        // The wait backs off for an outbox that does not change; a new
        // batch starts it over, as a confirmation does (#728).
        const wait = s.confirmWait === 0 || sealed ? Math.min(c.flushEveryMs * 2, 60_000) : s.confirmWait;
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
/** Flush intervals without a confirmation after which a sender with
 * batches waiting is stalled. */
export const STALLED_FLUSHES = 10;
/** Whether this sender's parent has stopped taking its batches: five sends
 * in a row failed, or no batch was confirmed for `STALLED_FLUSHES` flush
 * intervals while some waited (#728). */
export function stalled(s: State, c: Config, now: number): boolean {
    const p = s.progress;
    return s.outbox.size > 0 && (p.failedSends >= 5 || (p.progressAt > 0 && now - p.progressAt >= STALLED_FLUSHES * c.flushEveryMs));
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
