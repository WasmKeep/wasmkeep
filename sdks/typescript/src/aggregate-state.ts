// Pure aggregation-tree state and v1 framing (ADR 0047), the same bytes and
// the same decisions as the Rust SDK's `aggregate` module. No host imports.
import { Reader, lossy, toBytes, outcomeUnknown } from "./wire";

export const PREFIX = "/wasmkeep-aggregate/v1/";
export const MAX_LEAVES = 4096;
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
export function decodeStats(body: Uint8Array): Stats {
    const r = new Reader(body), s = newStats();
    for (const f of STAT_FIELDS)
        s[f] = number(r);
    end(r);
    return s;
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
