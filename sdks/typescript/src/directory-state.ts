// Pure directory state and v1 framing, shared semantically with Rust.
import { Reader, Writer, toBytes, toU64 } from "./wire";
export const MAX_ENTRIES = 4096, MAX_META = 1024;
export const PREFIX = "/wasmkeep-directory/v1/";
/** A half-open range; absent hi means 2^64. All integers stay exact. */
export interface Entry {
    lo: bigint;
    hi?: bigint;
    target: string;
    version: bigint;
    meta: Uint8Array;
}
export interface Map {
    version: bigint;
    entries: Entry[];
}
export type Keep = "left" | "right";
export type Change = ({
    kind: "split";
    lo: bigint;
    at: bigint;
    target: string;
    meta: Uint8Array;
} | {
    kind: "merge";
    lo: bigint;
    keep: Keep;
}) & {
    expect: bigint;
    op: string;
};
export class DirectoryError extends Error {
    /** What the directory said, or why its answer cannot be read. */
    constructor(readonly status: number, readonly detail: string, readonly version?: bigint) { super(`directory ${status}: ${detail}`); this.name = "DirectoryError"; }
}
export function invalid(): never { throw new DirectoryError(400, "invalid directory request or reply"); }
export function targetMeta(target: string, meta: Uint8Array): void {
    const slash = target.indexOf("/");
    if (slash < 1 || slash === target.length - 1 || toBytes(target).length > 1024 || /[\x00-\x1f\x7f-\x9f]/.test(target) || meta.length > MAX_META)
        invalid();
}
export function point(key: string | Uint8Array): bigint {
    let h = 0xcbf29ce484222325n;
    for (const b of toBytes(key))
        h = BigInt.asUintN(64, (h ^ BigInt(b)) * 0x100000001b3n);
    h ^= h >> 33n;
    h = BigInt.asUintN(64, h * 0xff51afd7ed558ccdn);
    h ^= h >> 33n;
    h = BigInt.asUintN(64, h * 0xc4ceb9fe1a85ec53n);
    return h ^ (h >> 33n);
}
export function lookup(map: Map, p: bigint): Entry {
    toU64(p);
    const e = map.entries.find(e => e.lo <= p && (e.hi === undefined || p < e.hi));
    if (!e)
        return invalid();
    return e;
}
export function number(r: Reader): bigint { const n = r.u64(); if (n === undefined)
    return invalid(); return n; }
export function bytes(r: Reader): Uint8Array { const b = r.bytes(); if (b === undefined)
    return invalid(); return b; }
export function text(r: Reader): string {
    try {
        return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes(r));
    }
    catch {
        return invalid();
    }
}
export function end(r: Reader): void { if (!r.isEmpty())
    invalid(); }
export function readEntry(r: Reader): Entry {
    const lo = number(r), has = number(r), upper = number(r);
    if (!((has === 0n && upper === 0n) || (has === 1n && upper > lo)))
        invalid();
    const target = text(r), version = number(r), meta = bytes(r);
    targetMeta(target, meta);
    return { lo, hi: has === 1n ? upper : undefined, target, version, meta };
}
export function decodeMap(body: Uint8Array): Map {
    const r = new Reader(body), version = number(r), count = number(r);
    if (count === 0n || count > BigInt(MAX_ENTRIES) || version === 0n || version > 0x7fffffffffffffffn)
        invalid();
    const entries: Entry[] = [];
    for (let i = 0n; i < count; i++)
        entries.push(readEntry(r));
    end(r);
    if (entries[0].lo !== 0n || entries.at(-1)!.hi !== undefined || entries.some((e, i) => e.version === 0n || e.version > version || (i > 0 && entries[i - 1].hi !== e.lo)))
        invalid();
    return { version, entries };
}
export function encodeChange(c: Change): Uint8Array {
    const w = new Writer().u64(c.lo);
    if (c.kind === "split")
        w.u64(c.at).bytes(toBytes(c.target)).bytes(c.meta);
    else {
        if (c.keep !== "left" && c.keep !== "right")
            invalid();
        w.u64(c.keep === "right" ? 1 : 0);
    }
    return w.u64(c.expect).bytes(toBytes(c.op)).finish();
}
