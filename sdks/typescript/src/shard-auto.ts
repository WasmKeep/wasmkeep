/** A map that reshards itself, by size (ADR 0049, amendment of 2026-12-18):
 * the policy, its wire, and its decision as pure functions, shared with the
 * Rust SDK through `policy-vectors.txt`. The keeper that runs the policy is
 * the Rust SDK's in this release; `Admin.auto` reaches any keeper that has
 * it, and a keeper without it is read as off. */
import { Reader, Writer, toBytes } from './wire';
import { ShardError, invalid } from './shard-state';
import type { Keep } from './directory-state';

/** The least and greatest interval, and the least `splitAbove`, that
 * `Admin.auto` accepts. */
export const MIN_INTERVAL_MS = 60_000n;
export const MAX_INTERVAL_MS = 3_600_000n;
export const MIN_SPLIT_ABOVE = 1n << 20n;
const MAX_ENTRIES = 64n;

/** The policy (A2). `minShards` and `maxNumbers` 0 ask for the keeper's
 * defaults: the map's entry count, and four times `maxShards`. */
export interface Policy {
    intervalMs: bigint;
    splitAbove: bigint;
    mergeBelow: bigint;
    mergeAfter: bigint;
    gapMs: bigint;
    maxShards: bigint;
    minShards: bigint;
    reopenLimit: bigint;
    maxNumbers: bigint;
}
export function defaultPolicy(): Policy {
    return { intervalMs: 300_000n, splitAbove: 64n << 20n, mergeBelow: 16n << 20n, mergeAfter: 6n, gapMs: 600_000n, maxShards: 64n, minShards: 0n, reopenLimit: 3n, maxNumbers: 0n };
}
const FIELDS = ['intervalMs', 'splitAbove', 'mergeBelow', 'mergeAfter', 'gapMs', 'maxShards', 'minShards', 'reopenLimit', 'maxNumbers'] as const;
function putPolicy(w: Writer, p: Policy): void { for (const f of FIELDS) w.u64(p[f]); }
function getPolicy(r: Reader): Policy {
    const p = {} as Policy;
    for (const f of FIELDS) p[f] = r.u64() ?? invalid();
    return p;
}
/** The bounds that hold for any policy: none flaps when `mergeBelow` is at
 * most half of `splitAbove`. Returns why not, or undefined. */
export function policyShape(p: Policy): string | undefined {
    if (p.splitAbove === 0n || p.mergeBelow > p.splitAbove / 2n)
        return 'merge_below must be at most half of split_above';
    if (p.mergeAfter === 0n || p.reopenLimit === 0n || p.intervalMs === 0n)
        return 'merge_after, reopen_limit and interval must be above 0';
    if (p.gapMs < p.intervalMs)
        return 'gap must be at least one interval';
    if (p.maxShards === 0n || p.maxShards > MAX_ENTRIES)
        return `max_shards must be 1 to ${MAX_ENTRIES}`;
    if (p.minShards > p.maxShards)
        return 'min_shards must be at most max_shards';
    if (p.maxNumbers !== 0n && p.maxNumbers < p.maxShards)
        return 'max_numbers must be at least max_shards';
    return undefined;
}
/** `policyShape` and the floors `Admin.auto` asks for. */
export function policyCheck(p: Policy): string | undefined {
    const shape = policyShape(p);
    if (shape)
        return shape;
    if (p.intervalMs < MIN_INTERVAL_MS || p.intervalMs > MAX_INTERVAL_MS)
        return 'interval must be 1 min to 1 h';
    if (p.splitAbove < MIN_SPLIT_ABOVE)
        return 'split_above must be at least 1 MiB';
    return undefined;
}
/** `auto`'s request: a policy, or off. */
export function encodeAuto(p?: Policy): Uint8Array {
    const w = new Writer();
    if (p === undefined)
        w.u64(0n);
    else {
        w.u64(1n);
        putPolicy(w, p);
    }
    return w.finish();
}

/** The policy's state (A4). */
export type AutoState = { state: 'off' } | { state: 'on' } | { state: 'stopped'; reason: string; line: string; at: bigint };
/** The keeper's `policy` answer: what `Admin.summary()` reports as `auto`. */
export interface AutoStatus {
    state: AutoState;
    policy?: Policy;
    /** When the last reading ran (0: never), and what it found. */
    lastAt: bigint;
    found: string;
}
export function autoOff(): AutoStatus { return { state: { state: 'off' }, lastAt: 0n, found: '' }; }
const dec = new TextDecoder('utf-8', { fatal: true });
function str(r: Reader): string { return dec.decode(r.bytes() ?? invalid()); }
export function decodeAutoStatus(body: Uint8Array): AutoStatus {
    const r = new Reader(body);
    const s = r.u64() ?? invalid(), reason = str(r), line = str(r), at = r.u64() ?? invalid();
    const state: AutoState = s === 0n ? { state: 'off' } : s === 1n ? { state: 'on' } : s === 2n ? { state: 'stopped', reason, line, at } : invalid();
    const has = r.u64() ?? invalid();
    const policy = has === 0n ? undefined : has === 1n ? getPolicy(r) : invalid();
    return { state, policy, lastAt: r.u64() ?? invalid(), found: str(r) };
}
export function encodeAutoStatus(s: AutoStatus): Uint8Array {
    const w = new Writer();
    if (s.state.state === 'stopped')
        w.u64(2n).bytes(toBytes(s.state.reason)).bytes(toBytes(s.state.line)).u64(s.state.at);
    else
        w.u64(s.state.state === 'on' ? 1n : 0n).bytes(new Uint8Array()).bytes(new Uint8Array()).u64(0n);
    if (s.policy === undefined)
        w.u64(0n);
    else {
        w.u64(1n);
        putPolicy(w, s.policy);
    }
    return w.u64(s.lastAt).bytes(toBytes(s.found)).finish();
}

/** One entry of the map with the bytes its shard serves for it. */
export interface Sized { lo: bigint; hi?: bigint; shard: string; bytes: bigint }
/** For how many readings in a row two neighbours stayed small together. */
export interface PairCount { left: bigint; right: bigint; leftShard: string; rightShard: string; readings: bigint }
export type Decision = { kind: 'idle' } | { kind: 'gap' } | { kind: 'at max' }
    | { kind: 'split'; shard: string; lo: bigint; hi?: bigint }
    | { kind: 'merge'; shard: string; lo: bigint; hi?: bigint; keep: Keep };
export function decisionText(d: Decision): string {
    switch (d.kind) {
        case 'split': return `split ${d.shard} ${d.lo.toString(16)}`;
        case 'merge': return `merge ${d.shard} ${d.lo.toString(16)} ${d.keep}`;
        default: return d.kind;
    }
}
const samePair = (c: PairCount, a: Sized, b: Sized) => c.left === a.lo && c.right === b.lo && c.leftShard === a.shard && c.rightShard === b.shard;
/** The counts after a reading: a pair of two shards under `mergeBelow`
 * together counts one more reading, any other is dropped. */
export function nextCounts(prev: PairCount[], entries: Sized[], mergeBelow: bigint): PairCount[] {
    const out: PairCount[] = [];
    for (let i = 0; i + 1 < entries.length; i++) {
        const a = entries[i], b = entries[i + 1];
        if (a.shard === b.shard || a.bytes + b.bytes >= mergeBelow)
            continue;
        const before = prev.find(c => samePair(c, a, b))?.readings ?? 0n;
        out.push({ left: a.lo, right: b.lo, leftShard: a.shard, rightShard: b.shard, readings: before + 1n });
    }
    return out;
}
/** A3, step 5: a split before a merge, at most one change, nothing within
 * `gapMs` of the last change's end. */
export function decide(p: Policy, entries: Sized[], counts: PairCount[], now: bigint, lastEnd?: bigint): Decision {
    if (lastEnd !== undefined && now < lastEnd + p.gapMs)
        return { kind: 'gap' };
    const n = BigInt(entries.length);
    let big: Sized | undefined;
    for (const e of entries)
        if (e.bytes > p.splitAbove && (big === undefined || e.bytes > big.bytes))
            big = e;
    if (big) {
        if (n >= p.maxShards)
            return { kind: 'at max' };
        return { kind: 'split', shard: big.shard, lo: big.lo, hi: big.hi };
    }
    if (n <= p.minShards)
        return { kind: 'idle' };
    let best: [bigint, number] | undefined;
    for (let i = 0; i + 1 < entries.length; i++) {
        const a = entries[i], b = entries[i + 1];
        if (!counts.some(c => samePair(c, a, b) && c.readings >= p.mergeAfter))
            continue;
        const sum = a.bytes + b.bytes;
        if (best === undefined || sum < best[0])
            best = [sum, i];
    }
    if (best === undefined)
        return { kind: 'idle' };
    const a = entries[best[1]], b = entries[best[1] + 1];
    return a.bytes <= b.bytes
        ? { kind: 'merge', shard: a.shard, lo: a.lo, hi: a.hi, keep: 'right' }
        : { kind: 'merge', shard: b.shard, lo: b.lo, hi: b.hi, keep: 'left' };
}
/** The point a split of an entry from `lo` cuts at, from the bytes per
 * occupied point in order; undefined when every row is at one point. */
export function middleOf(points: [bigint, bigint][], lo: bigint): bigint | undefined {
    if (points.length === 0)
        return undefined;
    const first = points[0][0], last = points[points.length - 1][0];
    if (first === last)
        return undefined;
    const total = points.reduce((s, p) => s + p[1], 0n);
    let below = 0n;
    for (const [point, bytes] of points) {
        below += bytes;
        if (below * 2n >= total) {
            const at = point + 1n <= last ? point + 1n : last;
            return at > lo ? at : undefined;
        }
    }
    return last;
}
/** Throws `invalid` for a policy out of its bounds. */
export function checkPolicy(p: Policy): void {
    const why = policyCheck(p);
    if (why)
        throw new ShardError('invalid', why);
}
