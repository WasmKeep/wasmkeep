/** A map that reshards itself, by size (ADR 0049, amendment of 2026-12-18): the policy and
 * its wire. The keeper runs it; one from before it is read as off. */
import { Reader, Writer } from './wire';
import { ShardError, invalid } from './shard-state';
import { MAX_ENTRIES } from './directory-state';

/** The least and greatest interval, and the least `splitAbove`, that
 * `Admin.auto` accepts. */
export const MIN_INTERVAL_MS = 60_000n;
export const MAX_INTERVAL_MS = 3_600_000n;
export const MIN_SPLIT_ABOVE = 1n << 20n;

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
    if (p.maxShards === 0n || p.maxShards > BigInt(MAX_ENTRIES))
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
const dec = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
function str(r: Reader): string { return dec.decode(r.bytes() ?? invalid()); }
export function decodeAutoStatus(body: Uint8Array): AutoStatus {
    const r = new Reader(body);
    const s = r.u64() ?? invalid(), reason = str(r), line = str(r), at = r.u64() ?? invalid();
    const state: AutoState = s === 0n ? { state: 'off' } : s === 1n ? { state: 'on' } : s === 2n ? { state: 'stopped', reason, line, at } : invalid();
    const has = r.u64() ?? invalid();
    const policy = has === 0n ? undefined : has === 1n ? getPolicy(r) : invalid();
    return { state, policy, lastAt: r.u64() ?? invalid(), found: str(r) };
}
/** Throws `invalid` for a policy out of its bounds. */
export function checkPolicy(p: Policy): void {
    const why = policyCheck(p);
    if (why)
        throw new ShardError('invalid', why);
}
