/** Pure ownership rules, scheduling and v1 wire format (ADR 0049). */
import { Reader, Writer, toBytes, toU64 } from './wire';
import { MAX_ENTRIES, type Map, type Keep } from './directory-state';
export const PREFIX = '/wasmkeep-shard/v1/';
export const MAX_SHAPE = MAX_ENTRIES, CLOSED_DELAY_MS = 50n, RETRY_FOR_MS = 10000;
export const U64_MAX = (1n << 64n) - 1n;
export type ErrorKind = 'closed' | 'not-built' | 'busy' | 'refused' | 'forbidden' | 'conflict' | 'invalid' | 'storage' | 'call';
export class ShardError extends Error {
    constructor(readonly kind: ErrorKind, message = kind as string) { super(message); this.name = 'ShardError'; }
}
export function invalid(): never { throw new ShardError('invalid', 'invalid shard request or reply'); }
export const eq = (a: Uint8Array, b: Uint8Array): boolean => a.length === b.length && a.every((v, i) => v === b[i]);
export const sat = (n: bigint): bigint => n > U64_MAX ? U64_MAX : n < 0n ? 0n : n;
export type State = 'serving' | 'closed' | 'incoming' | 'aside';
export type Bounds = [
    bigint,
    bigint | undefined
];
export type Answer = {
    kind: 'serve';
} | {
    kind: 'moved';
    version: bigint;
    /** The shard the range went to, when the refusal names it (advice). */
    hint?: string;
} | {
    kind: 'closed';
    delayMs: bigint;
};
export function coversOnce(ranges: Bounds[]): boolean {
    let next: bigint | undefined = 0n;
    for (const [lo, hi] of ranges.slice().sort((a, b) => a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)) {
        if (next !== lo || (hi !== undefined && hi <= lo))
            return false;
        next = hi;
    }
    return next === undefined;
}
/** The request header with which a caller asks a shard to name, in a
 * `409 moved`, the shard the range went to (the hint). Without it a shard
 * never writes the hint: a caller of an SDK before 0.16 reads any byte after
 * the version as a malformed refusal. */
export const HINT_HEADER = 'x-wasmkeep-shard-hint';
/** The response header with which a shard names, on every key request it
 * served (never on a refusal), the map version of the range that served it,
 * from its own rows in the same event. A response header, not a byte of the
 * `v1` body: a caller of any release ignores it; a shard before 0.16.1 sends
 * none. Outside the host's `x-wasmkeep-` range, which a call's answer drops. */
export const VERSION_HEADER = 'wasmkeep-shard-version';
/** Reads a refusal from a shard's answer, with the hint of a `409 moved`
 * when it carries one. A `409` or `503` without the shard's tag (a key-value
 * conflict, a host's own `503`) is not one. Bytes after the fields this
 * version knows are ignored, and a hint that is empty, cut off or not text
 * is no hint. */
export function parseRefusal(status: number, body: Uint8Array): Answer | undefined {
    const r = new Reader(body), tag = r.bytes(), n = r.u64();
    if (!tag || n === undefined)
        return undefined;
    if (status === 409 && eq(tag, toBytes('moved'))) {
        const h = r.bytes();
        let hint: string | undefined;
        if (h !== undefined && h.length > 0)
            try {
                hint = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(h);
            }
            catch {
                hint = undefined;
            }
        return hint === undefined ? { kind: 'moved', version: n } : { kind: 'moved', version: n, hint };
    }
    if (status === 503 && eq(tag, toBytes('closed')))
        return { kind: 'closed', delayMs: n };
    return undefined;
}
/** Whether a caller goes to the shard a `409 moved` from `refusedBy` names:
 * another shard of the same map. The hint is advice; that shard checks its
 * own rows as for any request. */
export function followsHint(names: Names, refusedBy: string, hint: string): boolean {
    return hint !== refusedBy && names.shardNumber(hint) !== undefined;
}
export function checkShape(n: bigint | number): bigint { const v = toU64(n); if (v < 1n || v > BigInt(MAX_SHAPE))
    invalid(); return v; }
export function shapeShard(n: bigint | number, p: bigint): bigint {
    const count = checkShape(n);
    toU64(p);
    let owner = 0n;
    for (let j = 0n; j < 63n; j++) {
        const i = j === 0n ? 0n : p >> (64n - j), cut = (1n << j) + i;
        if (cut >= count)
            break;
        if (((p >> (63n - j)) & 1n) === 1n)
            owner = cut;
    }
    return owner;
}
export function widestCut(map: Map): [
    bigint,
    bigint
] | undefined {
    const width = (e: Map['entries'][number]) => (e.hi ?? 1n << 64n) - e.lo;
    const e = map.entries.filter(e => width(e) >= 2n).sort((a, b) => width(a) === width(b) ? (a.lo < b.lo ? -1 : 1) : width(a) > width(b) ? -1 : 1)[0];
    return e && [e.lo, (e.lo + (e.hi ?? 1n << 64n)) / 2n];
}
const mapOk = (s: string) => /^[a-z0-9_-]{1,48}$/.test(s);
const classOk = (s: string) => !!s && toBytes(s).length <= 256 && !/[\/\x00-\x1f\x7f-\x9f]/.test(s);
function parseNumber(s: string): bigint | undefined { if (!/^(0|[1-9][0-9]*)$/.test(s))
    return; const n = BigInt(s); return n <= 0x7fffffffffffffffn ? n : undefined; }
export class Names {
    constructor(readonly className: string, readonly map: string, readonly directoryClass = 'directory') { }
    withDirectoryClass(c: string): Names { return new Names(this.className, this.map, c); }
    validate(): void { if (!mapOk(this.map) || !classOk(this.className) || !classOk(this.directoryClass))
        invalid(); }
    shard(n: bigint | number): string { return `${this.className}/${this.map}.${n}`; }
    keeper(): string { return `${this.className}/${this.map}`; }
    directory(): string { return `${this.directoryClass}/shard:${this.map}`; }
    /** The one actor that checks and repairs this map. */
    operator(): string { return `operator/${this.map}`; }
    shardNumber(address: string): bigint | undefined { const prefix = `${this.keeper()}.`; return address.startsWith(prefix) ? parseNumber(address.slice(prefix.length)) : undefined; }
}
export type Route = {
    kind: 'shape';
    count: number | bigint;
} | {
    kind: 'snapshot';
    map: Map;
} | {
    kind: 'directory';
};
/** A split moves `[at, hi)` of an entry to a new shard; a merge moves a
 * whole entry to its neighbour. A move, which only a repair starts or takes
 * over (ADR 0049, section 9), gives `[lo, hi)` to the shard the map already
 * names for it: the steps of a change without the directory's, taken while
 * the map is held. */
export type Kind = {
    kind: 'split';
    at: bigint;
} | {
    kind: 'merge';
    keep: Keep;
} | {
    kind: 'move';
};
export const num = (r: Reader): bigint => r.u64() ?? invalid();
export const bytes = (r: Reader): Uint8Array => r.bytes() ?? invalid();
export function text(r: Reader): string { try {
    return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes(r));
}
catch {
    return invalid();
} }
/** The end of the fields a `v1` decoder knows. The bytes after them are a
 * later version's optional fields and are ignored (ADR 0049, section 10):
 * never read as items or as other fields. A body cut short has already
 * failed in the field it ended in. */
export function end(_r: Reader): void { /* Trailing bytes are ignored. */ }
export function putHi(w: Writer, hi?: bigint): Writer { return w.u64(hi === undefined ? 0 : 1).u64(hi ?? 0n); }
export function getHi(r: Reader, lo: bigint): bigint | undefined { const has = num(r), hi = num(r); if (has === 0n && hi === 0n)
    return; if (has === 1n && hi > lo)
    return hi; return invalid(); }
export interface Ask {
    lo: bigint;
    hi?: bigint;
    kind: Kind;
}
export function encodeAsk(a: Ask, w = new Writer()): Writer { putHi(w.u64(a.lo), a.hi); return a.kind.kind === 'split' ? w.u64(0).u64(a.kind.at) : a.kind.kind === 'merge' ? w.u64(1).u64(a.kind.keep === 'right' ? 1 : 0) : w.u64(2).u64(0); }
export interface ChangeStatus {
    source: boolean;
    op?: bigint;
    request: Uint8Array;
    step: string;
    round: bigint;
    lo: bigint;
    hi?: bigint;
    peer: string;
    delta: bigint;
    stalled: boolean;
    closedMs: bigint;
    reopenings: bigint;
    pages: bigint;
}
export interface ShardStatus {
    change?: ChangeStatus;
    outcomes: [
        Uint8Array,
        bigint | undefined,
        string
    ][];
}
const opt = (n: bigint): bigint | undefined => n === 0n ? undefined : n - 1n;
export function decodeShardStatus(body: Uint8Array): ShardStatus {
    const r = new Reader(body), has = num(r);
    let change: ChangeStatus | undefined;
    if (has === 1n) {
        const source = num(r) === 1n, op = opt(num(r)), request = bytes(r), step = text(r), round = num(r), lo = num(r), hi = getHi(r, lo);
        change = { source, op, request, step, round, lo, hi, peer: text(r), delta: num(r), stalled: num(r) === 1n, closedMs: num(r), reopenings: num(r), pages: num(r) };
    }
    else if (has !== 0n)
        invalid();
    // At most the 16 a shard lists are read; any after them are trailing bytes.
    const count = num(r), outcomes: ShardStatus['outcomes'] = [];
    for (let i = 0n; i < count && i < 16n; i++)
        outcomes.push([bytes(r), opt(num(r)), text(r)]);
    end(r);
    return { change, outcomes };
}
export interface Granted {
    op: bigint;
    source: string;
    target: string;
    state: string;
    begun: bigint;
    ended?: bigint;
}
/** A change that the map holds and that has not ended (ADR 0058): the range
 * that it gave, and its two shards. */
export interface OpenChange {
    op: bigint;
    lo: bigint;
    hi: bigint | undefined;
    source: string;
    target: string;
}
/** What the map notes of its last change: it has ended, it runs, or nobody
 * knows. `older`: the directory, or the keeper, is from before the note. */
export type Note = {
    kind: 'ended';
} | {
    kind: 'open';
    change: OpenChange;
} | {
    kind: 'unknown';
    op: bigint | undefined;
} | {
    kind: 'older';
};
function getOpen(r: Reader): OpenChange { const op = num(r), lo = num(r), hi = num(r); return { op, lo, hi: hi > 0n ? hi : undefined, source: text(r), target: text(r) }; }
/** Rows of a shard that an operator has accepted to leave behind: which
 * shard, beside which, the incarnation of both, and exactly which rows. */
export interface Accepted {
    shard: bigint;
    of: string | undefined;
    lo: bigint;
    hi: bigint | undefined;
    named: bigint;
    namedOf: string | undefined;
    /** How many keys the named shard does not have, has under a lower version, or
     * under the same with another value. */
    gone: bigint;
    older: bigint;
    other: bigint;
    /** The highest version among them. */
    latest: bigint;
    /** Over every key that differs, with both versions: another set of them has
     * another number. Absent from a shard of 0.19. */
    digest: [bigint, bigint] | undefined;
    /** The map's version as it was read with it. A repair's own steps move it, so
     * what was accepted does not depend on it. */
    map: bigint;
    /** The incarnations of the keeper and of the directory. */
    keeperOf: string | undefined;
    directoryOf: string | undefined;
    /** The moment for which a row counted as expired or not, in ms since the epoch.
     * What was accepted is compared for the same moment again. */
    at: bigint;
    /** The shard serves this range, by another map than the one that is there now, and
     * the keeper is not confirmed yet: the repair takes the range from it, also if no
     * row differs. Mostly the directory was put back. */
    serves: boolean;
}
/** The tag of a list as a keeper of 0.20 has it. */
export const ACCEPTED_TAG = 'wk-accepted:2';
export interface KeeperStatus {
    current?: Granted;
    lastEnded: bigint;
    changes: Granted[];
    /** What a keeper of 0.19 says besides (ADR 0058); absent from one before.
     * `unconfirmed`: it or its directory was put back, and a repair confirms it. */
    unconfirmed?: boolean;
    note?: Note;
    /** The incarnation of the directory, and the keeper's own. */
    directory?: string;
    incarnation?: string;
    accepted?: Accepted[];
    /** The release of its SDK: 20 for 0.20. Absent before that. */
    sdk?: bigint;
}
function getGranted(r: Reader): Granted { return { op: num(r), source: text(r), target: text(r), state: text(r), begun: num(r), ended: opt(num(r)) }; }
export function decodeKeeperStatus(body: Uint8Array): KeeperStatus {
    const r = new Reader(body), current = num(r) === 0n ? undefined : getGranted(r), lastEnded = num(r), n = num(r), changes: Granted[] = [];
    // At most the 64 a keeper lists are read; any after them are trailing bytes.
    for (let i = 0n; i < n && i < 64n; i++)
        changes.push(getGranted(r));
    const status: KeeperStatus = { current, lastEnded, changes }, unconfirmed = r.u64();
    // A keeper before 0.19 ends here.
    if (unconfirmed === undefined)
        return status;
    status.unconfirmed = unconfirmed === 1n;
    const word = r.u64();
    status.note = word === 1n ? { kind: 'ended' } : word === 2n ? { kind: 'open', change: getOpen(r) } : word === 3n ? { kind: 'unknown', op: num(r) || undefined } : { kind: 'older' };
    const said = () => { const b = r.bytes(); return b && b.length ? new TextDecoder('utf-8', { ignoreBOM: true }).decode(b) : undefined; };
    status.directory = said();
    status.incarnation = said();
    status.accepted = [];
    // What a keeper of 0.19 says of it does not say which rows: read over.
    const before = r.u64() ?? 0n;
    for (let i = 0n; i < before && i < 1000n; i++)
        void [r.u64(), r.bytes(), r.u64(), r.u64(), r.u64(), r.bytes()];
    // And what one of 0.20 says besides.
    if (said() !== ACCEPTED_TAG)
        return status;
    const kept = num(r), some = () => text(r) || undefined;
    for (let i = 0n; i < kept && i < 1000n; i++)
        status.accepted.push({
            shard: num(r), of: some(), lo: num(r), hi: num(r) || undefined, named: num(r), namedOf: some(),
            gone: num(r), older: num(r), other: num(r), latest: num(r), digest: [num(r), num(r)],
            map: num(r), keeperOf: some(), directoryOf: some(), at: num(r), serves: num(r) === 1n,
        });
    const sdk = r.u64();
    if (sdk)
        status.sdk = sdk;
    end(r);
    return status;
}
