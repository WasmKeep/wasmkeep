/** Pure ownership rules, scheduling and v1 wire format (ADR 0049). */
import { Reader, Writer, toBytes, toU64 } from './wire';
import { MAX_ENTRIES, type Map, type Keep } from './directory-state';
export const PREFIX = '/wasmkeep-shard/v1/';
export const MAX_SHAPE = MAX_ENTRIES, CLOSED_DELAY_MS = 50n, RETRY_FOR_MS = 10000;
export const PAGE_ROWS = 4096, PAGE_BYTES = 1 << 20, CLEAN_ROWS = 4096;
export const WALKED = new Uint8Array([2]);
export const U64_MAX = (1n << 64n) - 1n;
export type ErrorKind = 'closed' | 'not-built' | 'busy' | 'refused' | 'forbidden' | 'conflict' | 'invalid' | 'storage' | 'call' | 'newer';
export class ShardError extends Error {
    constructor(readonly kind: ErrorKind, message = kind as string) { super(message); this.name = 'ShardError'; }
}
export function invalid(): never { throw new ShardError('invalid', 'invalid shard request or reply'); }
export function corrupt(): never { throw new ShardError('storage', 'invalid shard state'); }
export const eq = (a: Uint8Array, b: Uint8Array): boolean => a.length === b.length && a.every((v, i) => v === b[i]);
export const sat = (n: bigint): bigint => n > U64_MAX ? U64_MAX : n < 0n ? 0n : n;
export type State = 'serving' | 'closed' | 'incoming' | 'aside';
export interface Range {
    lo: bigint;
    hi?: bigint;
    state: State;
    version: bigint;
    held: boolean;
}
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
export function contains(lo: bigint, hi: bigint | undefined, p: bigint): boolean { return lo <= p && (hi === undefined || p < hi); }
export function check(ranges: Range[], version: bigint, p: bigint): Answer {
    const rs = ranges.filter(r => contains(r.lo, r.hi, p));
    if (!rs.length || (rs.length === 1 && rs[0].state === 'aside'))
        return { kind: 'moved', version };
    if (rs.length === 1 && rs[0].state === 'serving' && !rs[0].held)
        return { kind: 'serve' };
    return { kind: 'closed', delayMs: CLOSED_DELAY_MS };
}
export function coversOnce(ranges: Bounds[]): boolean {
    let next: bigint | undefined = 0n;
    for (const [lo, hi] of ranges.slice().sort((a, b) => a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)) {
        if (next !== lo || (hi !== undefined && hi <= lo))
            return false;
        next = hi;
    }
    return next === undefined;
}
export interface Reply {
    status: number;
    body: Uint8Array;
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
/** The refusal a shard sends for an answer other than `serve`; a `moved`
 * names `hint`, the shard the range went to, when given. */
export function refusal(a: Answer, hint?: string): Reply | undefined {
    if (a.kind === 'serve')
        return undefined;
    const w = new Writer().bytes(toBytes(a.kind)).u64(a.kind === 'moved' ? a.version : a.delayMs);
    if (a.kind === 'moved' && hint !== undefined)
        w.bytes(toBytes(hint));
    return { status: a.kind === 'moved' ? 409 : 503, body: w.finish() };
}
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
export interface Cut {
    lo: bigint;
    at: bigint;
    shard: bigint;
}
export function shapeCuts(n: bigint | number): Cut[] {
    const count = checkShape(n), ranges: [
        bigint,
        bigint
    ][] = [[0n, 1n << 64n]], cuts: Cut[] = [];
    for (let shard = 1n; shard < count; shard++) {
        let i = 0;
        for (let k = 1; k < ranges.length; k++)
            if (ranges[k][1] - ranges[k][0] > ranges[i][1] - ranges[i][0])
                i = k;
        const [lo, hi] = ranges[i], at = (lo + hi) / 2n;
        ranges.splice(i, 1, [lo, at], [at, hi]);
        cuts.push({ lo, at, shard });
    }
    return cuts;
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
export type Role = {
    kind: 'shard';
    map: string;
    number: bigint;
} | {
    kind: 'keeper';
    map: string;
};
export function parseRole(name: string): Role {
    const [map, ...rest] = name.split('.');
    if (!mapOk(map))
        invalid();
    if (!rest.length)
        return { kind: 'keeper', map };
    const n = parseNumber(rest.join('.'));
    if (n === undefined)
        invalid();
    return { kind: 'shard', map, number: n };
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
export interface Config {
    closeBudgetMs: bigint;
    stallAfterMs: bigint;
    /** After this long past the end of the walk (while it runs, past its last
     * page) the source cancels; 0 is never. The next page waits up to three
     * times the page's event (at most 5 s): a value at or below about four
     * times a page's event cancels every walk. */
    giveUpAfterMs: bigint;
    pageRows: number;
    pageBytes: number;
    cleanRows: number;
}
export const defaultConfig: Config = { closeBudgetMs: 5000n, stallAfterMs: 300000n, giveUpAfterMs: 3600000n, pageRows: PAGE_ROWS, pageBytes: PAGE_BYTES, cleanRows: CLEAN_ROWS };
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
export type Step = 'asked' | 'copying' | 'closed' | 'sealed' | 'committed' | 'cleaning' | 'finishing' | 'cancelling' | 'incoming' | 'open';
export interface ChangeRow {
    side: 'source' | 'target';
    op?: bigint;
    request: Uint8Array;
    kind?: Kind;
    entry: bigint;
    lo: bigint;
    hi?: bigint;
    peer?: string;
    step: Step;
    round: bigint;
    have?: bigint;
    cursor: Uint8Array;
    lastId: Uint8Array;
    sealed: bigint;
    walked?: bigint;
    closedAt?: bigint;
    fenceAfter: bigint;
    fenceWait: bigint;
    retryAt: bigint;
    backoff: bigint;
    version?: bigint;
    cancel: boolean;
    reopenings: bigint;
    pages: bigint;
    started: bigint;
    closedMs: bigint;
}
export function newChange(side: ChangeRow['side'], step: Step, lo: bigint, hi: bigint | undefined, now: bigint): ChangeRow {
    return { side, step, lo, hi, entry: lo, request: new Uint8Array(), round: 1n, cursor: new Uint8Array(), lastId: new Uint8Array(), sealed: 0n, fenceAfter: 0n, fenceWait: 0n, retryAt: 0n, backoff: 0n, cancel: false, reopenings: 0n, pages: 0n, started: now, closedMs: 0n };
}
export type Action = 'begin' | 'progress' | 'walk' | 'delta' | 'fence' | 'last' | 'reopen' | 'commit' | 'open' | 'clean' | 'finish' | 'cancel' | 'drop' | {
    wait: bigint;
};
export function nextAction(r: ChangeRow, now: bigint, c: Config, fits: boolean, empty: boolean): Action {
    if (now < r.retryAt)
        return { wait: r.retryAt };
    const giveUp = c.giveUpAfterMs > 0n ? sat((r.walked ?? r.started) + c.giveUpAfterMs) : undefined;
    switch (r.step) {
        case 'asked': return 'begin';
        case 'copying':
            if (r.cancel || (giveUp !== undefined && now >= giveUp))
                return 'cancel';
            if (r.have === undefined)
                return 'progress';
            if (!eq(r.cursor, WALKED))
                return 'walk';
            if (fits && now >= r.fenceAfter)
                return 'fence';
            if (empty)
                return { wait: giveUp !== undefined && giveUp < r.fenceAfter ? giveUp : r.fenceAfter };
            return 'delta';
        case 'closed': {
            // A seal of this round already seen (a target put back behind
            // it, section 9's guard): the copy is sent again, never
            // reopened, since the map may name the target.
            const sealedBefore = r.sealed === r.round;
            if (r.cancel && !sealedBefore)
                return 'cancel';
            if (!sealedBefore && r.closedAt !== undefined && now >= sat(r.closedAt + c.closeBudgetMs))
                return 'reopen';
            if (r.have === undefined)
                return 'progress';
            return eq(r.cursor, WALKED) ? 'last' : 'walk';
        }
        case 'sealed': return 'commit';
        case 'committed': return 'open';
        case 'cleaning': return 'clean';
        case 'finishing': return 'finish';
        case 'cancelling': return 'drop';
        default: return { wait: U64_MAX };
    }
}
export function retry(r: ChangeRow, now: bigint): [
    bigint,
    bigint
] {
    const inside = ['closed', 'sealed', 'committed'].includes(r.step), max = inside ? 5000n : 60000n;
    const b = r.backoff === 0n ? (inside ? 250n : 1000n) : r.backoff * 2n < max ? r.backoff * 2n : max;
    return [sat(now + b), b];
}
/** After a page of the walk, or a page of `delta` that took every key, sent
 * while the moving range still serves (`copying`), the source waits this
 * many times what the page's event took before it sends the next (ADR 0049,
 * section 6): those pages take at most a quarter of the source's time, and
 * the requests queued for the ranges it keeps run between two of them. A
 * `delta` that does not fit one page is sent without the wait. */
export const PAGE_GAP_FACTOR = 3n, PAGE_GAP_MIN_MS = 1n, PAGE_GAP_MAX_MS = 5000n;
/** The earliest time of the next page after a paced page of `copying` whose
 * event began at `started` and sent it by `ended` (the flush before the
 * page included), kept in the row's `retryAt` so that an earlier wake of the
 * same instance waits too. */
export function pageGap(started: bigint, ended: bigint): bigint {
    const spent = ended > started ? ended - started : 0n, gap = spent * PAGE_GAP_FACTOR;
    return sat(ended + (gap < PAGE_GAP_MIN_MS ? PAGE_GAP_MIN_MS : gap > PAGE_GAP_MAX_MS ? PAGE_GAP_MAX_MS : gap));
}
export type PageDecision = 'apply' | 'skip' | 'refuse';
export function pageDecision(have: bigint, cursor: Uint8Array, open: boolean, seq: bigint, after: Uint8Array): PageDecision {
    return seq <= have ? 'skip' : !open && seq === have + 1n && eq(after, cursor) ? 'apply' : 'refuse';
}
/** Whether a target that keeps round `kept` refuses a page or an `open` of
 * round `round` (#686): a round older than one it already took is from a
 * source put back by a restore, and nothing of it is applied, whatever its
 * sequence. A page with no round (from a source before 0.17) is not
 * compared. */
export function olderRound(kept: bigint, round: bigint | undefined): boolean {
    return round !== undefined && round < kept;
}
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
export function u64s(...ns: bigint[]): Uint8Array { const w = new Writer(); for (const n of ns)
    w.u64(n); return w.finish(); }
export function one(body: Uint8Array, n = 1): bigint[] { const r = new Reader(body), ns = Array.from({ length: n }, () => num(r)); end(r); return ns; }
export interface Ask {
    lo: bigint;
    hi?: bigint;
    kind: Kind;
}
export function encodeAsk(a: Ask, w = new Writer()): Writer { putHi(w.u64(a.lo), a.hi); return a.kind.kind === 'split' ? w.u64(0).u64(a.kind.at) : a.kind.kind === 'merge' ? w.u64(1).u64(a.kind.keep === 'right' ? 1 : 0) : w.u64(2).u64(0); }
/** The range an ask moves: a split's upper part, a merge's or a move's whole range. */
export function askMoving(a: Ask): [
    bigint,
    bigint | undefined
] { return a.kind.kind === 'split' ? [a.kind.at, a.hi] : [a.lo, a.hi]; }
export function decodeAsk(r: Reader): Ask {
    const lo = num(r), hi = getHi(r, lo), kind = num(r), x = num(r);
    if (kind === 0n && x > lo && (hi === undefined || x < hi))
        return { lo, hi, kind: { kind: 'split', at: x } };
    if (kind === 1n && x <= 1n)
        return { lo, hi, kind: { kind: 'merge', keep: x === 0n ? 'left' : 'right' } };
    if (kind === 2n && x === 0n)
        return { lo, hi, kind: { kind: 'move' } };
    return invalid();
}
export interface Row {
    point: bigint;
    key: Uint8Array;
    data: Uint8Array;
}
export interface Page {
    op: bigint;
    lo: bigint;
    hi?: bigint;
    seq: bigint;
    id: Uint8Array;
    after: Uint8Array;
    end: Uint8Array;
    last: bigint;
    seal: Uint8Array;
    rows: Row[];
    absent: Uint8Array[];
    /** The source's round when it sent the page, after the fields of 0.16
     * (undefined: a source before 0.17 sent none). */
    round?: bigint;
}
export function encodePage(p: Page): Uint8Array {
    const w = putHi(new Writer().u64(p.op).u64(p.lo), p.hi).u64(p.seq).bytes(p.id).bytes(p.after).bytes(p.end).u64(p.last).bytes(p.seal).u64(p.rows.length);
    for (const r of p.rows)
        w.u64(r.point).bytes(r.key).bytes(r.data);
    w.u64(p.absent.length);
    for (const k of p.absent)
        w.bytes(k);
    if (p.round !== undefined)
        w.u64(p.round);
    return w.finish();
}
export function decodePage(body: Uint8Array): Page {
    const r = new Reader(body), op = num(r), lo = num(r), hi = getHi(r, lo), seq = num(r), id = bytes(r), after = bytes(r), e = bytes(r), last = num(r), seal = bytes(r);
    const n = num(r);
    if (n > BigInt(PAGE_ROWS))
        invalid();
    const rows: Row[] = [];
    for (let i = 0n; i < n; i++)
        rows.push({ point: num(r), key: bytes(r), data: bytes(r) });
    const m = num(r);
    if (m > BigInt(PAGE_ROWS))
        invalid();
    const absent: Uint8Array[] = [];
    for (let i = 0n; i < m; i++)
        absent.push(bytes(r));
    // A trailing field: a body that ends here is a 0.16 source's (fewer than
    // its 8 bytes left are trailing bytes too).
    const round = r.u64();
    if (round !== undefined && (round === 0n || (last > 0n && last !== round)))
        invalid();
    end(r);
    const page: Page = { op, lo, hi, seq, id, after, end: e, last, seal, rows, absent };
    if (round !== undefined)
        page.round = round;
    return page;
}
export interface Progress {
    decision: PageDecision;
    have: bigint;
    cursor: Uint8Array;
    lastId: Uint8Array;
    sealed: bigint;
    /** The highest round the target took a page of, after the fields of
     * 0.16 (undefined: a target before 0.17, or a source that sent none). */
    round?: bigint;
}
export function encodeProgress(p: Progress): Uint8Array {
    const w = new Writer().u64(p.decision === 'apply' ? 0 : p.decision === 'skip' ? 1 : 2).u64(p.have).bytes(p.cursor).bytes(p.lastId).u64(p.sealed);
    if (p.round !== undefined)
        w.u64(p.round);
    return w.finish();
}
export function decodeProgress(body: Uint8Array): Progress {
    const r = new Reader(body), d = num(r);
    if (d > 2n)
        invalid();
    const p: Progress = { decision: d === 0n ? 'apply' : d === 1n ? 'skip' : 'refuse', have: num(r), cursor: bytes(r), lastId: bytes(r), sealed: num(r) };
    const round = r.u64();
    if (round !== undefined)
        p.round = round;
    end(r);
    return p;
}
export function walkCursor(point: bigint, key: Uint8Array): Uint8Array { const b = new Uint8Array(9 + key.length); b[0] = 1; b.set(u64s(point), 1); b.set(key, 9); return b; }
export function parseCursor(c: Uint8Array): [
    bigint,
    Uint8Array
] | undefined { if (!c.length)
    return; if (c[0] !== 1 || c.length < 9)
    invalid(); return [num(new Reader(c.slice(1, 9))), c.slice(9)]; }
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
export function encodeShardStatus(s: ShardStatus): Uint8Array {
    const w = new Writer().u64(s.change ? 1 : 0), c = s.change;
    if (c) {
        putHi(w.u64(c.source ? 1 : 0).u64(c.op === undefined ? 0n : c.op + 1n).bytes(c.request).bytes(toBytes(c.step)).u64(c.round).u64(c.lo), c.hi).bytes(toBytes(c.peer)).u64(c.delta).u64(c.stalled ? 1 : 0).u64(c.closedMs).u64(c.reopenings).u64(c.pages);
    }
    w.u64(s.outcomes.length);
    for (const [r, o, result] of s.outcomes)
        w.bytes(r).u64(o === undefined ? 0n : o + 1n).bytes(toBytes(result));
    return w.finish();
}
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
export function putOpen(w: Writer, o: OpenChange): Writer { return w.u64(o.op).u64(o.lo).u64(o.hi ?? 0n).bytes(toBytes(o.source)).bytes(toBytes(o.target)); }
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
function putGranted(w: Writer, g: Granted): void { w.u64(g.op).bytes(toBytes(g.source)).bytes(toBytes(g.target)).bytes(toBytes(g.state)).u64(g.begun).u64(g.ended === undefined ? 0n : g.ended + 1n); }
function getGranted(r: Reader): Granted { return { op: num(r), source: text(r), target: text(r), state: text(r), begun: num(r), ended: opt(num(r)) }; }
export function encodeKeeperStatus(s: KeeperStatus): Uint8Array { const w = new Writer().u64(s.current ? 1 : 0); if (s.current)
    putGranted(w, s.current); w.u64(s.lastEnded).u64(s.changes.length); for (const g of s.changes)
    putGranted(w, g); return w.finish(); }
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
    const said = () => { const b = r.bytes(); return b && b.length ? new TextDecoder().decode(b) : undefined; };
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
