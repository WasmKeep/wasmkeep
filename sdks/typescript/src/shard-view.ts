/** What a shard shows of itself (`inspect`), for `Admin.sizes()` and `Admin.auto()`. */
import { Reader } from './wire';
import { num, text, invalid, getHi, sat, type State } from './shard-state';

/** The most ranges `inspect` lists; a shard holds far fewer. */
const MAX_RANGES = 4096n;

/** One of a shard's ranges, as `inspect` shows it. */
export interface RangeView {
    lo: bigint;
    hi: bigint | undefined;
    state: State;
    /** A reopened or cancelled range, serving once the bucket holds it. */
    held: boolean;
    version: bigint;
    /** The store's rows in the range and their bytes, if the store counts. */
    rows: bigint | undefined;
    bytes: bigint | undefined;
    /** The highest version of a row in the range, from a shard of 0.19 while
     * the map is held. */
    latest?: bigint;
}
/** A shard's change row, as `inspect` shows it. */
export interface ChangeView {
    /** The source's row (`false`: the target's). */
    source: boolean;
    op: bigint | undefined;
    step: string;
    /** `split`, `merge`, `move` or empty (a target's row). */
    kind: string;
    lo: bigint;
    hi: bigint | undefined;
    /** The other shard, `class/name`, or empty before the grant. */
    peer: string;
    round: bigint;
    sealed: bigint;
}
/** What a shard shows of itself: whether the hold names its map, its map
 * version, the highest `op` it has seen and ended, its ranges and its
 * change. */
export interface ShardView {
    held: boolean;
    version: bigint;
    seen: bigint;
    ended: bigint;
    ranges: RangeView[];
    change: ChangeView | undefined;
    /** Whether the shard's SDK is of 0.19 or later, and follows the rules for
     * a restore (ADR 0058). */
    marks?: boolean;
    /** The incarnation that answered: what is decided from this view is for
     * that one alone. */
    incarnation?: string;
    /** The release of its SDK: 20 for 0.20, 1002 for 1.2. Absent: before 0.20. */
    sdk?: bigint;
}
const unopt = (n: bigint): bigint | undefined => n === 0n ? undefined : n - 1n;
const STATES: readonly string[] = ['serving', 'closed', 'incoming', 'aside'];
/** Reads `inspect`'s answer; bytes after the fields are ignored. */
export function decodeShardView(body: Uint8Array): ShardView {
    const r = new Reader(body);
    const held = num(r) === 1n, version = num(r), seen = num(r), ended = num(r), n = num(r);
    const ranges: RangeView[] = [];
    for (let i = 0n; i < n && i < MAX_RANGES; i++) {
        const lo = num(r), hi = getHi(r, lo), state = text(r);
        if (!STATES.includes(state))
            invalid();
        ranges.push({ lo, hi, state: state as State, held: num(r) === 1n, version: num(r), rows: unopt(num(r)), bytes: unopt(num(r)) });
    }
    let change: ChangeView | undefined;
    const has = num(r);
    if (has === 1n) {
        const source = num(r) === 1n, op = unopt(num(r)), step = text(r), kind = text(r), lo = num(r), hi = getHi(r, lo);
        change = { source, op, step, kind, lo, hi, peer: text(r), round: num(r), sealed: num(r) };
    }
    else if (has !== 0n)
        invalid();
    const view: ShardView = { held, version, seen, ended, ranges, change };
    if (r.u64() === 1n) {
        view.marks = true;
        for (const x of ranges) {
            const latest = r.u64() ?? 0n;
            if (latest > 0n)
                x.latest = latest - 1n;
        }
        const own = r.bytes();
        if (own && own.length)
            view.incarnation = new TextDecoder('utf-8', { ignoreBOM: true }).decode(own);
        const sdk = own ? r.u64() : undefined;
        if (sdk)
            view.sdk = sdk;
    }
    return view;
}
/** The store's rows and bytes over every range, if the store counts. */
export function shardViewSize(v: ShardView): [
    bigint,
    bigint
] | undefined {
    let rows = 0n, bytes = 0n;
    for (const r of v.ranges) {
        if (r.rows === undefined || r.bytes === undefined)
            return undefined;
        rows = sat(rows + r.rows);
        bytes = sat(bytes + r.bytes);
    }
    return [rows, bytes];
}
