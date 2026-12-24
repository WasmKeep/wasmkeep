/** After a restore (ADR 0049, section 9): what a shard shows of itself
 * (`inspect`), and `check`'s analysis, which reads every shard of a map
 * from `0` to the highest number the bucket holds, the keeper and the
 * directory, and reports each range served by two shards, by none, held
 * `incoming`, or held by a shard the directory does not name. The analysis
 * is a pure function of what it read (`report-vectors.txt`), the same in
 * every SDK. */
import type { Map } from './directory-state';
import { Reader, Writer, toBytes } from './wire';
import { Names, U64_MAX, num, text, invalid, putHi, getHi, type State, type KeeperStatus, type Reply } from './shard-state';
import { heldIn, rangesIn, loadChange, int, type Env, type Store } from './shard-node';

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
}
const opt = (v: bigint | undefined): bigint => v === undefined ? 0n : v >= U64_MAX ? U64_MAX : v + 1n;
const unopt = (n: bigint): bigint | undefined => n === 0n ? undefined : n - 1n;
const STATES: readonly string[] = ['serving', 'closed', 'incoming', 'aside'];
export function encodeShardView(v: ShardView): Uint8Array {
    const w = new Writer().u64(v.held ? 1 : 0).u64(v.version).u64(v.seen).u64(v.ended).u64(v.ranges.length);
    for (const r of v.ranges)
        putHi(w.u64(r.lo), r.hi).bytes(toBytes(r.state)).u64(r.held ? 1 : 0).u64(r.version).u64(opt(r.rows)).u64(opt(r.bytes));
    const c = v.change;
    if (!c)
        w.u64(0);
    else
        putHi(w.u64(1).u64(c.source ? 1 : 0).u64(opt(c.op)).bytes(toBytes(c.step)).bytes(toBytes(c.kind)).u64(c.lo), c.hi).bytes(toBytes(c.peer)).u64(c.round).u64(c.sealed);
    return w.finish();
}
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
    return { held, version, seen, ended, ranges, change };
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
const sat = (n: bigint): bigint => n > U64_MAX ? U64_MAX : n;

/** One line of a report (the Rust SDK's `Line`). */
export type Line =
/** No highest shard number was given: the inventory is unknown. */
{
    kind: 'no-number';
}
/** The directory did not answer. */
 | {
    kind: 'no-map';
}
/** The keeper did not answer. */
 | {
    kind: 'no-keeper';
}
/** A shard in `0..=highest` did not answer. */
 | {
    kind: 'silent';
    shard: bigint;
}
/** The map names a target that is not a shard of `0..=highest`. */
 | {
    kind: 'beyond';
    target: string;
}
/** A range served by more than one shard. */
 | {
    kind: 'two';
    lo: bigint;
    hi: bigint | undefined;
    shards: bigint[];
}
/** A range served by no shard, and moved by no change in progress. */
 | {
    kind: 'unserved';
    lo: bigint;
    hi: bigint | undefined;
}
/** A range a change past its commit moved (#786), that no shard serves: its
 * source (`shard`) has cleaned it or is cleaning it, and its target was put
 * back by a restore to before it opened the range, and holds no copy sealed
 * in the source's round. The writes of the range since the target's copy
 * are gone; they come back only from the target's bucket history after it
 * opened the range, or from the source's before its cleaning. */
 | {
    kind: 'lost';
    shard: bigint;
    op: bigint;
    lo: bigint;
    hi: bigint | undefined;
}
/** A range a change past its seal moves, that its target serves from a
 * history before the change: put back to a point where it served the range
 * itself, it holds no row of the change and has not ended it. The source
 * (`shard`) holds the newer rows. */
 | {
    kind: 'stale';
    shard: bigint;
    op: bigint;
    lo: bigint;
    hi: bigint | undefined;
}
/** An `incoming` range that no change in progress is bringing (`sealed`:
 * the round its last page sealed, 0: not sealed). */
 | {
    kind: 'incoming';
    shard: bigint;
    lo: bigint;
    hi: bigint | undefined;
    sealed: bigint;
    rows: bigint | undefined;
}
/** A range a shard serves that the directory gives to another (`named`:
 * the target the map names, empty if none). */
 | {
    kind: 'unnamed';
    shard: bigint;
    lo: bigint;
    hi: bigint | undefined;
    named: string;
    rows: bigint | undefined;
}
/** The keeper's grant in progress, whose source has no change with its `op`. */
 | {
    kind: 'grant';
    op: bigint;
    source: string;
}
/** A source's change whose `op` the keeper does not hold as its grant. */
 | {
    kind: 'ungranted';
    shard: bigint;
    op: bigint;
}
/** A target's change that no source's change names. */
 | {
    kind: 'orphan';
    shard: bigint;
    op: bigint;
}
/** A source put back into its closed window behind its change: its target
 * was activated, or the map names it, so a reopening would make two
 * servers. Blocks until `repair` takes it on from its commit. */
 | {
    kind: 'behind';
    shard: bigint;
    op: bigint;
}
/** A range set aside by a repair: kept, never served. Does not make the
 * report unclean. */
 | {
    kind: 'aside';
    shard: bigint;
    lo: bigint;
    hi: bigint | undefined;
    rows: bigint | undefined;
}
/** A change in progress, resumed by its source's alarm once the map is not
 * held. Does not make the report unclean. */
 | {
    kind: 'change';
    shard: bigint;
    op: bigint;
    step: string;
}
/** A shard the hold does not name. Does not make the report unclean. */
 | {
    kind: 'not-held';
    shard: bigint;
};
/** Whether the line makes the report unclean. */
export function blocks(l: Line): boolean { return l.kind !== 'aside' && l.kind !== 'change' && l.kind !== 'not-held'; }
const span = (lo: bigint, hi: bigint | undefined): string => `${lo.toString(16)}-${hi === undefined ? 'max' : hi.toString(16)}`;
/** The line as `report-vectors.txt` writes it (the Rust SDK's `Display`). */
export function lineText(l: Line): string {
    switch (l.kind) {
        case 'no-number':
        case 'no-map':
        case 'no-keeper': return l.kind;
        case 'silent': return `silent ${l.shard}`;
        case 'beyond': return `beyond ${l.target}`;
        case 'two': return `two ${span(l.lo, l.hi)} ${l.shards.join(',')}`;
        case 'unserved': return `none ${span(l.lo, l.hi)}`;
        case 'lost': return `lost ${l.shard} ${l.op} ${span(l.lo, l.hi)}`;
        case 'stale': return `stale ${l.shard} ${l.op} ${span(l.lo, l.hi)}`;
        case 'incoming': return `incoming ${l.shard} ${span(l.lo, l.hi)} sealed=${l.sealed}`;
        case 'unnamed': return `unnamed ${l.shard} ${span(l.lo, l.hi)} ${l.named === '' ? '-' : l.named}`;
        case 'grant': return `grant ${l.op} ${l.source}`;
        case 'ungranted': return `ungranted ${l.shard} ${l.op}`;
        case 'orphan': return `orphan ${l.shard} ${l.op}`;
        case 'behind': return `behind ${l.shard} ${l.op}`;
        case 'aside': return `aside ${l.shard} ${span(l.lo, l.hi)}`;
        case 'change': return `change ${l.shard} ${l.op} ${l.step}`;
        case 'not-held': return `not-held ${l.shard}`;
    }
}
/** Clean only when the highest shard number was given and no line makes it
 * unclean; a silent shard, keeper or directory is such a line. Computed,
 * never set. */
export function reportClean(r: {
    highest: bigint | undefined;
    lines: Line[];
}): boolean { return r.highest !== undefined && r.lines.every(l => !blocks(l)); }

const contains = (lo: bigint, hi: bigint | undefined, p: bigint): boolean => lo <= p && (hi === undefined || p < hi);
/** The analysis of `check` (ADR 0049, section 9): a pure function of what
 * it read. `shards[n]` is shard `n`'s view, `undefined` if it did not
 * answer; `highest` is the number the listing gave (`undefined`: no
 * inventory). */
export function analyze(names: Names, highest: bigint | undefined, shards: (ShardView | undefined)[], keeper: KeeperStatus | undefined, map: Map | undefined): Line[] {
    const lines: Line[] = [];
    if (highest === undefined)
        lines.push({ kind: 'no-number' });
    if (map === undefined)
        lines.push({ kind: 'no-map' });
    if (keeper === undefined)
        lines.push({ kind: 'no-keeper' });
    const count = highest === undefined ? BigInt(shards.length) : sat(highest + 1n);
    const seen = (n: bigint): ShardView | undefined => n < BigInt(shards.length) ? shards[Number(n)] : undefined;
    for (let n = 0n; n < count; n++)
        if (seen(n) === undefined)
            lines.push({ kind: 'silent', shard: n });
    const number = (t: string): bigint | undefined => { const n = names.shardNumber(t); return n !== undefined && n < count ? n : undefined; };
    if (map) {
        // Each target once, in the map's order.
        const beyond: string[] = [];
        for (const e of map.entries)
            if (number(e.target) === undefined && !beyond.includes(e.target))
                beyond.push(e.target);
        for (const target of beyond)
            lines.push({ kind: 'beyond', target });
    }
    // Changes in progress: a source's row with its op and the range it
    // moves, and the target it names.
    const moving: [
        bigint,
        ChangeView
    ][] = [];
    for (let n = 0n; n < count; n++) {
        const c = seen(n)?.change;
        if (c && c.source && c.step !== 'asked')
            moving.push([n, c]);
    }
    const inChange = (p: bigint) => moving.some(([, c]) => contains(c.lo, c.hi, p));
    // Past its commit, a change's range is the target's (#786): the source is
    // cleaning it or has cleaned it. Served by none, it is lost, unless the
    // target holds the copy sealed in the source's round, which the source
    // opens again.
    const reopens = (c: ChangeView): boolean => {
        const t = names.shardNumber(c.peer), tc = t === undefined ? undefined : seen(t)?.change;
        return !!tc && !tc.source && tc.op === c.op && tc.step === 'incoming' && tc.sealed !== 0n && tc.sealed === c.round;
    };
    // Past its seal, a change's target holds its row or has ended it. One
    // serving the range with neither was put back to before the change.
    // The newest change over the point: an older one is a row a restore
    // brought back with its shard.
    const newest = (all: [bigint, ChangeView][]) => all.reduce<[bigint, ChangeView] | undefined>((a, m) => !a || (m[1].op ?? 0n) > (a[1].op ?? 0n) ? m : a, undefined);
    const staleAt = (p: bigint, server: bigint) => newest(moving.filter(([, c]) => {
        if (!contains(c.lo, c.hi, p) || !['sealed', 'committed', 'cleaning', 'finishing'].includes(c.step) || names.shardNumber(c.peer) !== server)
            return false;
        const tv = seen(server);
        return !!tv && tv.ended < (c.op ?? 0n) && !(tv.change && !tv.change.source && tv.change.op === c.op);
    }));
    const lostAt = (p: bigint) => newest(moving.filter(([, c]) => contains(c.lo, c.hi, p) && (c.step === 'cleaning' || c.step === 'finishing') && !reopens(c)));
    // The elementary segments: every boundary any shard or the map holds.
    const set = new Set<bigint>([0n]);
    for (let n = 0n; n < count; n++)
        for (const r of seen(n)?.ranges ?? []) {
            set.add(r.lo);
            if (r.hi !== undefined)
                set.add(r.hi);
        }
    for (const e of map?.entries ?? []) {
        set.add(e.lo);
        if (e.hi !== undefined)
            set.add(e.hi);
    }
    // A source at its last step has no range left, and a merge leaves no
    // boundary in the map: the change alone says where its range began.
    for (const [, c] of moving) {
        set.add(c.lo);
        if (c.hi !== undefined)
            set.add(c.hi);
    }
    const cuts = [...set].sort((a, b) => a < b ? -1 : a > b ? 1 : 0);
    // The keeper's grant of `op` to `me`, whose source asks again (put back
    // before it learnt the op): its change goes on.
    const askedAgain = (op: bigint, me: string): boolean => {
        const g = keeper?.current;
        if (!g || g.op !== op || g.target !== me)
            return false;
        const sn = names.shardNumber(g.source), c = sn === undefined ? undefined : seen(sn)?.change;
        return !!c && c.source && c.step === 'asked' && c.op === undefined;
    };
    const rangeAt = (n: bigint, p: bigint) => seen(n)?.ranges.find(r => contains(r.lo, r.hi, p));
    const two: Line[] = [], none: Line[] = [], lost: Line[] = [], stale: Line[] = [], unnamed: Line[] = [];
    for (let i = 0; i < cuts.length; i++) {
        const lo = cuts[i], hi = cuts[i + 1] as bigint | undefined;
        const serving: bigint[] = [];
        for (let n = 0n; n < count; n++)
            if (rangeAt(n, lo)?.state === 'serving')
                serving.push(n);
        const named = map?.entries.find(e => contains(e.lo, e.hi, lo))?.target ?? '';
        if (serving.length > 1)
            extend(two, { kind: 'two', lo, hi, shards: serving.slice() });
        else if (!serving.length) {
            const at = lostAt(lo);
            if (at)
                extend(lost, { kind: 'lost', shard: at[0], op: at[1].op ?? 0n, lo, hi });
            else if (!inChange(lo))
                extend(none, { kind: 'unserved', lo, hi });
        }
        else {
            const at = staleAt(lo, serving[0]);
            if (at)
                extend(stale, { kind: 'stale', shard: at[0], op: at[1].op ?? 0n, lo, hi });
        }
        if (map)
            for (const n of serving)
                if (names.shard(n) !== named)
                    extend(unnamed, { kind: 'unnamed', shard: n, lo, hi, named, rows: rangeAt(n, lo)?.rows });
    }
    lines.push(...two, ...none, ...lost, ...stale, ...unnamed);
    for (let n = 0n; n < count; n++) {
        const v = seen(n);
        if (!v)
            continue;
        for (const r of v.ranges) {
            if (r.state === 'incoming') {
                const me = names.shard(n);
                const c = v.change;
                const targetOp = c && !c.source && c.lo === r.lo && c.hi === r.hi ? c.op : undefined;
                // Brought by a source's change of that op, or by the keeper's
                // grant of it to this shard while its source asks again.
                const brought = targetOp !== undefined && (moving.some(([, s]) => s.op === targetOp && s.peer === me) || askedAgain(targetOp, me));
                if (!brought)
                    lines.push({ kind: 'incoming', shard: n, lo: r.lo, hi: r.hi, sealed: targetOp !== undefined && c ? c.sealed : 0n, rows: r.rows });
            }
            else if (r.state === 'aside')
                lines.push({ kind: 'aside', shard: n, lo: r.lo, hi: r.hi, rows: r.rows });
        }
    }
    for (let n = 0n; n < count; n++) {
        const c = seen(n)?.change;
        if (!c || c.source)
            continue;
        const me = names.shard(n);
        if (!moving.some(([, s]) => s.op === c.op && s.peer === me) && !askedAgain(c.op ?? 0n, me))
            lines.push({ kind: 'orphan', shard: n, op: c.op ?? 0n });
    }
    // A change's target activated (an open change of that op, or the range
    // served there), or named by the map for all of the range.
    const activatedOrNamed = (c: ChangeView, op: bigint): boolean => {
        const t = names.shardNumber(c.peer), tv = t === undefined ? undefined : seen(t);
        const activated = !!tv && ((!!tv.change && !tv.change.source && tv.change.op === op && tv.change.step === 'open')
            || tv.ranges.some(r => r.state === 'serving' && (r.hi === undefined || c.lo < r.hi) && (c.hi === undefined || r.lo < c.hi)));
        const named = !!map && map.entries.filter(e => (e.hi === undefined || c.lo < e.hi) && (c.hi === undefined || e.lo < c.hi)).every(e => e.target === c.peer);
        return activated || named;
    };
    const grant = keeper?.current;
    const lastEnded = keeper?.lastEnded ?? 0n;
    for (const [n, c] of moving) {
        const op = c.op;
        if (op === undefined)
            continue;
        // Ending: the keeper has released the grant, the source finishes.
        const ending = (c.step === 'finishing' || c.step === 'cancelling') && op <= lastEnded;
        const granted = grant !== undefined && grant.op === op && grant.source === names.shard(n);
        if (c.step === 'closed' && c.sealed !== c.round && activatedOrNamed(c, op))
            lines.push({ kind: 'behind', shard: n, op });
        else if (keeper !== undefined && !granted && !ending)
            lines.push({ kind: 'ungranted', shard: n, op });
        else
            lines.push({ kind: 'change', shard: n, op, step: c.step });
    }
    if (grant) {
        const sn = names.shardNumber(grant.source);
        const source = sn === undefined ? undefined : seen(sn);
        const held = !!source?.change && source.change.source && (source.change.op === undefined || source.change.op === grant.op);
        // A silent source is reported as silent, not as an orphan.
        const silent = sn !== undefined && sn < count && seen(sn) === undefined;
        if (!held && !silent)
            lines.push({ kind: 'grant', op: grant.op, source: grant.source });
    }
    for (let n = 0n; n < count; n++) {
        const v = seen(n);
        if (v && !v.held)
            lines.push({ kind: 'not-held', shard: n });
    }
    return lines;
}
const sameShards = (a: bigint[], b: bigint[]) => a.length === b.length && a.every((x, i) => x === b[i]);
/** Adds a segment's line, merged into the last one when they are the same
 * finding on adjacent segments. */
function extend(lines: Line[], line: Line): void {
    const last = lines.at(-1);
    if (last && (last.kind === 'two' || last.kind === 'unserved' || last.kind === 'lost' || last.kind === 'stale' || last.kind === 'unnamed') && last.kind === line.kind && 'lo' in line && last.hi === line.lo) {
        const same = last.kind === 'two' ? sameShards(last.shards, (line as typeof last).shards)
            : last.kind === 'unnamed' ? last.shard === (line as typeof last).shard && last.named === (line as typeof last).named
                : last.kind === 'lost' || last.kind === 'stale' ? last.shard === (line as typeof last).shard && last.op === (line as typeof last).op : true;
        if (same) {
            // A range's count is the range's, not the segment's.
            last.hi = line.hi;
            return;
        }
    }
    lines.push(line);
}

/** `inspect`: what `check` reads of a shard, served while the map is held.
 * Reads only. */
export function inspect(env: Env, store: Store): Reply {
    const held = heldIn(env);
    const [ranges, version] = rangesIn(env);
    const m = env.query('SELECT seen, ended FROM wasmkeep_shard_meta WHERE id = 1')[0];
    const seen = int(m?.[0]) ?? 0n, ended = int(m?.[1]) ?? 0n;
    const views: RangeView[] = ranges.map(r => {
        const size = store.size?.(env, r.lo, r.hi);
        return { lo: r.lo, hi: r.hi, state: r.state, held: r.held, version: r.version, rows: size?.[0], bytes: size?.[1] };
    });
    const c = loadChange(env);
    const change: ChangeView | undefined = c && { source: c.side === 'source', op: c.op, step: c.step, kind: c.kind?.kind ?? '', lo: c.lo, hi: c.hi, peer: c.peer ?? '', round: c.round, sealed: c.sealed };
    return { status: 200, body: encodeShardView({ held, version, seen, ended, ranges: views, change }) };
}
