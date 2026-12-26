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
    // From 0.19; a reader before it ignores what follows the change.
    if (v.marks) {
        w.u64(1);
        for (const r of v.ranges)
            w.u64(opt(r.latest));
        if (v.incarnation !== undefined || v.sdk)
            w.bytes(toBytes(v.incarnation ?? ''));
        if (v.sdk)
            w.u64(v.sdk);
    }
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
            view.incarnation = new TextDecoder().decode(own);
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
/** The keeper or its directory was put back, and no change runs until a
 * repair has confirmed it. Blocks. */
 | {
    kind: 'unconfirmed';
}
/** The directory's class runs an SDK before 0.19, or this one, and cannot note
 * a change: a keeper of 0.19 begins none. Shards serve as before, so it does not
 * block. */
 | {
    kind: 'old-directory';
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
/** A shard that keeps rows aside over the range that change `op` is to bring
 * it: it takes no page of it, and the change waits. Blocks until those rows
 * are cleared. */
 | {
    kind: 'blocked';
    shard: bigint;
    op: bigint;
}
/** The map notes a change that no shard is in: one of its two was put back,
 * and the other ended it with no keeper that knew it. Blocks until `repair`
 * takes the note out. */
 | {
    kind: 'noted';
    op: bigint;
}
/** A range closed by no change: its shard was put back, and waits for the
 * map to say whose it is. Does not make the report unclean. */
 | {
    kind: 'waits';
    shard: bigint;
    lo: bigint;
    hi: bigint | undefined;
}
/** A source put back into its closed window behind its change: its target
 * was activated, or the map names it, so a reopening would make two
 * servers. Or past its seal, for a target that has ended the change and holds
 * nothing of it. Blocks until `repair` takes it on from its commit, or ends
 * it. */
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
}
/** At the end of a repair only: rows of `shard` in a range that the map gives
 * `named`, and that were not compared, since an SDK before 0.19 or a class in
 * TypeScript runs one of the two. Newer ones can be among them. Does not make the
 * report unclean. */
 | {
    kind: 'not-compared';
    shard: bigint;
    named: bigint;
    lo: bigint;
    hi: bigint | undefined;
}
/** At the end of a repair of a map that is not held: `keys` keys of `shard` in a range
 * that the map gives `named`, which lacks them or has something else, and that nobody
 * has accepted. Clients write, so the number is one of a moment: hold the map and repair
 * it to accept them. Does not make the report unclean. */
 | {
    kind: 'left-behind';
    shard: bigint;
    named: bigint;
    lo: bigint;
    hi: bigint | undefined;
    keys: bigint;
};
/** Whether the line makes the report unclean. */
export function blocks(l: Line): boolean { return l.kind !== 'aside' && l.kind !== 'change' && l.kind !== 'not-held' && l.kind !== 'waits' && l.kind !== 'old-directory' && l.kind !== 'not-compared' && l.kind !== 'left-behind'; }
export const span = (lo: bigint, hi: bigint | undefined): string => `${lo.toString(16)}-${hi === undefined ? 'max' : hi.toString(16)}`;
/** The line as `report-vectors.txt` writes it (the Rust SDK's `Display`). */
export function lineText(l: Line): string {
    switch (l.kind) {
        case 'no-number':
        case 'no-map':
        case 'no-keeper':
        case 'unconfirmed': case 'old-directory': return l.kind;
        case 'noted': return `noted ${l.op}`;
        case 'waits': return `waits ${l.shard} ${span(l.lo, l.hi)}`;
        case 'blocked': return `blocked ${l.shard} ${l.op}`;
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
        case 'not-compared': return `not-compared ${l.shard} ${span(l.lo, l.hi)} ${l.named}`;
        case 'left-behind': return `left-behind ${l.shard} ${span(l.lo, l.hi)} ${l.named} ${l.keys}`;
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
const over = (a: {
    lo: bigint;
    hi?: bigint;
}, b: {
    lo: bigint;
    hi?: bigint;
}): boolean => (a.hi === undefined || b.lo < a.hi) && (b.hi === undefined || a.lo < b.hi);
/** Whether a source past its seal, not cleaning yet, waits for a target that
 * has ended its change and holds nothing of it: asked to open, that one says
 * that the change has ended. */
export function neverOpens(c: ChangeView, op: bigint, names: Names, shards: (ShardView | undefined)[]): boolean {
    const n = names.shardNumber(c.peer), t = n === undefined ? undefined : shards[Number(n)];
    return c.source && ['closed', 'sealed', 'committed'].includes(c.step) && c.sealed === c.round
        && !!t && !!t.marks && t.ended >= op && !(t.change && !t.change.source && t.change.op === op) && !t.ranges.some(r => over(r, c));
}
/** The shards of an SDK before 0.19 beside others of 0.19 or later: a held
 * target of 0.19 deletes nothing at their request, and `repair` waits for a
 * change that never ends. */
export function older(names: Names, shards: (ShardView | undefined)[]): string | undefined {
    const by = (marks: boolean) => shards.flatMap((v, n) => v && !!v.marks === marks ? [names.shard(BigInt(n))] : []).join(', ');
    const before = by(false), since = by(true);
    return before && since ? `An SDK before 0.19 runs ${before}, one of 0.19 or later ${since}: while the map is held, the later ones delete nothing for the older ones, and a repair between them does not end. Finish the deployment of the class, so that every shard runs one version, then run repair again.` : undefined;
}
/** Whether this keeper of 0.19 has no map: nobody has set it up, or it was put
 * back to before that, or deleted since. */
export function noMap(k: KeeperStatus | undefined): boolean {
    return k?.incarnation !== undefined && k.directory === undefined && k.note?.kind === 'ended' && k.lastEnded === 0n && k.changes.length === 0;
}
/** The analysis of `check` (ADR 0049, section 9): a pure function of what
 * it read. `shards[n]` is shard `n`'s view, `undefined` if it did not
 * answer; `highest` is the number the listing gave (`undefined`: no
 * inventory). */
export function analyze(names: Names, highest: bigint | undefined, shards: (ShardView | undefined)[], keeper: KeeperStatus | undefined, map: Map | undefined): Line[] {
    const lines: Line[] = [];
    if (highest === undefined)
        lines.push({ kind: 'no-number' });
    // Or the keeper had no answer from it: whether it was put back is not known.
    if (map === undefined || keeper?.unconfirmed && keeper.incarnation !== undefined && keeper.directory === undefined && keeper.note?.kind === 'unknown' && keeper.note.op === undefined)
        lines.push({ kind: 'no-map' });
    if (keeper === undefined)
        lines.push({ kind: 'no-keeper' });
    // Or a map without a keeper that knows it: a repair needs one.
    if (keeper?.unconfirmed || map && noMap(keeper))
        lines.push({ kind: 'unconfirmed' });
    // The keeper begins no change then: a keeper before 0.19 says no incarnation.
    if (keeper?.incarnation !== undefined && keeper.note?.kind === 'older')
        lines.push({ kind: 'old-directory' });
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
        // Back at `closed` with its seal, a source sends the copy again (0.19).
        const sealed = ['sealed', 'committed', 'cleaning', 'finishing'].includes(c.step) || c.step === 'closed' && c.sealed !== 0n && c.sealed === c.round;
        if (!contains(c.lo, c.hi, p) || !sealed || names.shardNumber(c.peer) !== server)
            return false;
        const tv = seen(server);
        return !!tv && tv.ended < (c.op ?? 0n) && !(tv.change && !tv.change.source && tv.change.op === c.op);
    }));
    const lostAt = (p: bigint) => newest(moving.filter(([, c]) => contains(c.lo, c.hi, p) && (c.step === 'cleaning' || c.step === 'finishing') && !reopens(c)));
    // The same, hidden: only a shard that the map does not name serves the
    // point, put back to when it did, and the change that gave the point to
    // the shard it names can never end: that one was put back to before it
    // opened, and the source deletes for nobody else.
    const hiddenAt = (p: bigint, server: bigint, named: string) => {
        const to = names.shardNumber(named), at = lostAt(p);
        if (!at || to === server || at[1].peer !== named || to === undefined)
            return undefined;
        const target = seen(to), op = at[1].op ?? 0n, tc = target?.change;
        return target && target.ended < op && !(tc && !tc.source && tc.op === at[1].op && tc.step === 'open') ? at : undefined;
    };
    // The map's shard has opened this very change, or ended it, and its range
    // waits for the map's word: put back to then, it is whole.
    const waitsAt = (p: bigint, op: bigint, named: string): boolean => {
        const n = names.shardNumber(named), v = n === undefined ? undefined : seen(n), tc = v?.change;
        return !!v && (v.ended >= op || !!tc && !tc.source && tc.op === op && tc.step === 'open') && v.ranges.find(r => contains(r.lo, r.hi, p))?.state === 'closed';
    };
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
            if (at) {
                if (!waitsAt(lo, at[1].op ?? 0n, named))
                    extend(lost, { kind: 'lost', shard: at[0], op: at[1].op ?? 0n, lo, hi });
            }
            else if (!inChange(lo))
                extend(none, { kind: 'unserved', lo, hi });
        }
        else {
            const hidden = hiddenAt(lo, serving[0], named), at = staleAt(lo, serving[0]);
            if (hidden)
                extend(lost, { kind: 'lost', shard: hidden[0], op: hidden[1].op ?? 0n, lo, hi });
            else if (at)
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
            else if (r.state === 'closed' && !(v.change && over(v.change, r)))
                lines.push({ kind: 'waits', shard: n, lo: r.lo, hi: r.hi });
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
    for (const [, c] of moving) {
        const t = names.shardNumber(c.peer), v = t === undefined ? undefined : seen(t);
        if (c.op === undefined || t === undefined || !v || !['copying', 'closed', 'sealed', 'committed'].includes(c.step))
            continue;
        // Not of one that it has ended: its source hears that, and the map decides.
        if (v.ended < c.op && (!v.change || v.change.source || v.change.op !== c.op) && v.ranges.some(r => r.state === 'aside' && over(r, c)))
            lines.push({ kind: 'blocked', shard: t, op: c.op });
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
        if (c.step === 'closed' && c.sealed !== c.round && activatedOrNamed(c, op) || neverOpens(c, op, names, shards))
            lines.push({ kind: 'behind', shard: n, op });
        else if (keeper !== undefined && !granted && !ending)
            lines.push({ kind: 'ungranted', shard: n, op });
        else
            lines.push({ kind: 'change', shard: n, op, step: c.step });
    }
    if (keeper?.note?.kind === 'open') {
        const op = keeper.note.change.op, all: (ShardView | undefined)[] = [];
        for (let n = 0n; n < count; n++)
            all.push(seen(n));
        // A shard that did not answer can be in it, and is reported as silent.
        if (all.every(v => v && v.change?.op !== op))
            lines.push({ kind: 'noted', op });
    }
    if (grant) {
        const sn = names.shardNumber(grant.source);
        const source = sn === undefined ? undefined : seen(sn);
        const held = !!source?.change && source.change.source
            // One that asks, and has ended this very change, asks for another.
            && (source.change.op === undefined ? source.ended < grant.op : source.change.op === grant.op);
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
