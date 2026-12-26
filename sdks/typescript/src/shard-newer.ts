/** The rows that the map leaves behind (ADR 0058, section 5): before its first
 * step, `repair` compares, for each range, the shard that the map names with
 * every other that has rows there, and stops if one has rows that the named
 * one lacks, or has under a lower number, or under the same number with other
 * contents. It goes on only with that very list in hand. */
import { Reader, Writer, toBytes } from './wire';
import { ACCEPTED_TAG, ShardError, num, bytes, type Accepted, type Names } from './shard-state';
import type { Checked, RepairStep } from './shard-repair';
import type { Line } from './shard-restore';

/** One key of a list, for an operator to judge by. A row has no time of its
 * write. */
export interface NewerKey {
    key: Uint8Array;
    /** `gone`: the map's shard has no such key: never had it, or a client
     * deleted it there, and nothing tells the two apart. `older`: under a lower
     * version. `other`: under the very same version, with another value. */
    how: 'gone' | 'older' | 'other';
    /** Its version on the shard that has it, and on the one the map names. */
    here: bigint;
    there: bigint | undefined;
}
/** Rows on a shard that the map does not name for them: `of` and `namedOf` are
 * the incarnations that were read. The counts are of all keys, `keys` are the
 * first `NEWER_KEYS`, those that are not merely gone first. */
export interface Newer extends Accepted {
    keys: NewerKey[];
}
/** How many keys a list shows of each range. */
export const NEWER_KEYS = 100;
/** The list for an operator, one line for a range. */
export function newerText(n: Newer): string {
    const hi = n.hi === undefined ? 'max' : n.hi.toString(16);
    const serves = n.serves ? `shard ${n.shard} serves ${n.lo.toString(16)}-${hi} now, and the map names shard ${n.named} for it: a repair takes it from the one that serves. ` : '';
    if (n.serves && n.of === undefined)
        return `${serves}Their rows cannot be compared`;
    return `${serves}shard ${n.shard} beside shard ${n.named}, which the map names for ${n.lo.toString(16)}-${hi}: ${n.older} keys with an older version there, ${n.other} with the same version and another value, ${n.gone} that are not there (a key that a client deleted looks like this); newest version ${n.latest}`;
}
/** `repair` did nothing yet, or no more: these shards have rows that the map
 * leaves behind. Export them, then call `repair` again with `list`. `first`, if
 * any, is to be read before: the map is older than the shards, and what brings
 * it forward again loses nothing. */
export class NewerError extends ShardError {
    constructor(readonly list: Newer[], readonly first: string | undefined) {
        super('newer', [...list.map(newerText), ...(first === undefined ? [] : [first])].join('\n'));
    }
}
const add = (a: [bigint, bigint], b: [bigint, bigint]): [bigint, bigint] => [BigInt.asUintN(64, a[0] + b[0]), BigInt.asUintN(64, a[1] + b[1])];
type Span = [bigint, bigint | undefined];
function meet(a: Span, b: Span): Span | undefined {
    const lo = a[0] > b[0] ? a[0] : b[0], hi = a[1] === undefined ? b[1] : b[1] === undefined ? a[1] : a[1] < b[1] ? a[1] : b[1];
    return hi === undefined || lo < hi ? [lo, hi] : undefined;
}
/** A range in which a shard has rows, and the map names another shard. */
interface Pair { shard: bigint; named: bigint; lo: bigint; hi: bigint | undefined; serves: boolean }
/** Every such range but those whose rows the plan brings to the named shard, or
 * a running change does. `undefined`: every one. Before the keeper is confirmed nothing
 * brings rows, whatever a change or a plan says: what will become of it is not known,
 * and under the hold no row moves until then. */
export function pairs(names: Names, report: Checked, steps: RepairStep[] | undefined): Pair[] {
    const out: Pair[] = [];
    for (const e of report.map?.entries ?? []) {
        const named = names.shardNumber(e.target), nv = named === undefined ? undefined : report.shards[Number(named)];
        if (named === undefined || !nv)
            continue;
        report.shards.forEach((v, i) => {
            const n = BigInt(i), c = v?.change, sent = nv.change;
            if (!v || n === named)
                return;
            const stopped = (n: bigint) => !steps || steps.some(s => s.kind === 'aside' && s.shard === n || s.kind === 'adopt' && s.shard === n && s.how !== 'commit');
            // The map's shard is sending them this very copy: they came from it. A copy
            // that the plan stops is compared: its source can have been put back to
            // before some of it.
            if (c && !c.source && c.step === 'incoming' && sent && sent.source && sent.op === c.op && sent.peer === names.shard(n) && !stopped(n) && !stopped(named))
                return;
            // On their way there, unless the plan stops them.
            const stops = stopped(n);
            const brings = !!c && c.source && c.peer === e.target && !stops && (['closed', 'sealed', 'committed', 'cleaning'].includes(c.step) || c.kind === 'move' && c.step === 'copying');
            for (const r of v.ranges) {
                const serves = !steps && r.state === 'serving';
                const part = r.rows === 0n && !serves ? undefined : meet([r.lo, r.hi], [e.lo, e.hi]);
                if (!part || brings && meet([c.lo, c.hi], part) || steps?.some(s => s.kind === 'move' && s.shard === n && meet([s.lo, s.hi], part)))
                    continue;
                out.push({ shard: n, named, lo: part[0], hi: part[1], serves });
            }
        });
    }
    return out;
}
/** Those of a pair that cannot be asked: an SDK before 0.19 knows neither of the
 * two calls. */
const older = (report: Checked, p: Pair): bigint[] => [p.shard, p.named].filter(n => !report.shards[Number(n)]?.marks);
/** What the list cannot say: the ranges that it did not compare. Not said, a
 * short list would read as "nothing newer". */
export function notCompared(names: Names, report: Checked): string[] {
    return pairs(names, report, []).flatMap(p => {
        const old = older(report, p).map(n => names.shard(n));
        const range = `${p.lo.toString(16)}-${p.hi === undefined ? 'max' : p.hi.toString(16)}`;
        return old.length ? [`Not compared: the rows of ${names.shard(p.shard)} in ${range}, which the map gives ${names.shard(p.named)}. An SDK before 0.19 runs ${old.join(' and ')}, and cannot say whether a row is newer than the one that is served. Export that range of both and compare before you delete any of it.`] : [];
    });
}
/** The same, as lines of the report that a repair ends with. */
export function linesNotCompared(names: Names, report: Checked, compared = true): Line[] {
    return pairs(names, report, []).filter(p => !compared || older(report, p).length).map(p => ({ kind: 'not-compared', shard: p.shard, named: p.named, lo: p.lo, hi: p.hi }));
}
type Call = (to: string, op: string, body: Uint8Array) => Uint8Array;
/** The list, by the calls of `call` (a shard, an op, a body). Rows that the
 * plan brings to the named shard, or that a running change does, are not on
 * it, nor are those that `notCompared` tells. Each range is compared for the moment
 * of what `known` has accepted of it, or for `now`. */
export function newerList(names: Names, report: Checked, steps: RepairStep[] | undefined, known: Accepted[], now: bigint, call: Call): Newer[] {
    const out: Newer[] = [];
    for (const p of pairs(names, report, steps)) {
        const compares = !older(report, p).length;
        if (!compares && !p.serves)
            continue;
        const found = nothing(report, p, now);
        if (!compares) {
            out.push({ ...found, of: undefined, namedOf: undefined, digest: undefined });
            continue;
        }
        found.at = known.find(a => within(a, found))?.at ?? now;
        compare(names, found, call);
        if (found.gone + found.older + found.other > 0n || found.serves)
            out.push(found);
    }
    return out;
}
/** What two shards have in one range, whatever a plan or a change says of it: what
 * `shard` has that `named` lacks or has otherwise. `undefined`: one of them cannot say. */
export function between(names: Names, report: Checked, shard: bigint, named: bigint, [lo, hi]: Span, now: bigint, call: Call): Newer | undefined {
    const p = { shard, named, lo, hi, serves: false };
    if (older(report, p).length)
        return undefined;
    const found = nothing(report, p, now);
    compare(names, found, call);
    return found;
}
/** A comparison that has not begun. */
function nothing(report: Checked, { shard, named, lo, hi, serves }: Pair, at: bigint): Newer {
    const of = (n: bigint) => report.shards[Number(n)]?.incarnation;
    return { shard, of: of(shard), lo, hi, gone: 0n, older: 0n, other: 0n, latest: 0n, keys: [], named, namedOf: of(named), digest: [0n, 0n], map: report.map?.version ?? 0n, keeperOf: report.keeper?.incarnation, directoryOf: report.keeper?.directory, at, serves };
}
/** Every page of it. */
function compare(names: Names, found: Newer, call: Call): void {
    const { shard, named, lo, hi } = found;
    let after: [Uint8Array, bigint] | undefined;
    do {
        const w = new Writer().u64(lo).u64(hi ?? 0n).bytes(toBytes(names.shard(named)));
        if (after)
            w.bytes(after[0]).u64(after[1]);
        else
            w.bytes(new Uint8Array());
        w.u64(found.at);
        const a = new Reader(call(names.shard(shard), 'beside', w.finish()));
        found.gone += num(a);
        found.older += num(a);
        found.other += num(a);
        const latest = num(a);
        if (latest > found.latest)
            found.latest = latest;
        for (let k = num(a); k > 0n; k--) {
            const key = bytes(a), how = num(a), here = num(a), there = num(a);
            found.keys.push({ key, how: how === 0n ? 'gone' : how === 1n ? 'older' : 'other', here, there: how > 0n ? there : undefined });
        }
        // Those that a client's delete cannot explain first.
        found.keys = [...found.keys.filter(k => k.how !== 'gone'), ...found.keys.filter(k => k.how === 'gone')].slice(0, NEWER_KEYS);
        after = num(a) === 0n ? undefined : [bytes(a), num(a)];
        const one = a.u64(), two = a.u64();
        found.digest = found.digest && one !== undefined && two !== undefined ? add(found.digest, [one, two]) : undefined;
    } while (after);
}
/** Whether `n` is a part of what `a` says: the same two shards, under the same keeper
 * and directory. */
function within(a: Accepted, n: Accepted): boolean {
    return a.shard === n.shard && a.of === n.of && a.named === n.named && a.namedOf === n.namedOf && a.keeperOf === n.keeperOf && a.directoryOf === n.directoryOf
        && a.lo <= n.lo && (a.hi === undefined || n.hi !== undefined && n.hi <= a.hi);
}
/** What of a fresh comparison nobody has accepted: neither the operator of this
 * call, nor one before, as the keeper has it (`kept`). What was accepted holds for
 * exactly those rows, on the same two shards. A row written since, by a client
 * between two holds, makes it another list.
 *
 * A repair can cut a range in two, so what is there now is summed up over the range
 * that was accepted. A shard of 0.19 gives no digest, and judges by its own clock which
 * rows have expired: there the two shards and the range count, as in 0.19, or a session
 * that expires while the operator reads would ask for ever.
 *
 * That a shard serves the range is accepted with it: a list from when it did not says
 * nothing of that. */
export function notAccepted(fresh: Newer[], accepted: Newer[], kept: Accepted[]): Newer[] {
    const holds = (a: Accepted): boolean => {
        let gone = 0n, older = 0n, other = 0n, latest = 0n, digest: [bigint, bigint] | undefined = [0n, 0n];
        for (const n of fresh.filter(n => within(a, n))) {
            gone += n.gone;
            older += n.older;
            other += n.other;
            latest = n.latest > latest ? n.latest : latest;
            digest = digest && n.digest && add(digest, n.digest);
        }
        return !!digest && gone === a.gone && older === a.older && other === a.other && latest === a.latest && digest[0] === a.digest![0] && digest[1] === a.digest![1];
    };
    const good = [...accepted.filter(a => !a.digest || holds(a)), ...kept.filter(a => a.digest && holds(a))];
    // What was not compared then, and is now, is another list.
    return fresh.filter(n => !good.some(a => within(a, n) && (a.digest || !n.digest) && (a.serves || !n.serves)));
}
/** The body of the keeper's `accept-exactly`: what an operator accepted, without
 * the keys, which the digest speaks for. What has none is not kept. */
export function encodeAccepted(all: Accepted[]): Uint8Array {
    const w = new Writer().bytes(toBytes(ACCEPTED_TAG)), kept = all.filter(n => n.digest), text = (t: string | undefined) => toBytes(t ?? '');
    w.u64(kept.length);
    for (const n of kept) {
        w.u64(n.shard).bytes(text(n.of)).u64(n.lo).u64(n.hi ?? 0n).u64(n.named).bytes(text(n.namedOf));
        w.u64(n.gone).u64(n.older).u64(n.other).u64(n.latest).u64(n.digest![0]).u64(n.digest![1]);
        w.u64(n.map).bytes(text(n.keeperOf)).bytes(text(n.directoryOf)).u64(n.at).u64(n.serves ? 1 : 0);
    }
    return w.finish();
}
