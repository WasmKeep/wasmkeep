/** What `Admin.clearAside` sends for a range that a shard keeps aside, decided
 * from `check`'s report alone (`aside-vectors.txt`, shared with the Rust SDK). */
import { Writer, toBytes } from './wire';
import { Names, ShardError, U64_MAX, putHi } from './shard-state';
import { lineText, reportClean, blocks, type Line, type ShardView } from './shard-restore';
import { incomplete, type Checked } from './shard-repair';

/** What to do with an aside range: serve it again on the shard that keeps it,
 * or delete its rows. `rows`: how many you have looked at and exported; a
 * range that holds more is refused. `of`: the incarnation of the shard that
 * had them, as `check` gave it (empty from a shard before 0.19). */
export type AsideHow = {
    kind: 'reopen';
} | {
    kind: 'drop';
    rows: bigint;
    of: string;
};
const refused = (m: string): never => { throw new ShardError('refused', m); };
const end = (h: bigint | undefined): bigint => h ?? U64_MAX + 1n;
/** The range's end and the call, or a `refused` error that says why not. */
export function asideDecision(names: Names, report: Checked, shard: bigint, lo: bigint, how: AsideHow): [bigint | undefined, AsideHow] {
    const line = report.lines.find((l): l is Extract<Line, { kind: 'aside' }> => l.kind === 'aside' && l.shard === shard && l.lo === lo) ?? refused('check finds no such aside range');
    const map = report.map ?? refused('no map'), me = names.shard(shard), hi = line.hi;
    const overlaps = (a: bigint, b: bigint | undefined) => a < end(hi) && lo < end(b);
    const over = map.entries.filter(e => overlaps(e.lo, e.hi));
    const view = report.shards[Number(shard)];
    const others = report.shards.flatMap((v, n) => v && BigInt(n) !== shard ? [{ n: BigInt(n), v }] : []);
    // Whether shard `n` serves all of `[a, b)`, by its own ranges.
    const serves = (n: bigint, a: bigint, b: bigint | undefined): boolean => {
        const ranges = (report.shards[Number(n)]?.ranges ?? []).filter(r => r.state === 'serving').sort((x, y) => x.lo < y.lo ? -1 : 1);
        let at = a;
        for (const r of ranges)
            if (r.lo <= at && at < end(r.hi))
                at = end(r.hi);
        return at >= end(b);
    };
    // Version 0: a target's incoming copy, set aside before it was opened.
    const neverOpened = view?.ranges.find(r => r.state === 'aside' && r.lo === lo)?.version === 0n;
    const missing = incomplete(report);
    if (how.kind === 'reopen') {
        // The rules below look for other copies of the range: a shard that did
        // not answer could hold one.
        if (missing)
            refused(`check is not complete (${lineText(missing)}): reopening needs every shard, the keeper and the map`);
        if (others.some(({ v }) => v.ranges.some(r => r.state === 'serving' && overlaps(r.lo, r.hi))))
            refused('another shard already serves part of the range');
        // A copy never opened lacks what its source never sent it (#835): it may
        // be reopened once it is the only copy.
        const other = others.find(({ v }) => v.ranges.some(r => overlaps(r.lo, r.hi)));
        if (neverOpened && other)
            refused(`the range was never opened on ${me}, and ${names.shard(other.n)} holds a range over it: reopen or export that copy first`);
        // The map gives the range to a shard that holds nothing of it, or a copy
        // that was never opened: that copy is not complete, this one is.
        // Reopened here and the other dropped, a repair moves the range to where
        // the map says.
        const onlyUnopened = report.shards.every((v, n) => BigInt(n) === shard || !!v && v.ranges.filter(r => overlaps(r.lo, r.hi)).every(r => r.state === 'aside' && r.version === 0n));
        if (!over.every(e => e.target === me) && !onlyUnopened)
            refused('the map does not name that shard for all of the range');
        return [hi, how];
    }
    // The rows that the operator saw, on the shard that had them.
    const now = view?.incarnation;
    if (now !== undefined && now !== how.of)
        refused(`${me} was put back since its rows were read (${JSON.stringify(how.of)} then, ${now} now): look at them and export them again`);
    const blocking = report.lines.filter(blocks);
    // A copy never opened, beside another shard that serves all of the range
    // though the map does not name it (reopened above): the one line that blocks
    // is that one.
    const beside = neverOpened && !missing && blocking.every(l => l.kind === 'unnamed' && overlaps(l.lo, l.hi)) && others.some(({ n }) => serves(n, lo, hi));
    // Otherwise no line that blocks, and every part of the range served by the
    // shard the map names there. Or the rows keep out a change that brings the
    // range here: its source has it whole until the change has opened. Nothing
    // else blocks then, but that this source still serves the range.
    const brings = (v: ShardView | undefined, a: bigint, b: bigint | undefined): boolean => {
        const c = v?.change;
        return !!c && c.source && c.peer === me && ['copying', 'closed', 'sealed', 'committed'].includes(c.step) && c.lo <= a && end(b) <= end(c.hi);
    };
    const keptOut = (l: Line) => l.kind === 'blocked' && l.shard === shard;
    // Taken on by a repair for a keeper that does not know it, a change goes on
    // without a grant once the rows have gone: no repair can end it until then.
    // It ends a grant that nobody is in only after that.
    const takenOn = (v: ShardView | undefined) => v?.change?.kind === 'move' && brings(v, lo, hi);
    const onlyOut = blocking.some(keptOut) && blocking.every(l => keptOut(l) || l.kind === 'unnamed' && brings(report.shards[Number(l.shard)], l.lo, l.hi) || l.kind === 'ungranted' && takenOn(report.shards[Number(l.shard)]) || l.kind === 'grant' && report.shards.some(takenOn));
    if (!beside && !onlyOut && !reportClean(report))
        refused('check is not clean: drop an aside range only from a clean map');
    const covered = over.every(e => {
        const a = e.lo > lo ? e.lo : lo, b = e.hi === undefined ? hi : hi === undefined || e.hi < hi ? e.hi : hi, named = names.shardNumber(e.target);
        return e.target !== me && named !== undefined && serves(named, a, b) || onlyOut && report.shards.some(v => brings(v, a, b));
    });
    if (!beside && (!over.length || !covered))
        refused('another shard does not serve all of the range');
    const rows = line.rows ?? refused("the store does not count the range's rows");
    // More than the operator saw: some were never looked at. Fewer goes on, since
    // a drop that stopped half way leaves fewer, and the same call must be able
    // to finish it.
    if (rows > how.rows)
        refused(`the range holds ${rows} rows, more than the ${how.rows} given: look at its rows and export them again, then give the new count`);
    // What `check` counted just now: the shard refuses rows that came since.
    return [hi, { kind: 'drop', rows, of: how.of }];
}
/** The body of a shard's `aside` call. A drop names every shard that serves
 * some of the range: each batch rests on them, as they were read. */
export function encodeAside(report: Checked, shard: bigint, lo: bigint, hi: bigint | undefined, how: AsideHow, highest: bigint): Uint8Array {
    const w = putHi(new Writer().u64(lo), hi);
    if (how.kind === 'reopen')
        return w.u64(0).u64(0).u64(highest).finish();
    w.u64(1).u64(how.rows).bytes(toBytes(how.of));
    const servers = report.shards.flatMap((v, n) => v && BigInt(n) !== shard && v.ranges.some(r => r.state === 'serving' && r.lo < end(hi) && lo < end(r.hi)) ? [[BigInt(n), v.incarnation ?? ''] as const] : []);
    w.u64(servers.length);
    for (const [n, of] of servers)
        w.u64(n).bytes(toBytes(of));
    return w.finish();
}
