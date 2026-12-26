/** `repair` after a restore (ADR 0049, section 9): the record's one rule.
 * The directory decides who serves, rows travel only by the protocol, and
 * nothing is deleted outside it. A pure plan from what `check` read
 * (`repairPlan`, specified by `repair-vectors.txt`), the shard's handler of
 * its steps, and the repair's loop. */
import type { Map } from './directory-state';
import { Reader, Writer } from './wire';
import { toBytes } from './wire';
import { Names, ShardError, putOpen, type OpenChange, invalid, corrupt as corruptState, newChange, num, getHi, putHi, parseRole, end, type ChangeRow, type State, type KeeperStatus, type Accepted, type Reply } from './shard-state';
import { heldIn, loadChange, saveChange, deleteChange, setEnded, outcome, coalesce, rangesIn, transaction, flush, int, pt, optPt, textReply, type Db, type Env } from './shard-node';
import { cancelNow, holdsRange } from './shard-change';
import { lineText, neverOpens, older, reportClean, type Line, type ShardView, type ChangeView } from './shard-restore';
import { linesNotCompared, notAccepted, NewerError, notCompared, type Newer } from './shard-newer';
import { beforeARepair } from './shard-advice';

/** How a repair takes over a change the keeper does not hold: `cancel`
 * (before its seal, its target not activated: cancelled by the protocol; a
 * copy the target has not opened is set aside first, #830),
 * `commit` (the map names its target, or it is past its commit: on from its
 * commit at the map's version), `forget` (its target activated under
 * another history, or it never had its grant: the row forgotten, its range
 * serving again). */
export type Adopt = 'cancel' | 'commit' | 'forget' | 'forget-aside';
/** What a repair read, as it confirms the keeper (ADR 0058, section 5): the
 * map's version, the change that some shard is in, and the incarnation of the
 * directory and of the keeper that said so. */
export interface Read {
    map: bigint;
    directory: string | undefined;
    keeper: string | undefined;
    runs: OpenChange | undefined;
    /** Its source's life, if the keeper is to take that change for its own (0.20). */
    takes?: string;
}
/** One step of a repair, in the order `repairPlan` gives them (the Rust
 * SDK's `RepairStep`). */
export type RepairStep =
/** The keeper's counters raised past every `op` a shard has seen and every
 * shard number the bucket holds. */
{
    kind: 'raise';
    op: bigint;
    shard: bigint;
    /** What this repair read, which confirms a keeper of 0.19. */
    read?: Read;
}
/** The keeper's grant whose source has no change: ended. */
 | {
    kind: 'abandon';
    op: bigint;
}
/** A target's change, `open` with no source: ended. */
 | {
    kind: 'end-target';
    shard: bigint;
    op: bigint;
}
/** A source's change the keeper does not hold (`op` 0: one still asking
 * for its grant), taken over so that it ends under the hold. */
 | {
    kind: 'adopt';
    shard: bigint;
    op: bigint;
    how: Adopt;
    version: bigint;
}
/** A range set aside: refused, kept, never deleted by the module (`op`: the
 * orphan target change that held it `incoming`, ended with it; 0: none). */
 | {
    kind: 'aside';
    shard: bigint;
    lo: bigint;
    hi: bigint | undefined;
    op: bigint;
}
/** An `incoming` range sealed by its last page, which the map names this
 * shard for and no other shard serves: opened, its orphan change ended. */
 | {
    kind: 'open';
    shard: bigint;
    lo: bigint;
    hi: bigint | undefined;
    op: bigint;
    version: bigint;
}
/** A range a shard serves that the map gives to another, with nothing of
 * it on that shard: moved there by the protocol. */
 | {
    kind: 'move';
    shard: bigint;
    lo: bigint;
    hi: bigint | undefined;
};
const span = (lo: bigint, hi: bigint | undefined): string => `${lo.toString(16)}-${hi === undefined ? 'max' : hi.toString(16)}`;
/** The step as `repair-vectors.txt` writes it (the Rust SDK's `Display`). */
export function stepText(s: RepairStep): string {
    switch (s.kind) {
        case 'raise': return `raise op=${s.op} shard=${s.shard}`;
        case 'abandon': return `abandon ${s.op}`;
        case 'end-target': return `end-target ${s.shard} ${s.op}`;
        case 'adopt': return s.how === 'commit' ? `adopt ${s.shard} ${s.op} committed ${s.version}` : `adopt ${s.shard} ${s.op} ${s.how}`;
        case 'aside': return `aside ${s.shard} ${span(s.lo, s.hi)}${s.op > 0n ? ` end ${s.op}` : ''}`;
        case 'open': return `open ${s.shard} ${span(s.lo, s.hi)} end ${s.op} v${s.version}`;
        case 'move': return `move ${s.shard} ${span(s.lo, s.hi)}`;
    }
}
/** What a repair reads: a report of `check`. */
export interface Checked {
    highest: bigint | undefined;
    lines: Line[];
    shards: (ShardView | undefined)[];
    keeper: KeeperStatus | undefined;
    map: Map | undefined;
}
type Span = [
    bigint,
    bigint | undefined
];
function overlaps(a: Span, b: Span): boolean { return (a[1] === undefined || b[0] < a[1]) && (b[1] === undefined || a[0] < b[1]); }
/** The part two ranges share, if any. */
function meet(a: Span, b: Span): Span | undefined {
    if (!overlaps(a, b))
        return undefined;
    const hi = a[1] !== undefined && b[1] !== undefined ? (a[1] < b[1] ? a[1] : b[1]) : a[1] ?? b[1];
    return [a[0] > b[0] ? a[0] : b[0], hi];
}
function pushAside(steps: RepairStep[], shard: bigint, lo: bigint, hi: bigint | undefined): void {
    if (!steps.some(s => s.kind === 'aside' && s.shard === shard && s.lo === lo && s.hi === hi && s.op === 0n))
        steps.push({ kind: 'aside', shard, lo, hi, op: 0n });
}
const refused = (m: string): never => { throw new ShardError('refused', m); };
/** The first line saying that `check` did not see the whole map, if any: a
 * copy such a report does not show may still exist. */
export function incomplete(report: Checked): Line | undefined { return report.lines.find(l => l.kind === 'no-number' || l.kind === 'no-map' || l.kind === 'no-keeper' || l.kind === 'silent' || l.kind === 'beyond'); }
/** The changes that are left over while the keeper is not confirmed, ended at their
 * source, and then their target's copy set aside. This only takes away, and deletes
 * nothing: no cancel, whose `drop` deletes the copy. Not one past its commit, nor one
 * whose target the map names or has opened the range: that is for the confirmed keeper,
 * or the shard that has to serve would lose it. */
function ends(names: Names, report: Checked): RepairStep[] {
    const view = (n: bigint | undefined) => n === undefined ? undefined : report.shards[Number(n)];
    // The changes that stay: their target's copy stays too.
    const stay: bigint[] = [], out: RepairStep[] = [];
    for (const step of repairPlan(names, { ...report, keeper: { ...report.keeper!, unconfirmed: false } })) {
        if (step.kind === 'aside' && !(step.op > 0n && stay.includes(step.op)))
            out.push(step);
        const v = step.kind === 'adopt' ? view(step.shard) : undefined, c = v?.change;
        if (step.kind !== 'adopt' || !v || !c)
            continue;
        const span: Span = [c.lo, c.hi], named = (who: string) => report.map!.entries.some(e => overlaps([e.lo, e.hi], span) && e.target === who);
        const t = view(names.shardNumber(c.peer))?.change, opened = !!t && !t.source && t.op === c.op && t.step === 'open';
        const how = step.how !== 'cancel' ? step.how : named(names.shard(step.shard)) ? 'forget' : 'forget-aside';
        // An SDK before 0.20 asks the keeper before it leaves a range that is closed, or
        // serves it at once: later, then.
        const asks = how === 'forget' && !v.sdk && v.ranges.some(r => (r.state === 'closed' || r.held) && overlaps([r.lo, r.hi], span));
        if (!['asked', 'copying', 'closed', 'sealed'].includes(c.step) || opened || asks || named(c.peer) || how === 'commit')
            stay.push(step.op);
        else
            out.push({ ...step, how });
    }
    return out;
}
/** The plan of a repair (ADR 0049, section 9) from a complete report of
 * `check` with every shard held: a pure function, specified by
 * `repair-vectors.txt`. Refused (`refused`) when the report is incomplete
 * or a shard is not held. Empty when there is nothing the rule can do (the
 * report may still be unclean: what is left is the operator's). */
export function repairPlan(names: Names, report: Checked): RepairStep[] {
    const missing = incomplete(report);
    if (missing)
        refused(`check is not complete (${lineText(missing)}): repair needs every shard, the keeper and the map`);
    const notHeld = report.lines.find(l => l.kind === 'not-held');
    if (notHeld && notHeld.kind === 'not-held')
        refused(`shard ${notHeld.shard} is not held: repair runs only while the hold names the map`);
    // A range lost or stale (#786) is the operator's: no rule brings its
    // writes back, and finishing its change would hide it.
    const gone = report.lines.find(l => l.kind === 'lost' || l.kind === 'stale');
    if (gone)
        refused(`${lineText(gone)}: the range's writes are on no shard that serves it; restore its shards first (the target to after it opened the range, or the source to before its cleaning), then check again`);
    const { highest, map, keeper } = report;
    if (highest === undefined || !map || !keeper)
        return refused('check is not complete');
    const views = report.shards.filter((v): v is ShardView => v !== undefined);
    if (BigInt(views.length) !== highest + 1n)
        refused('check is not complete');
    const view = (n: bigint) => views[Number(n)];
    const steps: RepairStep[] = [];
    // The keeper's counters, past what any shard or the keeper knows.
    let op = keeper.lastEnded;
    for (const g of keeper.changes)
        if (g.op > op)
            op = g.op;
    if (keeper.current && keeper.current.op > op)
        op = keeper.current.op;
    for (const v of views)
        for (const x of [v.seen, v.ended, v.change?.op ?? 0n])
            if (x > op)
                op = x;
    // The change that a shard is in, by either of its two: the map's note
    // stays for that one alone.
    let runs: OpenChange | undefined;
    views.forEach((v, i) => {
        const c = v.change;
        if (!c || c.op === undefined || (runs && c.op < runs.op))
            return;
        const me = names.shard(BigInt(i));
        runs = { op: c.op, lo: c.lo, hi: c.hi, source: c.source ? me : c.peer, target: c.source ? c.peer : me };
    });
    // One that the map holds and that its source still drives, with every row behind its
    // fence: a keeper that was put back takes it for its own again. Else it would grant
    // others beside it, and the end of one of those ends this one too.
    let takes: string | undefined;
    if (runs) {
        const o: OpenChange = runs, n = names.shardNumber(o.source), v = n === undefined ? undefined : views[Number(n)], c = v?.change;
        if (v && c?.source && c.op === o.op && ['closed', 'sealed', 'committed'].includes(c.step)
            && map.entries.every(e => !overlaps([e.lo, e.hi], [o.lo, o.hi]) || e.target === o.target))
            takes = v.incarnation ?? '';
    }
    // A highest number that is too low does not show, unless the map names a
    // shard above it. Its note does: both shards of that change must be read.
    if (keeper.note?.kind === 'open') {
        const o = keeper.note.change;
        if ([o.source, o.target].some(s => { const n = names.shardNumber(s); return n === undefined || n > highest; }))
            refused(`the map's change ${o.op} is between ${o.source} and ${o.target}: read them too`);
    }
    steps.push({ kind: 'raise', op, shard: highest + 1n, read: { map: map.version, directory: keeper.directory, keeper: keeper.incarnation, runs, takes } });
    // The shards that were put back wait for this first. And the keeper speaks
    // for this map only once no shard serves what the map gives another: those
    // that were not put back serve under a later one.
    if (keeper.unconfirmed) {
        const first: RepairStep[] = [];
        views.forEach((v, i) => {
            const n = BigInt(i), others = map.entries.filter(e => e.target !== names.shard(n)), c = v.change;
            for (const r of v.ranges.filter(r => r.state === 'serving'))
                for (const e of others) {
                    const m = meet([e.lo, e.hi], [r.lo, r.hi]);
                    if (!m)
                        continue;
                    let step: RepairStep | undefined;
                    if (!c || !overlaps([c.lo, c.hi], m))
                        pushAside(first, n, m[0], m[1]);
                    else if (c.source)
                        step = { kind: 'adopt', shard: n, op: c.op ?? 0n, how: c.op === undefined ? 'forget' : 'forget-aside', version: map.version };
                    else
                        step = { kind: 'end-target', shard: n, op: c.op ?? 0n };
                    const last = first.at(-1);
                    if (step && !(last && last.kind === step.kind && stepText(last) === stepText(step)))
                        first.push(step);
                }
        });
        if (!first.length)
            first.push(...ends(names, report));
        return first.length ? first : steps;
    }
    for (const l of report.lines)
        if (l.kind === 'grant')
            steps.push({ kind: 'abandon', op: l.op });
    // The target `peer` of a change of `op` over `s` activated: an open
    // change of that op, or a serving range overlapping `s`.
    const activatedAt = (peer: string, op: bigint, s: Span): boolean => {
        const t = names.shardNumber(peer), tv = t === undefined || t >= BigInt(views.length) ? undefined : view(t);
        return !!tv && ((!!tv.change && !tv.change.source && tv.change.op === op && tv.change.step === 'open')
            || tv.ranges.some(r => r.state === 'serving' && overlaps([r.lo, r.hi], s)));
    };
    // A change still asking for its grant (no `op` yet), which the keeper
    // does not hold, or whose grant's target was already activated (under
    // the history the target came back from: the source would copy again
    // onto it): forgotten, as a refusal would.
    views.forEach((v, i) => {
        const n = BigInt(i), c = v.change;
        const asking = !!c && c.source && c.step === 'asked' && c.op === undefined;
        const grant = keeper.current?.source === names.shard(n) ? keeper.current : undefined;
        const activated = !!grant && activatedAt(grant.target, grant.op, c ? [c.lo, c.hi] : [0n, undefined]);
        // The grant's target holding a copy of the grant's op (#835): the
        // source, put back to before it learnt the op, would find that copy
        // ahead of it once the hold is lifted, and the guard would empty
        // it. The ask is forgotten, then the copy set aside, its change
        // ended.
        const t = grant ? names.shardNumber(grant.target) : undefined;
        const tc = t !== undefined && t < BigInt(views.length) ? view(t).change : undefined;
        const copy = !!grant && !!tc && !tc.source && tc.op === grant.op && tc.step === 'incoming';
        if (asking && (!grant || activated || copy))
            steps.push({ kind: 'adopt', shard: n, op: 0n, how: 'forget', version: map.version });
        if (asking && copy)
            steps.push({ kind: 'aside', shard: t!, lo: tc!.lo, hi: tc!.hi, op: grant!.op });
    });
    // A shard whose change holds part of `span`: nothing is set aside there
    // until that change has ended.
    const moving = (n: bigint, s: Span) => { const c = view(n).change; return !!c && overlaps([c.lo, c.hi], s); };
    // Every entry of the map over `span` names `shard`.
    const allNamed = (s: Span, shard: string) => map.entries.filter(e => overlaps([e.lo, e.hi], s)).every(e => e.target === shard);
    for (const l of report.lines) {
        if (l.kind === 'orphan') {
            const c = view(l.shard).change;
            if (c && !c.source && c.step === 'open')
                steps.push({ kind: 'end-target', shard: l.shard, op: l.op });
        }
    }
    // Every source's change with an `op`: the keeper may not hold it
    // (`ungranted`), it may be behind its target (a reopening would make two
    // servers), its target may be activated.
    views.forEach((v, i) => {
        const n = BigInt(i), c = v.change;
        if (!c || !c.source || c.op === undefined)
            return;
        const op = c.op, s: Span = [c.lo, c.hi];
        // One that the keeper has taken over from a repair is the repair's to end still.
        const ungranted = report.lines.some(l => l.kind === 'ungranted' && l.shard === n && l.op === op)
            || (keeper.current?.op === op && keeper.current.state === 'taken');
        const behind = report.lines.some(l => l.kind === 'behind' && l.shard === n && l.op === op);
        // What the target holds of it: a change of this op (knows), one it
        // opened or ended (opened), the range served (serves) or any row
        // over it (holds, which refuses a copy).
        const t = names.shardNumber(c.peer), tv = t === undefined || t >= BigInt(views.length) ? undefined : view(t);
        const tc = tv?.change && !tv.change.source && tv.change.op === op ? tv.change : undefined;
        const ended = !!tv && tv.ended >= op;
        const knows = !!tc;
        const serves = !!tv && tv.ranges.some(r => r.state === 'serving' && overlaps([r.lo, r.hi], s));
        const holds = !!tv && tv.ranges.some(r => overlaps([r.lo, r.hi], s));
        // Nothing but rows that it keeps aside, from before the change. They keep the
        // copy out until the operator has cleared them (blocked), and the source stays
        // behind its fence until then: its rows may be the only good ones. One before
        // 0.19 is cancelled: it would take its target's refusal for an end. So is one
        // whose keeper is before 0.20: put back, it does not know the change, and the
        // next that it grants would end this one.
        const blocked = v.marks && !!keeper.sdk && holds && !!tv && tv.ranges.every(r => r.state === 'aside' || !overlaps([r.lo, r.hi], s));
        // Ended there is a watermark (a drop sets it too): it shows the
        // target opened this op only while it serves the range.
        const opened = tc?.step === 'open' || (ended && serves);
        const named = allNamed(s, c.peer);
        // Set aside only when the map names this shard for none of the range
        // (#686); a range it names in part serves again.
        const namedHere = map.entries.some(e => overlaps([e.lo, e.hi], s) && e.target === names.shard(n));
        const forget: Adopt = namedHere ? 'forget' : 'forget-aside';
        const astray = map.entries.some(e => overlaps([e.lo, e.hi], s) && e.target !== names.shard(n) && e.target !== c.peer);
        const opens = ended || (!!tc && (tc.step === 'open' || tc.sealed !== 0n && tc.sealed === c.round));
        const dead = neverOpens(c, op, names, report.shards);
        const awaited = views.some(v => !!v.change && v.change.source && v.change.peer === names.shard(n));
        // The target holds a copy of this op it has not opened (#835).
        const copy = tc?.step === 'incoming';
        // Its cancel goes on once the target has dropped its copy, and one that has opened
        // refuses. The map gives the range to this source: the target's rows go aside, and
        // that ends the change there.
        if (t !== undefined && keepsOpen(names, report, n, map)) {
            steps.push({ kind: 'aside', shard: t, lo: c.lo, hi: c.hi, op });
            return;
        }
        let how: Adopt | undefined;
        // Taken on by a repair before, and waiting for the rows aside: there is no step
        // for it, and the operator has one.
        const fenced = ['closed', 'sealed', 'committed'].includes(c.step), waits = fenced && blocked && named && !ended && c.kind === 'move';
        // The directory was put back, and the map gives the range to this source again. Its
        // target takes no copy, so it would not hear that; and it need not wait for those
        // rows. A shard before 0.20 cancels no change that late.
        const back = fenced && blocked && !ended && !!v.sdk && allNamed(s, names.shard(n));
        if (back)
            how = 'cancel';
        switch (back || waits ? '' : c.step) {
            // Past its commit, but the keeper or the map put back: it ends
            // under the hold, its target holding the range.
            case 'committed':
            case 'cleaning':
            case 'finishing':
                // Cleaning, a source asks its target until it opens. One that
                // holds nothing of the change never will (put back, the range
                // served by another shard, or it were lost): the rows left go
                // aside. A shard before 0.19 knows no such step.
                how = v.marks && c.step !== 'committed' && (ungranted || !named) && !opens ? 'forget-aside'
                    : ungranted || !named || (c.step === 'committed' && dead) ? 'commit' : undefined;
                break;
            case 'cancelling':
                // Granted, it goes on by itself, but not while the map is held:
                // taken over if another shard's change waits for this one's end.
                how = ungranted || awaited ? 'cancel' : undefined;
                break;
            // Fenced, its target activated or named by the map: on from its
            // commit (the target keeps the newest copy).
            case 'closed':
            case 'sealed':
                // Its target has ended the change, and holds nothing of it: it
                // never opens the range. Served here again if the map says so.
                if (dead) {
                    how = namedHere ? 'cancel' : 'forget-aside';
                    break;
                }
                // Its target's copy of a later round (#835): the source was
                // put back past a reopening, and the copy holds rows of the
                // round it lost. Taken on from its commit, the target would
                // refuse its `open` as not sealed and the guard would empty
                // the copy: cancelled instead, the copy set aside first.
                if (copy && tc.round > c.round) {
                    how = 'cancel';
                    break;
                }
                // Only onto a target that opened this op, or one the map
                // names that knows it or holds nothing of the range but rows
                // aside (one serving it under another history refuses the
                // copy: forgotten instead).
                how = opened || (named && !ended && (knows || !holds || blocked)) ? 'commit' : serves ? forget
                    // So is one whose range the map gives to a third shard: it
                    // was put back since, and refuses the commit.
                    : ungranted || behind || astray ? 'cancel'
                    // Its target has ended the change and keeps rows aside: a
                    // repair was cut off between the two. Left so, a shard before
                    // 0.19 would commit once the hold is lifted, take "ended" for
                    // opened, and delete the only rows that anybody serves.
                    : ended && !knows ? (namedHere ? 'cancel' : 'forget-aside') : undefined;
                break;
            case 'copying':
                // Ungranted, or its target holding a copy (#835): a source
                // put back inside its copy, the keeper still granting, would
                // find that copy ahead of it once the hold is lifted, and the
                // guard would empty it. Cancelled under the hold, the copy set
                // aside first. One whose target holds nothing is left alone.
                // One whose target has ended the change copies to nobody: a
                // repair was cut off between the two.
                how = opened || serves ? forget : ungranted || copy || (ended && !knows) ? 'cancel' : undefined;
                break;
        }
        // A copy at the target: forgotten here, never cancelled (below).
        const past = ['cancelling', 'cleaning', 'finishing'].includes(c.step), parted = how === 'cancel' && copy && !past;
        // A range that serves again after a reopening is held until the bucket has
        // it. A shard before 0.18.6 that forgets its change there never releases it,
        // if its store is the app's own. So that one is cancelled, after its target's
        // copy is aside: it still copies, so nothing is committed if a repair stops
        // between the two.
        const held = parted && forget === 'forget' && v.ranges.some(r => r.held && overlaps([r.lo, r.hi], s));
        if (parted && !held)
            how = forget;
        const serving = (o: ShardView, parts: Span[]): Span[] => o.ranges.filter(r => r.state === 'serving').flatMap(r => parts.map(p => meet([r.lo, r.hi], p)).filter((m): m is Span => !!m));
        // A closed range that serves again, beside another shard that serves
        // it: at most one may. Not here if the map names this shard for none of
        // it; else the others' parts that it names here go aside first. Not
        // while one of them is in a change: the next round plans again.
        const again = (c.step === 'closed' || c.step === 'sealed') && (how === 'forget' || how === 'cancel');
        const beside: [bigint, Span][] = again ? views.flatMap((o, x) => BigInt(x) === n ? [] : serving(o, [s]).map((m): [bigint, Span] => [BigInt(x), m])) : [];
        if (beside.length && !namedHere)
            how = 'forget-aside';
        const before: [bigint, Span][] = [];
        for (const e of map.entries.filter(e => e.target === names.shard(n)))
            for (const [x, part] of beside) {
                const m = meet([e.lo, e.hi], part);
                if (m)
                    before.push([x, m]);
            }
        // Taken on to its commit, a change has its target open the range, where
        // a shard put back into a change of its own can serve it still. One that
        // only asked, forgotten above, is no longer in a change: what it serves
        // there goes aside in this plan. Only what the map gives another shard.
        const asked = (x: bigint) => steps.some(s => s.kind === 'adopt' && s.op === 0n && s.shard === x);
        const old: [bigint, Span][] = [];
        if (how === 'commit')
            views.forEach((o, i) => {
                const x = BigInt(i);
                if (x === n || names.shard(x) === c.peer)
                    return;
                for (const e of map.entries.filter(e => e.target !== names.shard(x)))
                    for (const part of serving(o, [s])) {
                        const m = meet([e.lo, e.hi], part);
                        if (m)
                            old.push([x, m]);
                    }
            });
        // One in a change that began has to leave it first, by a step of this
        // plan or by itself: the next plan sees which.
        if (old.some(([x, m]) => !asked(x) && moving(x, m)))
            return;
        for (const [x, m] of old)
            pushAside(steps, x, m[0], m[1]);
        if (before.some(([x, m]) => moving(x, m)))
            return;
        for (const [x, m] of before)
            pushAside(steps, x, m[0], m[1]);
        // The source first, with `forget`: it asks the target nothing, so the copy
        // stays, which may hold rows newer than what the source serves (#830; no
        // line of `check` tells a source put back from a keeper put back). A cancel
        // would drop it. Then the copy goes aside, its change ended with it: kept,
        // reported, the operator's. The next round ends the grant that nobody is in.
        // The target first, and a repair cut off between the two, a source of an SDK
        // before 0.19 took "ended" for opened, and deleted its rows. One cancelling
        // already sent its target nothing past what it holds.
        const own: RepairStep[] = how ? [{ kind: 'adopt', shard: n, op, how, version: map.version }] : [];
        if (!held)
            steps.push(...own);
        if (t !== undefined && copy && (parted || how === 'forget-aside' && !past))
            steps.push({ kind: 'aside', shard: t, lo: tc.lo, hi: tc.hi, op });
        if (held)
            steps.push(...own);
    });
    // Incoming ranges no change brings: opened when sealed and the map names
    // their shard for all of them (any other shard serving some of them is
    // set aside first); otherwise kept aside.
    for (const l of report.lines) {
        if (l.kind !== 'incoming')
            continue;
        const s: Span = [l.lo, l.hi], me = names.shard(l.shard);
        const c = view(l.shard).change;
        const row: ChangeView | undefined = c && !c.source && c.lo === l.lo && c.hi === l.hi ? c : undefined;
        const op = row?.op ?? 0n;
        const others: [bigint, bigint, bigint | undefined][] = [];
        views.forEach((v, i) => {
            if (BigInt(i) === l.shard)
                return;
            for (const r of v.ranges)
                if (r.state === 'serving') {
                    const m = meet([r.lo, r.hi], s);
                    if (m)
                        others.push([BigInt(i), m[0], m[1]]);
                }
        });
        // Nothing opens while another shard holds part of the range in a
        // change: it may reopen or serve it. Not one with no source, which ends
        // no more by itself: two such copies would wait for each other.
        const orphan = (n: bigint) => report.lines.some(x => x.kind === 'orphan' && x.shard === n);
        if (others.some(([n, a, b]) => moving(n, [a, b])) || views.some((_, i) => BigInt(i) !== l.shard && !orphan(BigInt(i)) && moving(BigInt(i), s)))
            continue;
        if (l.sealed > 0n && op > 0n && allNamed(s, me)) {
            for (const [n, a, b] of others)
                pushAside(steps, n, a, b);
            steps.push({ kind: 'open', shard: l.shard, lo: l.lo, hi: l.hi, op, version: map.version });
        }
        else
            steps.push({ kind: 'aside', shard: l.shard, lo: l.lo, hi: l.hi, op });
    }
    // Served by two: every shard the map does not name is set aside.
    for (const l of report.lines) {
        if (l.kind !== 'two')
            continue;
        for (const n of l.shards)
            for (const e of map.entries.filter(e => e.target !== names.shard(n))) {
                const m = meet([e.lo, e.hi], [l.lo, l.hi]);
                if (m && !moving(n, m))
                    pushAside(steps, n, m[0], m[1]);
            }
    }
    // Served by one shard the map does not name: moved to the shard it names
    // when that shard holds nothing of the range; set aside when it holds
    // some; left for later while that shard is in a change.
    views.forEach((v, i) => {
        const n = BigInt(i);
        for (const r of v.ranges.filter(r => r.state === 'serving'))
            for (const e of map.entries.filter(e => e.target !== names.shard(n))) {
                const m = meet([e.lo, e.hi], [r.lo, r.hi]);
                if (!m)
                    continue;
                const aside = steps.some(s => s.kind === 'aside' && s.shard === n && overlaps([s.lo, s.hi], m));
                // A range two shards serve is the rule above's.
                const two = report.lines.some(l => l.kind === 'two' && overlaps([l.lo, l.hi], m));
                if (aside || two || moving(n, m))
                    continue;
                const t = names.shardNumber(e.target);
                if (t === undefined || t >= BigInt(views.length))
                    continue;
                const tv = view(t);
                // Fenced, and deleting nothing yet, a source brings the same
                // range there: what it holds came after what an unnamed shard
                // was put back to (#943).
                const brought = views.some(({ change: c }) => !!c && c.source && ['closed', 'sealed', 'committed'].includes(c.step) && c.peer === e.target && overlaps([c.lo, c.hi], m));
                if (brought || tv.ranges.some(x => overlaps([x.lo, x.hi], m)))
                    pushAside(steps, n, m[0], m[1]);
                else if (!tv.change && !v.change)
                    steps.push({ kind: 'move', shard: n, lo: m[0], hi: m[1] });
            }
    });
    return steps;
}

/** The body of a shard's `repair` call for a step, for the incarnation `of`
 * of that shard alone; `undefined` for a step that is the keeper's. */
export function encodeStep(s: RepairStep, of?: string): Uint8Array | undefined {
    const w = new Writer();
    switch (s.kind) {
        case 'raise':
        case 'abandon': return undefined;
        case 'aside':
            putHi(w.u64(0).u64(s.lo), s.hi).u64(s.op);
            break;
        case 'open':
            putHi(w.u64(1).u64(s.lo), s.hi).u64(s.op).u64(s.version);
            break;
        case 'end-target':
            w.u64(2).u64(s.op);
            break;
        case 'move':
            putHi(w.u64(3).u64(s.lo), s.hi);
            break;
        case 'adopt':
            w.u64(4).u64(s.op).u64(s.how === 'cancel' ? 0 : s.how === 'commit' ? 1 : s.how === 'forget' ? 2 : 3).u64(s.version);
            break;
    }
    if (of !== undefined)
        w.bytes(toBytes(of));
    return w.finish();
}
/** The shard a step is sent to; `undefined` for the keeper's. */
export function stepShard(s: RepairStep): bigint | undefined { return s.kind === 'raise' || s.kind === 'abandon' ? undefined : s.shard; }
/** What a shard reads from a `repair` call (the shard number is its own). */
export function decodeStep(body: Uint8Array, shard: bigint): RepairStep {
    const r = new Reader(body);
    let step: RepairStep;
    switch (num(r)) {
        case 0n: {
            const lo = num(r), hi = getHi(r, lo);
            step = { kind: 'aside', shard, lo, hi, op: num(r) };
            break;
        }
        case 1n: {
            const lo = num(r), hi = getHi(r, lo);
            step = { kind: 'open', shard, lo, hi, op: num(r), version: num(r) };
            break;
        }
        case 2n:
            step = { kind: 'end-target', shard, op: num(r) };
            break;
        case 3n: {
            const lo = num(r), hi = getHi(r, lo);
            step = { kind: 'move', shard, lo, hi };
            break;
        }
        case 4n: {
            const op = num(r), h = num(r);
            if (h > 3n)
                invalid();
            step = { kind: 'adopt', shard, op, how: h === 0n ? 'cancel' : h === 1n ? 'commit' : h === 2n ? 'forget' : 'forget-aside', version: num(r) };
            break;
        }
        default: return invalid();
    }
    end(r);
    return step;
}
/** The body of the keeper's `raise` call. Without `read` it raises the
 * counters and confirms nothing. */
export function encodeRaise(op: bigint, shard: bigint, read?: Read): Uint8Array {
    const w = new Writer().u64(op).u64(shard);
    if (read) {
        w.u64(read.map).u64(read.runs ? 1 : 0);
        if (read.runs)
            putOpen(w, read.runs);
        w.bytes(toBytes(read.directory ?? '')).bytes(toBytes(read.keeper ?? ''));
        // Not read by a keeper of 0.19, which does the rest.
        if (read.takes !== undefined)
            w.bytes(toBytes(read.takes));
    }
    return w.finish();
}

/** Answers once the bucket holds what the step wrote. */
function flushed(env: Env, s: string): Reply { return flush(env) ? textReply(200, s) : textReply(503, 'not durable: still uploading'); }
/** Makes `[lo, hi)` a row of its own, cut out of the row that holds it in
 * one of `states`: the pieces before and after keep that row's state,
 * version and mark. `false` if no such row holds it. */
function isolate(db: Db, lo: bigint, hi: bigint | undefined, states: State[]): boolean {
    const r = rangesIn(db)[0].find(r => states.includes(r.state) && holdsRange(r.lo, r.hi, lo, hi));
    if (!r)
        return false;
    if (r.lo === lo && r.hi === hi)
        return true;
    db.exec('DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1', [pt(r.lo)]);
    const pieces: Span[] = [[lo, hi]];
    if (r.lo < lo)
        pieces.push([r.lo, lo]);
    if (hi !== undefined && (r.hi === undefined || hi < r.hi))
        pieces.push([hi, r.hi]);
    for (const [a, b] of pieces)
        db.exec('INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version, held) VALUES (?1, ?2, ?3, ?4, ?5)', [pt(a), optPt(b), r.state, r.version, r.held ? 1n : 0n]);
    return true;
}
const overlapsRow = (c: ChangeRow, lo: bigint, hi: bigint | undefined) => overlaps([c.lo, c.hi], [lo, hi]);
/** A step of a repair at this shard (`POST repair`), served only while the
 * hold names its map. Each answers once the bucket holds what it wrote. */
export function serveRepair(env: Env, body: Uint8Array): Reply {
    if (!heldIn(env))
        return textReply(409, 'refused: repair runs only while the map is held');
    const role = parseRole(env.me().name);
    if (role.kind !== 'shard')
        invalid();
    const step = decodeStep(body, role.number), row = loadChange(env), now = env.nowMs();
    switch (step.kind) {
        case 'aside': {
            const { lo, hi, op } = step;
            const ends = op > 0n && !!row && row.side === 'target' && row.op === op && row.lo === lo && row.hi === hi;
            if (!ends && row && overlapsRow(row, lo, hi))
                return textReply(409, 'busy: a change holds that range');
            const done = transaction(env, false, db => {
                if (!isolate(db, lo, hi, ['serving', 'incoming', 'aside']))
                    return false;
                db.exec("UPDATE wasmkeep_shard_ranges SET state = 'aside', held = 0 WHERE lo = ?1", [pt(lo)]);
                if (ends) {
                    deleteChange(db);
                    setEnded(db, op);
                }
                return true;
            });
            return done ? flushed(env, 'aside') : textReply(409, 'refused: no such range here');
        }
        case 'open': {
            const { lo, hi, op, version } = step;
            const ok = !!row && row.side === 'target' && row.op === op && row.step === 'incoming' && row.sealed > 0n && row.lo === lo && row.hi === hi;
            if (!ok)
                return textReply(409, 'refused: no sealed incoming change of that op');
            transaction(env, false, db => {
                if (db.exec("UPDATE wasmkeep_shard_ranges SET state = 'serving', held = 0, version = ?1 WHERE lo = ?2 AND hi IS ?3 AND state = 'incoming'", [version, pt(lo), optPt(hi)]) !== 1n)
                    corruptState();
                db.exec('UPDATE wasmkeep_shard_meta SET version = max(version, ?1) WHERE id = 1', [version]);
                coalesce(db);
                deleteChange(db);
                setEnded(db, op);
            });
            // Its rows' expiry is this shard's alarm from now on.
            const at = env.alarm();
            if (at === undefined || at > now)
                env.setAlarm(now);
            return flushed(env, 'open');
        }
        case 'end-target': {
            const ok = !!row && row.side === 'target' && row.op === step.op && row.step === 'open';
            if (!ok)
                return textReply(409, 'refused: no open target change of that op');
            transaction(env, false, db => { deleteChange(db); setEnded(db, step.op); });
            return flushed(env, 'ended');
        }
        case 'move': {
            const { lo, hi } = step;
            if (row)
                return textReply(409, `busy: a change is in progress (step ${row.step})`);
            if (!rangesIn(env)[0].some(r => r.state === 'serving' && !r.held && holdsRange(r.lo, r.hi, lo, hi)))
                return textReply(409, 'refused: this shard does not serve that range');
            const c = newChange('source', 'asked', lo, hi, now);
            env.exec('UPDATE wasmkeep_shard_meta SET asks = max(asks + 1, ?1) WHERE id = 1', [now]);
            c.request = new Writer().u64(int(env.query('SELECT asks FROM wasmkeep_shard_meta WHERE id = 1')[0]?.[0]) ?? corruptState()).finish();
            c.kind = { kind: 'move' };
            saveChange(env, c);
            if (!flush(env)) {
                env.setAlarm(now + 50n);
                return textReply(503, 'not durable: still uploading');
            }
            env.setAlarm(now);
            return { status: 200, body: new Writer().bytes(c.request).finish() };
        }
        case 'adopt': {
            const { op, how, version } = step;
            if (how === 'forget' || how === 'forget-aside') {
                const c = row && row.side === 'source' && row.op === (op > 0n ? op : undefined) && ['asked', 'copying', 'closed', 'sealed'].includes(row.step) ? row : undefined;
                if (!c)
                    return textReply(409, 'refused: no such change to forget here');
                transaction(env, false, db => {
                    if (how === 'forget-aside') {
                        // The map does not name this shard for it: never
                        // served again, kept.
                        if (db.exec("UPDATE wasmkeep_shard_ranges SET state = 'aside', held = 0 WHERE lo = ?1 AND hi IS ?2 AND state IN ('serving', 'closed')", [pt(c.lo), optPt(c.hi)]) !== 1n)
                            corruptState();
                    }
                    else
                        // Its range serves again, as before the change; the
                        // next round sees what the other shards hold of it. One
                        // that serves already can still be held.
                        db.exec("UPDATE wasmkeep_shard_ranges SET state = 'serving', held = 0 WHERE lo = ?1 AND state IN ('closed', 'serving')", [pt(c.lo)]);
                    db.exec('DELETE FROM wasmkeep_shard_delta');
                    deleteChange(db);
                    if (op > 0n)
                        setEnded(db, op);
                    coalesce(db);
                    outcome(db, c.request, c.op, 'refused: forgotten by a repair', now);
                });
                return flushed(env, 'forgotten');
            }
            const c = row && row.side === 'source' && row.op === op ? row : undefined;
            if (!c)
                return textReply(409, 'refused: no change of that op here');
            const after = ['committed', 'cleaning', 'finishing', 'cancelling'].includes(c.step);
            if (!after) {
                if (how === 'commit' && (c.step === 'closed' || c.step === 'sealed')) {
                    // Fenced, the map names the target: on from the commit (an
                    // open the target refuses as not sealed sends the copy
                    // again, the guard).
                    c.step = 'committed';
                    c.version = version;
                    // Past the seal from now on: a copy sent again (the
                    // guard) never reopens the range.
                    c.sealed = c.round;
                }
                else if (how === 'cancel')
                    cancelNow(env, c, now);
                else
                    return textReply(409, 'refused: that change cannot be taken over so');
            }
            c.kind = { kind: 'move' };
            c.retryAt = 0n;
            c.backoff = 0n;
            saveChange(env, c);
            env.setAlarm(now);
            return flushed(env, 'adopted');
        }
        default: return invalid();
    }
}

/** Said of a step for another incarnation of its shard than the one that was
 * read: the plan is made again. */
const PUT_BACK = 'this shard was put back since it was read';
/** What a repair's loop reaches: `check`, a step's call, and a wait. */
export interface RepairIo<R extends Checked> {
    report(): R;
    /** `of`: the incarnation of the step's shard that the plan has read. */
    apply(step: RepairStep, of?: string): void;
    /** Waits a little; `false` once the repair's time is out. */
    wait(): boolean;
    /** The plan of a report: `repairPlan` when absent (a test sets it). */
    plan?(names: Names, report: R): RepairStep[];
    /** The rows that the map leaves behind, as the shards say now. */
    newer?(report: R, steps: RepairStep[] | undefined, known: Accepted[]): Newer[];
    /** What the first of two shards has in a range that the second lacks or has
     * otherwise, now; `undefined`: they cannot say. */
    between?(report: R, shard: bigint, named: bigint, range: Span): Newer | undefined;
    /** The keeper keeps what the operator accepted. */
    accept?(list: Newer[]): void;
}
/** Whether shard `n` cancels a change whose target has opened the range and serves it,
 * though the map gives all of it to `n`. Or keeps it aside, and is of an SDK before 0.20:
 * that one refuses the cancel for good, since it does not say that it serves none of it. */
function keepsOpen(names: Names, report: Checked, n: bigint, map: Map): boolean {
    const c = report.shards[Number(n)]?.change, t = c && names.shardNumber(c.peer), v = t === undefined ? undefined : report.shards[Number(t)], row = v?.change;
    if (!c?.source || c.step !== 'cancelling' || !row || row.source || row.op !== c.op || row.step !== 'open')
        return false;
    return map.entries.every(e => !overlaps([e.lo, e.hi], [c.lo, c.hi]) || e.target === names.shard(n))
        && v!.ranges.some(r => (r.state === 'serving' || r.state === 'aside' && !v!.sdk) && overlaps([r.lo, r.hi], [c.lo, c.hi]));
}
/** Whether a change the repair started or took over is still running: a
 * source's change of the kind `move`. */
function repairing(r: Checked): boolean { return r.shards.some(v => !!v?.change && v.change.source && v.change.kind === 'move'); }
/** Whether the keeper grants a change that this plan does not end: it starts
 * no move then. */
const busyWith = (r: Checked, steps: RepairStep[]): boolean => !!r.keeper?.current && !steps.some(s => s.kind === 'abandon');
/** Whether a repair would do more now than raise the keeper's counters. */
export function acts(r: Checked, steps: RepairStep[]): boolean {
    const busy = busyWith(r, steps);
    // `raise` confirms a keeper that was put back, has it take a change over that it does
    // not know, and takes a note out.
    const foreign = r.lines.some(l => l.kind === 'ungranted');
    return steps.some(s => s.kind === 'raise' ? (foreign && s.read?.takes !== undefined) || !!r.keeper?.unconfirmed || r.lines.some(l => l.kind === 'noted') : s.kind !== 'move' || !busy);
}
/** The repair's loop (ADR 0049, section 9): `check`, the plan, its steps
 * (one move at a time, waited for), then `check` again, until the report
 * is clean with nothing to end (#835) or a plan repeats (what is left is
 * the operator's). Returns the last report; `not-built` when its time ran
 * out while a move was running.
 *
 * Before its first step, before each later plan and at its end it asks which
 * rows the map leaves behind (ADR 0058, section 5): what `accepted` does not
 * speak of ends it, with a `NewerError`. */
export function repairRun<R extends Checked>(names: Names, io: RepairIo<R>, accepted: Newer[] = []): R {
    // What nobody has accepted yet, as it is now; and the whole list.
    const unseen = (report: R, planned: RepairStep[]): [Newer[], Newer[]] => {
        // The steps that can bring rows to the shard that the map names. Not before the
        // keeper is confirmed: nothing is planned for what comes after that.
        const steps = report.keeper?.unconfirmed ? undefined : planned;
        const kept = report.keeper?.accepted ?? [];
        const all = io.newer?.(report, steps, [...accepted, ...kept]) ?? [];
        let list = notAccepted(all, accepted, kept);
        // Shown as they are now, not as of the moment of an earlier list.
        if (list.length && accepted.length + kept.length) {
            const left = list;
            list = (io.newer?.(report, steps, []) ?? []).filter(n => left.some(o => o.shard === n.shard && o.named === n.named && o.lo === n.lo && o.hi === n.hi));
        }
        return [list, all];
    };
    // Ends it with that, if there is anything; else answers the whole list.
    const told = (report: R, planned: RepairStep[]): Newer[] => {
        const [list, all] = unseen(report, planned);
        const first = beforeARepair(names, report), said = [...(first === undefined ? [] : [first]), ...notCompared(names, report)];
        if (list.length)
            throw new NewerError(list, said.length ? said.join(' ') : undefined);
        return all;
    };
    // The one way out: however the rounds end, what the map leaves behind is told. Held,
    // that ends the repair. Not held, clients write, and by the time that a list is
    // accepted it is another one: then it is information, and lines say it.
    const report = rounds(names, io, accepted, told), left: Line[] = [];
    let compared = true;
    if (report.lines.some(l => l.kind === 'not-held')) {
        try {
            for (const n of unseen(report, [])[0]) {
                const keys = n.gone + n.older + n.other;
                if (keys > 0n)
                    left.push({ kind: 'left-behind', shard: n.shard, named: n.named, lo: n.lo, hi: n.hi, keys });
            }
        }
        catch {
            // A map in full run may not answer in time: its shard uploads first. The
            // report is no worse for it.
            compared = false;
        }
    }
    else
        told(report, []);
    // Nor does an empty list pass for one that says that nothing is newer.
    return { ...report, lines: [...report.lines, ...left, ...linesNotCompared(names, report, compared)] };
}
/** A change is not taken on from its commit where its target is ahead: has a row that is
 * newer than the source's, or another of the same version. The commit has the source send
 * its own over it, so that copy goes aside first. A target that only lacks rows gets them,
 * which is what the commit is for, and the source is never set aside here: its rows may be
 * the only ones. Nor is a target that has opened the change, which no commit writes over.
 * Two that cannot compare go on, as they always did. */
export function keptApart<R extends Checked>(names: Names, io: RepairIo<R>, report: R, steps: RepairStep[]): RepairStep[] {
    return steps.map((step): RepairStep => {
        if (step.kind !== 'adopt' || step.how !== 'commit')
            return step;
        const c = report.shards[Number(step.shard)]?.change, peer = c && names.shardNumber(c.peer), t = peer === undefined ? undefined : report.shards[Number(peer)];
        if (!c || peer === undefined || !t)
            return step;
        const opened = t.ended >= step.op || (!!t.change && !t.change.source && t.change.op === c.op && t.change.step === 'open');
        // A source that cleans has its target's word that it has opened.
        if (opened || !['closed', 'sealed', 'committed'].includes(c.step))
            return step;
        const n = io.between?.(report, peer, step.shard, [c.lo, c.hi]);
        return n && n.older + n.other > 0n ? { kind: 'aside', shard: peer, lo: c.lo, hi: c.hi, op: step.op } : step;
    });
}
function rounds<R extends Checked>(names: Names, io: RepairIo<R>, accepted: Newer[], told: (report: R, steps: RepairStep[]) => Newer[]): R {
    let last: string | undefined, kept = !accepted.length;
    for (;;) {
        const report = io.report();
        // A move is waited for only while nothing in the report says that no
        // wait brings it on: rows aside in its way are the operator's to clear;
        // a range lost or stale is refused by the plan, which says what mends
        // it; and a keeper that is not confirmed comes first.
        const has = (...kinds: Line['kind'][]) => report.lines.some(l => kinds.includes(l.kind));
        // Not yet while the keeper has still to take that change over: it was in an
        // older one, which this repair has ended since.
        const foreign = !!report.keeper?.sdk && has('blocked') && has('ungranted');
        // Nor on a cancel whose target serves the range still: the plan has a step for that.
        const map = report.map, refused = !!map && report.shards.some((_, n) => keepsOpen(names, report, BigInt(n), map));
        if (repairing(report) && !report.keeper?.unconfirmed && !foreign && !refused) {
            if (has('blocked')) {
                // No wait brings it on. What else there is to do is done, and then it ends.
                let more = false;
                try {
                    more = acts(report, io.plan ? io.plan(names, report) : repairPlan(names, report));
                }
                catch (e) {
                    if (!(e instanceof ShardError && e.kind === 'refused'))
                        throw e;
                }
                if (!more)
                    return report;
            }
            else if (!has('lost', 'stale')) {
                if (!io.wait()) {
                    const why = older(names, report.shards);
                    throw new ShardError('not-built', why ? `repair is moving a range, and cannot end: ${why}` : 'repair is moving a range: keep the map held, and run repair again');
                }
                continue;
            }
        }
        // A clean report may still hold a change the hold must end (#835: a
        // source put back inside its copy, the keeper still granting, its
        // target holding a copy the guard would empty once the hold is
        // lifted). Its plan runs when it has a step past the counters.
        let steps: RepairStep[];
        const plan = (r: R) => io.plan ? io.plan(names, r) : repairPlan(names, r);
        if (reportClean(report)) {
            try {
                steps = plan(report);
            }
            catch (e) {
                // A refused plan (a shard not held) leaves it as it is; any
                // other error is raised (#850).
                if (e instanceof ShardError && e.kind === 'refused')
                    return report;
                throw e;
            }
            if (!acts(report, steps)) {
                // Nothing else to do, but for the keeper's counters: one of an SDK before
                // 0.19, or in TypeScript, does not notice that it was put back, and would give
                // a number a second time. The counters alone, which change nothing if they
                // are high enough.
                // Then the report is read again: a part can be put back meanwhile,
                // and the answer, with its list, is from after the last step.
                if (last !== undefined)
                    return report;
                const list = told(report, steps);
                if (!kept) {
                    // Or the next repair of a map that is clean asks again.
                    io.accept?.(list);
                    kept = true;
                }
                for (const s of steps)
                    if (s.kind === 'raise')
                        io.apply({ kind: 'raise', op: s.op, shard: s.shard });
                last = 'raised';
                continue;
            }
        }
        else
            steps = plan(report);
        steps = keptApart(names, io, report, steps);
        // Before the first step, and before each plan: the one that confirms the keeper
        // too, with nothing between the two.
        const list = told(report, steps);
        if (!kept) {
            // As they were read just now, which is what was accepted.
            io.accept?.(list);
            kept = true;
        }
        // What `raise` read is a part of the plan: another map, another plan.
        const key = steps.map(s => `${s.kind}|${stepText(s)}|${s.kind === 'raise' && s.read ? encodeRaise(0n, 0n, s.read).join() : ''}`).join(';');
        if (last === key) {
            // Another change can still run, whose end the keeper waits for.
            if (foreign && io.wait())
                continue;
            return report;
        }
        const busy = busyWith(report, steps);
        let again = false;
        for (const step of steps) {
            if (step.kind === 'move' && busy)
                continue;
            const n = stepShard(step);
            try {
                io.apply(step, n === undefined ? undefined : report.shards[Number(n)]?.incarnation);
            }
            catch (e) {
                // The plan was for another one: read again, and plan again.
                if (!(e instanceof ShardError && e.message.includes(PUT_BACK)))
                    throw e;
                again = true;
            }
            if (again || step.kind === 'move')
                break;
        }
        last = again ? undefined : key;
    }
}
