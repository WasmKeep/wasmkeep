/** What an operator does next about a report of `check` or `repair`
 * (`Admin.advice`): what the lines do not say of the rows at stake, then one
 * instruction. The texts are the Rust SDK's, word for word
 * (`advice-vectors.txt`, `older-map-vectors.txt`): `Admin::repair(N)` is
 * `admin.repair(N)` here, and `Admin::clear_aside(...)` `admin.clearAside(...)`.
 *
 * An instruction that does nothing is worse than none: the last text is
 * chosen by what a repair would do now, and a call is named only if it would be
 * accepted now (`asideDecision`). */
import { Names, ShardError, type Granted } from './shard-state';
import { lineText, noMap, older, reportClean, span, type Line, type RangeView, type ShardView } from './shard-restore';
import { acts, incomplete, repairPlan, type Checked } from './shard-repair';
import { asideDecision, type AsideHow } from './shard-aside';
import { notCompared } from './shard-newer';

type Hi = bigint | undefined;
const meets = (r: RangeView, lo: bigint, hi: Hi): boolean => (r.hi === undefined || lo < r.hi) && (hi === undefined || r.lo < hi);
const neverBack = (v: ShardView | undefined): boolean => !!v?.incarnation?.endsWith('.0');

class Advisor {
    private readonly highest: bigint;
    constructor(private readonly names: Names, private readonly report: Checked) { this.highest = report.highest ?? 0n; }
    private get views(): [bigint, ShardView][] { return this.report.shards.flatMap((v, n) => v ? [[BigInt(n), v] as [bigint, ShardView]] : []); }
    private hold(): string { return `hold the map (WASMKEEP_SHARD_HOLD=${this.names.map}), wait 31 s,`; }
    private first<T, K extends Line['kind']>(kinds: K[], f: (l: Extract<Line, { kind: K }>) => T | undefined): T | undefined {
        for (const l of this.report.lines)
            if ((kinds as string[]).includes(l.kind)) {
                const found = f(l as Extract<Line, { kind: K }>);
                if (found !== undefined)
                    return found;
            }
        return undefined;
    }
    /** The call that clears an aside range, if it would be accepted. */
    private clear(shard: bigint, r: RangeView, reopen: boolean): string | undefined {
        const ask: AsideHow = reopen ? { kind: 'reopen' } : { kind: 'drop', rows: r.rows ?? 0n, of: this.report.shards[Number(shard)]?.incarnation ?? '' };
        try {
            const [, how] = asideDecision(this.names, this.report, shard, r.lo, ask);
            return `Admin::clear_aside(${this.highest}, ${shard}, ${r.lo}, ${how.kind === 'reopen' ? 'AsideHow::Reopen' : `AsideHow::Drop { rows: ${how.rows}, of: ${JSON.stringify(how.of)}.into() }`})`;
        }
        catch (e) {
            if (e instanceof ShardError)
                return undefined;
            throw e;
        }
    }
    /** The aside ranges over a span: the shard, and the range. */
    private asides(lo: bigint, hi: Hi): [bigint, RangeView][] {
        return this.views.flatMap(([n, v]) => v.ranges.filter(r => r.state === 'aside' && meets(r, lo, hi)).map(r => [n, r] as [bigint, RangeView]));
    }
    /** The shards the map names over a span. */
    private named(lo: bigint, hi: Hi): string[] {
        const all = (this.report.map?.entries ?? []).filter(e => (e.hi === undefined || lo < e.hi) && (hi === undefined || e.lo < hi)).map(e => e.target);
        return all.filter((t, i) => i === 0 || t !== all[i - 1]);
    }
    /** What the lines do not say: whose rows are where. */
    facts(): string[] {
        const old = this.report.lines.some(l => l.kind === 'old-directory') ? [`No split or merge begins: the class of ${this.names.directory()} runs an SDK before 0.19, or is written in TypeScript, and cannot note a change. The shards serve as before. Build that class with the Rust SDK of 0.19; clients in every language can use it.`] : [];
        return [...old, ...this.asides(0n, undefined).map(([n, r]) => {
            const me = this.names.shard(n), range = span(r.lo, r.hi);
            if (r.rows === 0n)
                return `${me} gave ${range} away, and has none of its rows left. Later writes can be in the history of the shard it gave it to, and nowhere else: export that one as it was when it served the range (wasmkeep actor export --at).`;
            return `${me} keeps ${r.rows ?? 'an unknown number of'} rows of ${range} aside (${r.latest === undefined ? 'no version known' : `latest version ${r.latest}`}), which it does not serve. They can hold writes that no shard serves. Versions do not say which write came last: export them and compare before the hold is lifted.`;
        })];
    }
    /** A range whose writes are on no shard that serves it: only a restore of
     * the shard the map names brings them back. */
    private restore(held: boolean): string | undefined {
        const hold = held ? '' : `${this.hold()} `;
        return this.first(['lost', 'stale'], l => {
            const { shard, op, lo, hi } = l, lost = l.kind === 'lost', from = this.names.shard(shard), to = this.named(lo, hi)[0], range = span(lo, hi);
            if (to === undefined)
                return undefined;
            // Its source is still in that change, and says whom it gave the range
            // to. A map that names another is from before it: that shard took no
            // part in it, and no moment of it brings the rows. Not said of a shard
            // before 0.19, which can have been put back into that change.
            const v = this.report.shards[Number(shard)], c = v?.incarnation === undefined ? undefined : v.change;
            if (c && c.source && c.op === op && c.peer !== to)
                return `${from} gave ${range} to ${c.peer} in change ${op}, and the map gives it to ${to}: the directory was put back to before that change. Next: ${hold}put the directory forward to a point where it gave the range to ${c.peer} (wasmkeep actor history ${this.names.directory()} shows what is left of its history), then run check again.`;
            // Hidden: another shard serves it, as it was before that change.
            const server = lost ? this.views.find(([, v]) => v.ranges.some(r => r.state === 'serving' && meets(r, lo, hi))) : undefined;
            if (server) {
                const s = this.names.shard(server[0]);
                return `Only ${s} serves ${range}, with rows from before ${from} gave it to ${to} in change ${op}: later writes are on no shard that serves, and no repair ends that. Next: ${hold}export ${from}, and put ${to} back to the latest point at which it served the range (wasmkeep actor restore). Only if its history has none: put the directory back to a point where it gave the range to ${s}, then Admin::repair(${this.highest}), which sets aside what ${from} still has of it.`;
            }
            const why = lost ? `No shard serves ${range}, which ${from} gave away in` : `${to} serves ${range} from before the change that brings it later rows from ${from},`;
            return `${why} change ${op}, and no repair ends that. Next: ${hold}export ${from}, and put ${to} back to a point ${to === from ? 'after the range last came back to it' : 'after it opened the range'} (wasmkeep actor restore).`;
        });
    }
    /** A range reopened for lack of a better copy, where the map does not name
     * it: the other copies go first, or a repair would set it aside again. */
    private halfWay(): string | undefined {
        return this.first(['unnamed'], l => {
            const calls = this.asides(l.lo, l.hi).filter(([n]) => n !== l.shard).map(([n, r]) => this.clear(n, r, false));
            if (!calls.length || calls.includes(undefined))
                return undefined;
            return `${this.names.shard(l.shard)} serves ${span(l.lo, l.hi)}, which the map gives to ${this.named(l.lo, l.hi).join(', ')}. A repair now would set its rows aside. Next, with the other copies exported: ${calls.join(', ')}, then Admin::repair(${this.highest}), which moves the range to where the map says.`;
        });
    }
    /** The command that puts the directory forward again, to after its last
     * change: `undefined` unless these shards show that the map is older than
     * they are. A shard serves on a map's word only. One in no change that serves
     * what this map gives another had it from a later one; so had one whose range
     * a repair has set aside since, if it was never put back itself. The keeper
     * lists the change that gave it: a moment after it is of a later map. */
    private forward(): string | undefined {
        const keeper = this.report.keeper;
        if (!keeper || keeper.current)
            return undefined;
        const ended = keeper.changes.filter((c): c is Granted & { ended: bigint } => c.state === 'ended' && c.ended !== undefined);
        const given = (n: bigint): boolean => {
            const me = this.names.shard(n);
            const last = ended.filter(c => c.source === me || c.target === me).reduce<Granted | undefined>((a, c) => a && a.op > c.op ? a : c, undefined);
            return last?.target === me;
        };
        const later = this.report.lines.some(l => l.kind === 'unnamed' ? !!this.report.shards[Number(l.shard)] && !this.report.shards[Number(l.shard)]!.change && given(l.shard)
            : l.kind === 'unserved' && this.asides(l.lo, l.hi).some(([n, r]) => !this.named(r.lo, r.hi).includes(this.names.shard(n)) && r.version > 0n && neverBack(this.report.shards[Number(n)]) && given(n)));
        if (!later)
            return undefined;
        // Half a minute: until then a call of the change can be on its way, and
        // `actor restore` refuses such a moment.
        const at = ended.reduce((a, c) => c.ended > a ? c.ended : a, 0n) + 31000n;
        return `wasmkeep actor restore ${this.names.directory()} --app TENANT/APP --bucket BUCKET --at ${new Date(Number(at)).toISOString()}`;
    }
    /** What `repair` says before it takes ranges out of service for an older map. */
    olderMap(held: boolean): string | undefined {
        const command = this.forward();
        if (command === undefined)
            return undefined;
        const serving = this.report.lines.flatMap(l => l.kind === 'unnamed' ? [`${span(l.lo, l.hi)} of ${this.names.shard(l.shard)}`] : []);
        const state = serving.length ? `${serving.join(', ')} serve now, and nothing is wrong with them: a repair keeps the older map, and nobody serves them afterwards` : 'Some ranges are served by nobody since';
        return `The map is older than the shards: its directory was put back to before a change that they have made. ${state}. Next, the way without a loss: ${held ? '' : `${this.hold()} then `}put the directory forward again, to after its last change: ${command}. Then run check again. If it says this once more, the directory was put back less than 31 s after that change: put it forward to just before that restore instead, with --accept-lost-writes. That works while the directory's history has the moment: for --history-retention-secs after the restore, an hour by default. If the command says that the moment is older than the retained history, it has changed nothing, and this way is gone. Only then, or to keep the older map:`;
    }
    /** A range nobody serves, which no repair can give a server. */
    private unserved(): string | undefined {
        return this.first(['unserved'], l => {
            const range = span(l.lo, l.hi), back = `put ${this.named(l.lo, l.hi).join(', ')} back to a point where it served the range, if its history has one (wasmkeep actor restore)`;
            // Served once: complete, as of the point its shard was put back to. One
            // never opened may lack rows.
            for (const [n, r] of this.asides(l.lo, l.hi).filter(([, r]) => r.version > 0n)) {
                const call = this.clear(n, r, true);
                if (call === undefined)
                    continue;
                const from = this.names.shard(n), asOf = neverBack(this.report.shards[Number(n)]) ? 'as of when it last served them' : 'as of the point it was put back to';
                return `No shard serves ${range}. The rows of ${from} are complete ${asOf}; versions do not tell whether another copy holds later writes, since a restore gives them again: compare the exports. Next, export every copy, then one of two: ${back}; or serve the range from ${from}: ${call}, then run check again. Once the hold is lifted, write again through the map each key that another export holds later.`;
            }
            return `No shard serves ${range}, and no copy of it here is known to be complete. Next: export the copies, and ${back}.`;
        });
    }
    /** Rows aside that keep out the change which brings the range there. */
    private blocked(held: boolean): string | undefined {
        return this.first(['blocked'], ({ shard, op }) => {
            const calls = this.asides(0n, undefined).filter(([n]) => n === shard).map(([n, r]) => this.clear(n, r, false)).filter(c => c !== undefined);
            const me = this.names.shard(shard), source = this.views.find(([, v]) => v.change?.source && v.change.op === op && v.change.peer === me);
            if (!calls.length || !source)
                return undefined;
            return `Change ${op} brings ${me} a range over which it keeps rows aside, and waits for them to go. Until then ${source[1].change?.step === 'copying' ? '' : 'no shard serves that range, and '}${this.report.keeper?.current?.op === op ? 'the map makes no other split or merge' : 'other splits and merges of the map can wait too'}. Those rows can hold writes that ${this.names.shard(source[0])}, which brings the range, does not have, if a restore took them from it. Next: export ${me} (wasmkeep actor export), and keep the export. Then ${held ? '' : `${this.hold()} then `}${calls.join(', ')}, which deletes them; lift the hold, and run check again. Once the change has ended, compare, and write again through the map each key that the export holds later.`;
        });
    }
    /** A source put back to when it asked for its grant: it asks again, for the
     * change that the keeper still grants it, and no line says so. */
    private asks(): [string, bigint, string] | undefined {
        const g = this.report.keeper?.current;
        const asked = g && this.views.some(([n, v]) => this.names.shard(n) === g.source && v.change?.source && v.change.step === 'asked' && v.change.op === undefined);
        return asked ? [g.source, g.op, 'asked'] : undefined;
    }
    /** A change of a source that goes on by itself once no hold stops it. */
    private moves(): [string, bigint, string] | undefined {
        return this.first(['change'], l => [this.names.shard(l.shard), l.op, l.step] as [string, bigint, string]) ?? this.asks();
    }
    next(held: boolean): string | undefined {
        const missing = incomplete(this.report);
        if (missing)
            return `check is not complete (${lineText(missing)}). Next: run it again with every shard answering, the keeper and the directory too, and the highest number that wasmkeep actor list --map ${this.names.map} gives.`;
        if (noMap(this.report.keeper))
            return `${this.names.keeper()} does not know this map: it was put back to before the map was set up, or was deleted since. Next: ${held ? '' : `${this.hold()} then `}Admin::setup(1), which makes it again and leaves the map as it is, then Admin::repair(${this.highest}).`;
        const back = this.restore(held);
        if (back !== undefined)
            return back;
        const forward = this.olderMap(held), rest = this.besideTheMap(held);
        return forward === undefined ? rest : `${forward} ${(rest ?? '').replace(/^Next: /, '')}`.trimEnd();
    }
    /** The next step for the map as it is. */
    private besideTheMap(held: boolean): string | undefined {
        const blocked = this.blocked(held);
        if (blocked !== undefined)
            return blocked;
        const clean = reportClean(this.report);
        if (!clean) {
            if (!held)
                return `Next: ${this.hold()} then Admin::repair(${this.highest}).`;
            const half = this.halfWay();
            if (half !== undefined)
                return half;
            // Past the keeper's counters, which change nothing else.
            if (this.repairActs())
                return `Next: Admin::repair(${this.highest}).`;
        }
        const drops = clean ? this.asides(0n, undefined).map(([n, r]) => this.clear(n, r, false)).filter(c => c !== undefined) : [];
        if (drops.length)
            return `Next: export each shard that keeps rows aside (wasmkeep actor export), and keep the exports. Then ${held ? '' : `${this.hold()} then `}${drops.join(', ')}, which deletes them. Once the hold is lifted, compare, and write again through the map each key that an export holds later.`;
        // Before a change that goes on by itself: it does not bring back a range
        // that nobody serves, and the map is not clean before that is mended.
        const none = held ? this.unserved() : undefined;
        if (none !== undefined)
            return none;
        const moves = this.moves();
        if (!held)
            return moves && this.asks() ? `Next: run check again in a moment: ${moves[0]} was put back to when it asked for change ${moves[1]}, and asks again.` : undefined;
        if (moves)
            return `${moves[0]} is at \`${moves[2]}\` in change ${moves[1]}, which goes on by itself, but not while the map is held. Next: lift the hold, then run check again.`;
        return clean ? 'Clean. Next: lift the hold, then run check again: a shard put back in the middle of a change can read as in progress until its peer hears from it. If check then says so, hold the map and run repair once more.'
            : 'A repair does nothing more here. Next: put back the shard, the keeper or the directory that a line names to a point where it agrees with the others: docs/deploy/backup-and-restore.md, "What is left to you".';
    }
    private repairActs(): boolean {
        try {
            return acts(this.report, repairPlan(this.names, this.report));
        }
        catch (e) {
            if (e instanceof ShardError)
                return false;
            throw e;
        }
    }
}
/** What an operator reads with `repair`'s list, before anything is accepted. */
export function beforeARepair(names: Names, report: Checked): string | undefined {
    const text = new Advisor(names, report).olderMap(true);
    return text === undefined ? undefined : `${text} run repair again with this list.`;
}
/** What to do about a report, in words: what its lines do not say of the rows
 * at stake, then one instruction. Empty when there is nothing to add. */
export function advice(names: Names, report: Checked): string[] {
    const of = new Advisor(names, report), first = older(names, report.shards), next = of.next(report.shards.some(v => v?.held));
    return [...(first === undefined ? [] : [first]), ...of.facts(), ...notCompared(names, report), ...(next === undefined ? [] : [next])];
}
