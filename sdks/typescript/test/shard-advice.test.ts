// ADR 0058, section 5, the operator's side: what `Admin.advice`,
// `Admin.clearAside` and `Admin.repair` say and send, against the vectors
// shared with the Rust SDK, and the repair's list.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { Names, ShardError, decodeKeeperStatus, type Granted, type KeeperStatus, type State } from '../src/shard-state';
import type { Map } from '../src/directory-state';
import { analyze, decodeShardView, encodeShardView, lineText, reportClean, type ShardView } from '../src/shard-restore';
import { decodeStep, encodeRaise, encodeStep, keptApart, repairPlan, repairRun, stepText, type Checked, type RepairIo, type RepairStep } from '../src/shard-repair';
import { advice, beforeARepair } from '../src/shard-advice';
import { asideDecision, encodeAside, type AsideHow } from '../src/shard-aside';
import { NewerError, encodeAccepted, notAccepted, newerList, pairs, type Newer } from '../src/shard-newer';
import { Reader, Writer, toBytes } from '../src/wire';
const lines = (name: string) => readFileSync(`../../crates/wasmkeep-sdk/src/shard/${name}-vectors.txt`, 'utf8').split('\n').filter(l => l && !l.startsWith('#'));
const names = new Names('kv', 'm');
const spanOf = (s: string): [bigint, bigint | undefined] => { const [lo, hi] = s.split('-'); return [BigInt(`0x${lo}`), hi === 'max' ? undefined : BigInt(`0x${hi}`)]; };
const opt = (s: string) => s === '-' ? undefined : BigInt(s);
/** A shard, as advice-vectors.txt writes it; " @N": put back N times. */
function view(text: string): ShardView | undefined {
    if (text === 'silent')
        return undefined;
    const [spec, times] = text.split(' @'), [held, sdk, rs, cs] = spec.split(' ');
    const ranges = rs.split(',').filter(r => r !== '-').map(r => { const f = r.split(':'), [lo, hi] = spanOf(f[0]); return { lo, hi, state: f[1] as State, held: false, version: BigInt(f[2]), rows: opt(f[3]), bytes: opt(f[3]), latest: opt(f[4]) }; });
    let change: ShardView['change'];
    if (cs) {
        const f = cs.split(':'), [lo, hi] = spanOf(f[2]), taken = /[!+]$/.test(f[0]);
        f[0] = f[0].replace(/[!+?]$/, '');
        change = { source: f[0] !== 'open' && f[0] !== 'incoming', op: /^[0-9]+$/.test(f[1]) ? BigInt(f[1]) : undefined, step: f[0], kind: taken ? 'move' : '', lo, hi, peer: names.shard(BigInt(f[3])), round: 1n, sealed: 0n };
    }
    // Through the wire, as `check` reads it.
    return decodeShardView(encodeShardView({ held: held === 'held', version: 2n, seen: 3n, ended: 0n, ranges, change, marks: sdk === '0.19' || sdk === '0.20', incarnation: times === undefined ? undefined : `00000000000000aa.${times}`, ...(sdk === '0.20' && { sdk: 20n }) }));
}
function reportOf(highest: string, shardSpec: string, mapSpec: string, keeper?: KeeperStatus): Checked {
    const shards = shardSpec.split(';').map(view);
    const map: Map = { version: 1n, entries: mapSpec.split(',').map(e => { const [s, n] = e.split(':'), [lo, hi] = spanOf(s); return { lo, hi, target: names.shard(BigInt(n)), version: 1n, meta: new Uint8Array() }; }) };
    const n = shards.findIndex(v => v?.change?.source && v.change.op !== undefined), c = shards[n]?.change;
    const k: KeeperStatus = keeper ?? { lastEnded: 0n, changes: [], note: { kind: 'ended' }, current: shardSpec.includes('+') ? { op: 1n, source: names.shard(1n), target: names.shard(0n), state: 'granted', begun: 0n } : /[!?]/.test(shardSpec) ? undefined : c && { op: c.op!, source: names.shard(BigInt(n)), target: c.peer, state: 'granted', begun: 0n } };
    const h = opt(highest);
    return { highest: h, shards, map, keeper: k, lines: analyze(names, h, shards, k, map) };
}
/** Each vector, with the lines of texts under it. */
function* withTexts(name: string): Generator<[string, string[]]> {
    let cur: [string, string[]] | undefined;
    for (const l of lines(name)) {
        if (/^[-=]> /.test(l)) {
            cur![1].push(l);
            continue;
        }
        if (cur)
            yield cur;
        cur = [l, []];
    }
    if (cur)
        yield cur;
}
test('shared advice vectors: what an operator does next', () => {
    let seen = 0;
    for (const [line, want] of withTexts('advice')) {
        const [highest, shards, map] = line.split('|');
        assert.deepEqual(advice(names, reportOf(highest, shards, map)).map(t => `-> ${t}`), want, line);
        seen++;
    }
    assert.equal(seen, 21);
});
test('a keeper whose directory did not answer leaves no check clean', () => {
    const line = lines('wire-019').find(l => l.includes('unconfirmed=1;note=unknown -;directory=-'))!;
    const keeper = decodeKeeperStatus(Uint8Array.from(line.split('|')[1].match(/../g)!, h => parseInt(h, 16)));
    const report = reportOf('0', 'held 0.19 0-max:serving:1:5:40', '0-max:0', keeper);
    assert.deepEqual(report.lines.map(l => l.kind), ['no-map', 'unconfirmed']);
    assert(advice(names, report).at(-1)!.startsWith('check is not complete (no-map)'));
});
test('a keeper that does not know the map is made again before a repair', () => {
    const line = lines('wire-019').at(-1)!;
    const keeper = decodeKeeperStatus(Uint8Array.from(line.split('|')[1].match(/../g)!, h => parseInt(h, 16)));
    const report = reportOf('0', 'held 0.19 0-max:serving:1:5:40', '0-max:0', keeper);
    assert.deepEqual(report.lines.map(l => l.kind), ['unconfirmed']);
    assert(advice(names, report).at(-1)!.endsWith('Next: Admin::setup(1), which makes it again and leaves the map as it is, then Admin::repair(0).'));
    // A new one, and no map yet: as before.
    assert.deepEqual(analyze(names, 0n, [undefined], { ...keeper, unconfirmed: false }, undefined).map(l => l.kind), ['no-map', 'silent', 'unserved']);
});
test('shared older-map vectors: the way without a loss comes first', () => {
    let seen = 0;
    for (const [line, want] of withTexts('older-map')) {
        const [highest, shards, map, k] = line.split('|'), [word, listed] = k.split(' ');
        const changes = (listed ? listed.split(',') : []).map((c): Granted => { const f = c.split(/[:>]/), ended = f[3] === 'runs' ? undefined : BigInt(f[3]); return { op: BigInt(f[0]), source: names.shard(BigInt(f[1])), target: names.shard(BigInt(f[2])), state: ended === undefined ? 'granted' : 'ended', begun: 0n, ended }; });
        const report = reportOf(highest, shards, map, { lastEnded: 0n, changes, current: changes.find(c => c.ended === undefined), unconfirmed: word === 'unconfirmed', note: { kind: word === 'old-directory' ? 'older' : 'ended' }, incarnation: word === 'old-directory' ? '00000000000000bb.0' : undefined });
        const before = beforeARepair(names, report);
        assert.deepEqual([...advice(names, report).map(t => `-> ${t}`), ...(before === undefined ? [] : [`=> ${before}`])], want, line);
        seen++;
    }
    assert.equal(seen, 12);
});
test('shared aside vectors: what clearAside sends, or why not', () => {
    let seen = 0;
    for (const line of lines('aside')) {
        const p = line.split('|'), report = reportOf(p[0], p[1], p[2]), [what, n, at] = p[3].split(' ');
        const shard = BigInt(n), lo = BigInt(`0x${at}`), v = report.shards[Number(n)];
        const how: AsideHow = what === 'reopen' ? { kind: 'reopen' } : { kind: 'drop', rows: v?.ranges.find(r => r.lo === lo)?.rows ?? 0n, of: v?.incarnation ?? '' };
        let got: string;
        try {
            const [hi, call] = asideDecision(names, report, shard, lo, how), to = hi === undefined ? 'max' : hi.toString(16).padStart(16, '0');
            got = call.kind === 'reopen' ? `reopen to ${to}` : `drop ${call.rows} to ${to}`;
        }
        catch (e) {
            assert(e instanceof ShardError && e.kind === 'refused', `${line}: ${e}`);
            got = `refused: ${e.message}`;
        }
        assert.equal(got, p[4], line);
        seen++;
    }
    assert.equal(seen, 35);
});
test('an aside range is dropped as it was read, on the shard that it was read on', () => {
    const report = reportOf('1', 'held 0.19 0-8000000000000000:serving:2:5:40,8000000000000000-max:aside:1:9:40 @1;held 0.19 8000000000000000-max:serving:2:4:44 @0', '0-8000000000000000:0,8000000000000000-max:1');
    const drop = (rows: bigint, of: string) => asideDecision(names, report, 0n, 1n << 63n, { kind: 'drop', rows, of });
    assert.throws(() => drop(9n, '00000000000000aa.0'), /put back since its rows were read/);
    assert.throws(() => drop(8n, '00000000000000aa.1'), /holds 9 rows, more than the 8 given/);
    const [hi, how] = drop(12n, '00000000000000aa.1');
    assert.deepEqual(how, { kind: 'drop', rows: 9n, of: '00000000000000aa.1' });
    // lo, no hi, 1 to delete, the rows, the shard's incarnation, then who serves it.
    const want = new Writer().u64(1n << 63n).u64(0).u64(0).u64(1).u64(9).bytes(toBytes('00000000000000aa.1')).u64(1).u64(1).bytes(toBytes('00000000000000aa.0')).finish();
    assert.deepEqual(encodeAside(report, 0n, 1n << 63n, hi, how, 1n), want);
});
test('what a repair read goes with raise, and a step names its shard', () => {
    const runs = { op: 4n, lo: 8n, hi: undefined, source: 'kv/m.0', target: 'kv/m.1' };
    const r = new Reader(encodeRaise(6n, 2n, { map: 7n, directory: 'd.1', keeper: undefined, runs }));
    const text = () => new TextDecoder().decode(r.bytes());
    assert.deepEqual([r.u64(), r.u64(), r.u64(), r.u64(), r.u64(), r.u64(), r.u64(), text(), text(), text(), text()], [6n, 2n, 7n, 1n, 4n, 8n, 0n, 'kv/m.0', 'kv/m.1', 'd.1', '']);
    assert(r.isEmpty());
    // And the change that its source still drives, for the keeper to take over.
    const read = { map: 7n, directory: 'd.1', keeper: undefined, runs };
    assert.deepEqual(encodeRaise(6n, 2n, { ...read, takes: 's.0' }), Uint8Array.from([...encodeRaise(6n, 2n, read), ...new Writer().bytes(toBytes('s.0')).finish()]));
    const step: RepairStep = { kind: 'end-target', shard: 1n, op: 4n }, body = encodeStep(step, 's.2')!;
    assert.deepEqual(body, Uint8Array.from([...encodeStep(step)!, ...new Writer().bytes(toBytes('s.2')).finish()]));
    // A shard of before reads the step alone.
    assert.deepEqual(decodeStep(body, 1n), step);
});
const OLDER = ['1', 'held 0.19 0-8000000000000000:serving:2:5:40 @0;held 0.19 8000000000000000-max:serving:2:4:41 @0', '0-max:0'] as const;
const KEEPER: KeeperStatus = { lastEnded: 1n, unconfirmed: true, note: { kind: 'ended' }, directory: 'd.1', incarnation: 'k.0', accepted: [], changes: [{ op: 1n, source: 'kv/m.0', target: 'kv/m.1', state: 'ended', begun: 1n, ended: 1709251169001n }] };
/** `beside`'s answers: two pages, the first with a key that is only gone. */
const pages = () => {
    const bytes = (s: string) => toBytes(s);
    const first = new Writer().u64(1).u64(0).u64(0).u64(41).u64(1).bytes(bytes('a')).u64(0).u64(41).u64(0).u64(1).bytes(bytes('a')).u64(9).u64((1n << 64n) - 1n).u64(2).finish();
    const second = new Writer().u64(0).u64(1).u64(1).u64(40).u64(2).bytes(bytes('b')).u64(1).u64(40).u64(7).bytes(bytes('c')).u64(2).u64(12).u64(12).u64(0).u64(5).u64(7).finish();
    return [first, second];
};
test('the list: every page, the keys that say most first', () => {
    const report = reportOf(...OLDER, KEEPER), asked: string[] = [], answers = pages();
    const after = (r: Reader) => { const k = r.bytes()!, p = k.length ? `${r.u64()} ` : ''; return `${new TextDecoder().decode(k)} ${p}at ${r.u64()}`; };
    const list = newerList(names, report, [], [], 900n, (to, op, body) => {
        const r = new Reader(body);
        asked.push(`${op} ${to} ${r.u64()!.toString(16)}-${r.u64()} ${new TextDecoder().decode(r.bytes())} after ${after(r)}`);
        return answers.shift()!;
    });
    assert.deepEqual(asked, ['beside kv/m.1 8000000000000000-0 kv/m.0 after  at 900', 'beside kv/m.1 8000000000000000-0 kv/m.0 after a 9 at 900']);
    assert.equal(list.length, 1);
    const [n] = list;
    assert.deepEqual([n.shard, n.named, n.of, n.namedOf, n.gone, n.older, n.other, n.latest], [1n, 0n, '00000000000000aa.0', '00000000000000aa.0', 1n, 1n, 1n, 41n]);
    assert.deepEqual([n.digest, n.map, n.keeperOf, n.directoryOf], [[4n, 9n], 1n, 'k.0', 'd.1']);
    assert.deepEqual(n.keys.map(k => [new TextDecoder().decode(k.key), k.how, k.here, k.there]), [['b', 'older', 40n, 7n], ['c', 'other', 12n, 12n], ['a', 'gone', 41n, undefined]]);
    // Its bytes, as the keeper keeps it and `status` gives it back.
    const status = new Writer().u64(0).u64(0).u64(0).u64(0).u64(1).bytes(new Uint8Array()).bytes(new Uint8Array()).u64(0).finish();
    const back = decodeKeeperStatus(Uint8Array.from([...status, ...encodeAccepted(list)])).accepted!;
    assert.deepEqual([notAccepted([n], [], back), notAccepted([{ ...n, latest: 42n }], [], back).length], [[], 1]);
    // What a keeper of 0.19 kept says of which shards alone: read over.
    const old = new Writer().u64(1).u64(1).bytes(toBytes(n.of!)).u64(n.lo).u64(0).u64(0).bytes(toBytes(n.namedOf!)).finish();
    assert.deepEqual(decodeKeeperStatus(Uint8Array.from([...status.slice(0, -8), ...old])).accepted, []);
});
test('a shard before 0.19 is not asked for the list', () => {
    const ask = () => { throw new Error('asked'); };
    for (const spec of ['held 0.19 0-8000000000000000:serving:2:5:40 @0;held 0.18 8000000000000000-max:aside:2:4:-', 'held 0.18 0-8000000000000000:serving:2:5:-;held 0.19 8000000000000000-max:aside:2:4:41 @0'])
        assert.deepEqual(newerList(names, reportOf('1', spec, '0-max:0'), [], [], 900n, ask), []);
    // What was accepted is compared for the moment that it was read at.
    const known = [{ shard: 1n, of: '00000000000000aa.0', lo: 0n, hi: undefined, named: 0n, namedOf: '00000000000000aa.0', keeperOf: 'k.0', directoryOf: 'd.1', at: 700n }] as unknown as Newer[];
    const answers = pages();
    assert.equal(newerList(names, reportOf(...OLDER, KEEPER), [], known, 900n, () => answers.shift()!)[0].at, 700n);
});
test('a repair stops at the list before its first step, and goes on with it', () => {
    const applied: string[] = [], kept: Newer[][] = [];
    const found = (): Newer[] => [{ shard: 1n, of: '00000000000000aa.0', named: 0n, namedOf: '00000000000000aa.0', lo: 1n << 63n, hi: undefined, gone: 3n, older: 0n, other: 0n, latest: 41n, digest: [5n, 6n], map: 1n, keeperOf: 'k.0', directoryOf: 'd.1', at: 900n, serves: false, keys: [] }];
    const after = reportOf('1', 'held 0.19 0-8000000000000000:serving:2:5:40 @0;held 0.19 8000000000000000-max:aside:2:4:41 @0', '0-max:0', { ...KEEPER, unconfirmed: false });
    const io = (reports: Checked[]): RepairIo<Checked> => ({
        report: () => reports.shift() ?? after, wait: () => false, newer: found, accept: l => { kept.push(l); },
        apply: (s, of) => { applied.push(`${stepText(s)} for ${of ?? '-'}`); },
    });
    const first = reportOf(...OLDER, KEEPER);
    let list: Newer[] = [];
    assert.throws(() => repairRun(names, io([first])), e => {
        assert(e instanceof NewerError && e.kind === 'newer');
        assert(e.message.includes("3 that are not there"));
        assert(e.first!.includes("--at 2024-03-01T00:00:00.001Z. "));
        list = e.list;
        return true;
    });
    assert.deepEqual([applied, kept], [[], []], 'nothing was done');
    const last = repairRun(names, io([first]), list);
    assert.deepEqual(applied[0], 'aside 1 8000000000000000-max for 00000000000000aa.0');
    assert.deepEqual(kept, [list]);
    assert(!reportClean(last), 'nobody serves the range now, and the report says so');
    // Put back since: another list, though the rows are the same.
    assert.throws(() => repairRun(names, io([first]), [{ ...list[0], of: 'x.1' }]), e => e instanceof NewerError);
});
test('a repair that ends says which ranges it did not compare', () => {
    const run = (sdk: string) => {
        const io: RepairIo<Checked> = {
            report: () => reportOf('1', `held ${sdk} 0-8000000000000000:serving:2:5:40,8000000000000000-max:aside:1:9:40;held 0.19 8000000000000000-max:serving:2:4:44`, '0-8000000000000000:0,8000000000000000-max:1'),
            apply: () => { }, wait: () => false, newer: () => [],
        };
        return repairRun(names, io);
    };
    const end = run('0.18');
    assert(reportClean(end));
    assert.deepEqual(end.lines.map(lineText), ['aside 0 8000000000000000-max', 'not-compared 0 8000000000000000-max 1']);
    assert.deepEqual(run('0.19').lines.map(lineText), ['aside 0 8000000000000000-max']);
});
test('a change that its target has ended waits for no rows aside', () => {
    const r = reportOf('1', 'held 0.19 0-8000000000000000:serving:2:5:40,8000000000000000-max:closed:1:9:40 committed:3:8000000000000000-max:1;held 0.19 8000000000000000-max:aside:0:4:39', '0-8000000000000000:0,8000000000000000-max:1');
    const blocked = (ended: bigint) => analyze(names, r.highest, r.shards.map((v, n) => n === 1 ? { ...v!, ended } : v), r.keeper, r.map).some(l => l.kind === 'blocked');
    assert.deepEqual([2n, 3n, 4n].map(blocked), [true, false, false]);
});
test('a repair of a map that is not held asks for nothing, and one that is clean keeps what was accepted', () => {
    const run = (held: string, accepted: Newer[], uploads = false) => {
        const kept: Newer[][] = [], report = reportOf('1', `${held} 0.19 0-max:serving:2:5:40;${held} 0.19 8000000000000000-max:aside:2:4:41`, '0-max:0', { ...KEEPER, unconfirmed: false });
        const page = new Writer().u64(4).u64(0).u64(0).u64(41).u64(0).u64(0).u64(5).u64(6).finish();
        const last = repairRun(names, {
            report: () => report, wait: () => false, apply: () => { }, accept: l => { kept.push(l); },
            newer: (r, steps, known) => newerList(names, r, steps, known, 900n, () => { if (uploads) throw new Error('503'); return page; }),
        }, accepted);
        return [last.lines.map(lineText), kept] as const;
    };
    assert.deepEqual(run('free', []), [['aside 1 8000000000000000-max', 'not-held 0', 'not-held 1', 'left-behind 1 8000000000000000-max 0 4'], []]);
    // No answer in time: a report all the same, and it says so.
    assert.deepEqual(run('free', [], true)[0], ['aside 1 8000000000000000-max', 'not-held 0', 'not-held 1', 'not-compared 1 8000000000000000-max 0']);
    let list: Newer[] = [];
    assert.throws(() => run('held', []), e => { list = (e as NewerError).list; return e instanceof NewerError; });
    assert.deepEqual(run('held', list), [['aside 1 8000000000000000-max'], [list]]);
});
test('rows of a change that is forgotten once the keeper is confirmed are told before that', () => {
    // The directory and shard 0 are from before the split; shard 1 is fenced in the
    // merge back, a change that the keeper does not know. Sealed, the plan that follows
    // is refused.
    for (const step of ['closed', 'sealed']) {
        const spec = `held 0.19 0-8000000000000000:closed:1:5:40,8000000000000000-max:closed:1:9:40;held 0.19 8000000000000000-max:closed:2:4:41 ${step}?:2:8000000000000000-max:0`;
        const report = reportOf('1', spec, '0-max:0', KEEPER), applied: string[] = [];
        const page = new Writer().u64(4).u64(0).u64(0).u64(41).u64(0).u64(0).finish();
        const io: RepairIo<Checked> = {
            report: () => report, wait: () => false, apply: s => { applied.push(stepText(s)); },
            newer: (r, steps, known) => newerList(names, r, steps, known, 900n, () => page),
        };
        assert.throws(() => repairRun(names, io), e => {
            assert(e instanceof NewerError, `${step}: ${e}`);
            assert.deepEqual(e.list.map(n => [n.shard, n.named, n.lo, n.gone]), [[1n, 0n, 1n << 63n, 4n]]);
            return true;
        });
        assert.deepEqual(applied, [], 'the keeper is not confirmed yet');
    }
});
test('the last list of a repair is of what is there, not of a plan to come', () => {
    // Not held any more: the plan is refused, and the report returned. The keeper is
    // not confirmed, and the source's change goes on: its rows are on no list.
    const spec = 'free 0.19 0-8000000000000000:serving:2:5:40;free 0.19 8000000000000000-max:closed:2:4:41 closed:2:8000000000000000-max:0';
    const report = { ...reportOf('1', spec, '0-max:0', { ...KEEPER, unconfirmed: false }) };
    const asked: number[] = [], last = { ...report, keeper: { ...report.keeper!, unconfirmed: true } };
    const io: RepairIo<Checked> = {
        report: () => last, wait: () => false, apply: () => assert(false, 'a step'),
        newer: (_, steps) => { asked.push(steps?.length ?? -1); return []; }, plan: () => { throw new ShardError('refused', 'not held'); },
    };
    last.lines = last.lines.filter(l => l.kind === 'not-held' || l.kind === 'change');
    assert.deepEqual(repairRun(names, io), last);
    assert.deepEqual(asked, [-1], 'nothing brings rows');
});
test('a shard put back during a repair has it plan again', () => {
    let asked = 0, refused = 0;
    const first = reportOf(...OLDER, KEEPER), clean = reportOf(OLDER[0], OLDER[1], '0-8000000000000000:0,8000000000000000-max:1', { ...KEEPER, unconfirmed: false });
    const last = repairRun(names, {
        report: () => asked++ < 2 ? first : clean, wait: () => false,
        apply: () => { if (asked > 2)
            return; refused++; throw new ShardError('refused', 'refused: this shard was put back since it was read'); },
    });
    assert.deepEqual([refused, reportClean(last)], [2, true]);
});
test('shared accepted vectors: which rows an operator has accepted', () => {
    const ranges = (text: string): Newer[] => text === '-' ? [] : text.split(';').map(t => {
        const f = t.split(' '), [lo, hi] = spanOf(f[2]), n = (i: number) => BigInt(f[i]);
        return { shard: n(0), of: f[1], lo, hi, named: n(3), namedOf: f[4], gone: n(5), older: n(6), other: n(7), latest: n(8), digest: f[9] === '-' ? undefined : f[9].split(',').map(h => BigInt(`0x${h}`)) as [bigint, bigint], map: n(10), keeperOf: f[11], directoryOf: f[12], at: n(13), serves: f[14] === 'serves', keys: [] };
    });
    let seen = 0;
    for (const line of lines('accepted')) {
        const p = line.split('|'), first = ['left', 'first', 'apart', 'apart-0.19'].includes(p[0]) ? [] : ranges(p[1]);
        if (p[0].startsWith('apart')) {
            const report = reportOf(p[1], p[2], p[3]);
            report.keeper = { ...report.keeper!, sdk: p[0] === 'apart' ? 20n : undefined };
            const one = ranges('1 a.0 8-max 0 b.0 0 0 0 0 0,0 3 k.0 d.0 900')[0];
            const io: RepairIo<Checked> = { report: () => report, wait: () => false, apply: () => { }, between: (_, a, b) => ({ ...one, gone: 3n, older: p[4].split(';').includes(`${a}>${b}`) ? 1n : 0n }) };
            assert.equal(keptApart(names, io, report, repairPlan(names, report)).map(stepText).join(';'), p[5], line);
        }
        else if (p[0] === 'left' || p[0] === 'first') {
            const keeper: KeeperStatus = { ...reportOf(p[1], p[2], p[3]).keeper!, unconfirmed: p[4] === 'unconfirmed', note: { kind: 'ended' } };
            const report = reportOf(p[1], p[2], p[3], keeper), steps = repairPlan(names, report);
            if (p[0] === 'first') {
                assert.equal(steps.map(stepText).join(';'), p[5], line);
                seen++;
                continue;
            }
            const got = pairs(names, report, keeper.unconfirmed ? undefined : steps).map(r => `${r.shard} ${r.lo.toString(16)}-${r.hi === undefined ? 'max' : r.hi.toString(16)} ${r.named}`);
            assert.equal(got.join(';') || '-', p[5], line);
        }
        else if (p[0] === 'bytes')
            assert.equal([...encodeAccepted(first)].map(b => b.toString(16).padStart(2, '0')).join(''), p[2], line);
        else
            assert.deepEqual(notAccepted(first, ranges(p[2]), ranges(p[3])), ranges(p[4]), line);
        seen++;
    }
    assert.equal(seen, 53);
});
