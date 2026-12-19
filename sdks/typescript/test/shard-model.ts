/** Real SDK handlers on SQLite, with independently uploaded actor snapshots. */
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { create, change, point, lookup, type State as DirectoryState } from '../src/directory-state';
import { defaultConfig, encodeAsk, decodeShardStatus, ShardError, contains, type Ask, type Config, type Range, type Reply } from '../src/shard-state';
import { rangesIn, loadChange, wakeIfLost, HOLD_VAR, type Env, type Value, type Dir } from '../src/shard-node';
import { initWith, keyRequest, onAlarmWith, KvStore } from '../src/kv-mapped';
import { serveWith } from '../src/shard-change';
import { serveKeeperWith } from '../src/shard-keeper';
import { toBytes, hex } from '../src/wire';
export const HALF = 1n << 63n, KEEPER = 'kv/m';
export class Rng {
    private x: bigint;
    constructor(seed: number) { this.x = BigInt.asUintN(64, BigInt(seed) * 0x9e3779b97f4a7c15n) | 1n; }
    next(): bigint { let x = this.x; x = BigInt.asUintN(64, x ^ (x << 13n)); x ^= x >> 7n; this.x = BigInt.asUintN(64, x ^ (x << 17n)); return this.x; }
    chance(p: number): boolean { return Number(this.next() >> 11n) / 9007199254740992 < p; }
}
interface Table {
    name: string;
    sql: string;
    rows: Value[][];
}
export type Snapshot = Table[];
const ident = (s: string) => '"' + s.replaceAll('"', '""') + '"';
// node:sqlite in Node 22 hands back an empty BLOB as a Uint8Array with no
// backing data, and binding that array again stores NULL. The host (rusqlite)
// returns an empty BLOB as empty bytes, so blobs read here are copied.
const own = (v: unknown): Value => (v instanceof Uint8Array ? new Uint8Array(v) : v) as Value;
function query(db: DatabaseSync, sql: string, params: Value[] = []): Value[][] { const s = db.prepare(sql); s.setReadBigInts(true); const names = s.columns().map(c => c.name); return s.all(...params).map(r => names.map(n => own(r[n]))); }
function snapshot(db: DatabaseSync): Snapshot {
    return query(db, "SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name").map(r => ({ name: r[0] as string, sql: r[1] as string, rows: query(db, 'SELECT * FROM ' + ident(r[0] as string)) }));
}
function restore(s: Snapshot): DatabaseSync { const db = new DatabaseSync(':memory:'); for (const t of s) {
    db.exec(t.sql);
    for (const r of t.rows)
        db.prepare(`INSERT INTO ${ident(t.name)} VALUES (${r.map(() => '?').join(',')})`).run(...r);
} return db; }
interface Actor {
    db: DatabaseSync;
    bucket: Snapshot;
    alarm?: bigint;
    transaction: boolean;
    dead: boolean;
}
class Kill {
    constructor(readonly who: string) { }
}
export type Fate = 'deliver' | 'before' | 'after' | 'late' | 'duplicate' | 'bump';
export class World {
    actors = new Map<string, Actor>();
    directory: DirectoryState = create(KEEPER, 'kv/m.0', new Uint8Array());
    now = 1000n;
    config: Config = { ...defaultConfig, pageRows: 2, pageBytes: 100, cleanRows: 2 };
    killAt?: [
        string,
        number
    ];
    counts = new Map<string, number>();
    kills = 0;
    faults = false;
    upload = false;
    randomFaults = false;
    uploading = false;
    script?: (from: string, to: string, op: string, body: Uint8Array) => Fate;
    late: [
        string,
        string,
        string,
        Uint8Array
    ][] = [];
    known = new Map<string, {
        key: Uint8Array;
        data: Uint8Array;
        uncertain: Uint8Array[];
    }>();
    rng: Rng;
    steps = new Set<string>();
    calls = new Map<string, number>();
    /** The shard class's `WASMKEEP_SHARD_HOLD`, if set. */
    hold?: string;
    constructor(seed = 100, rows = 8) {
        this.rng = new Rng(seed);
        for (const name of [KEEPER, 'kv/m.0', 'kv/m.1'])
            this.ensure(name);
        const setup = new Uint8Array([0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 9, ...toBytes('directory')]);
        assert.equal(this.deliver('driver/main', KEEPER, 'setup', setup).status, 200);
        for (let i = 0; i < rows; i++)
            this.put(toBytes('k' + i), toBytes('v' + i));
        for (const a of this.actors.values())
            a.bucket = snapshot(a.db);
    }
    ensure(name: string): Actor {
        let a = this.actors.get(name);
        if (a)
            return a;
        a = { db: new DatabaseSync(':memory:'), bucket: [], transaction: false, dead: false };
        this.actors.set(name, a);
        initWith(this.env(name));
        a.bucket = snapshot(a.db);
        return a;
    }
    tick(name: string): void {
        const a = this.actors.get(name)!;
        if (a.dead)
            throw new Kill(name);
        if (!this.faults)
            return;
        const n = (this.counts.get(name) ?? 0) + 1;
        this.counts.set(name, n);
        if ((this.killAt?.[0] === name && this.killAt[1] === n) || (this.randomFaults && this.rng.chance(.004))) {
            a.dead = true;
            this.kills++;
            throw new Kill(name);
        }
    }
    /** A killed actor comes back from its bucket (a takeover) and runs its
     * init, without faults, as the Rust model's does: one killed in its
     * first init has no tables in its bucket yet. */
    /** An actor's bucket: what a restore can put back. */
    bucketOf(name: string): Snapshot { return this.actors.get(name)!.bucket; }
    /** Puts an actor back at an earlier copy of its bucket, as a restore
     * does: its database and its bucket become that copy, then its init. */
    putBack(name: string, copy: Snapshot): void {
        const a = this.ensure(name);
        a.db.close();
        a.db = restore(copy);
        a.bucket = copy;
        a.dead = false;
        a.transaction = false;
        a.alarm = this.now;
        initWith(this.env(name));
    }
    /** Fires one actor's alarm, due or not. */
    fire(name: string): void {
        this.actors.get(name)!.alarm = undefined;
        onAlarmWith(this.env(name), this.config);
    }
    restart(name: string): void {
        const a = this.actors.get(name)!;
        a.db.close();
        a.db = restore(a.bucket);
        a.dead = false;
        a.transaction = false;
        const faults = this.faults;
        this.faults = false;
        try {
            initWith(this.env(name));
        }
        finally {
            this.faults = faults;
        }
    }
    env(name: string): Env {
        const w = this, a = this.actors.get(name)!;
        const exec = (sql: string, params: Value[] = []): bigint => {
            w.tick(name);
            const n = BigInt(a.db.prepare(sql).run(...params).changes);
            if (sql === 'BEGIN')
                a.transaction = true;
            if (sql === 'COMMIT' || sql === 'ROLLBACK')
                a.transaction = false;
            if (w.upload && !a.transaction)
                a.bucket = snapshot(a.db);
            return n;
        };
        const flush = () => { w.tick(name); if (w.uploading || (w.faults && w.randomFaults && w.rng.chance(.03)))
            throw new ShardError('storage', 'not durable: still uploading'); a.bucket = snapshot(a.db); };
        return {
            exec, execDurable: (s, p = []) => { const n = exec(s, p); flush(); return n; },
            query: (s, p = []) => { w.tick(name); return query(a.db, s, p); }, flush,
            nowMs: () => w.now, random: () => { const b = new Uint8Array(16); const d = new DataView(b.buffer); d.setBigUint64(0, w.rng.next()); d.setBigUint64(8, w.rng.next()); return b; },
            var: n => n === HOLD_VAR ? w.hold : undefined,
            alarm: () => a.alarm, setAlarm: at => { a.alarm = at; }, me: () => ({ tenant: 't', class: name.split('/')[0], name: name.split('/')[1] }),
            call(to, op, body) {
                w.tick(name);
                w.calls.set(op, (w.calls.get(op) ?? 0) + 1);
                let fate = w.script?.(name, to, op, body) ?? 'deliver';
                if (w.faults && w.randomFaults && fate === 'deliver') {
                    const n = Number(w.rng.next() % 100n);
                    fate = n < 5 ? 'before' : n < 10 ? 'after' : n < 14 ? 'late' : n < 17 ? 'duplicate' : 'deliver';
                }
                if (fate === 'before')
                    throw new ShardError('call', 'lost before delivery');
                if (fate === 'late') {
                    w.late.push([name, to, op, body]);
                    throw new ShardError('call', 'arrives later');
                }
                if (fate === 'bump')
                    w.directory = { ...w.directory, map: { ...w.directory.map, version: w.directory.map.version + 1n } };
                let r: Reply;
                try {
                    r = w.deliver(name, to, op, body);
                }
                catch (e) {
                    if (e instanceof Kill) {
                        w.restart(e.who);
                        throw new ShardError('call', 'callee killed');
                    }
                    throw e;
                }
                if (fate === 'duplicate')
                    w.late.push([name, to, op, body]);
                if (fate === 'after')
                    throw new ShardError('call', 'answer lost');
                w.tick(name);
                return r;
            },
        };
    }
    dir(env: Env): Dir {
        return {
            create: () => this.directory.map,
            entries: () => { this.tick(KEEPER); return this.directory.map; },
            change: (_address, c) => { this.tick(KEEPER); this.directory = change(this.directory, KEEPER, c); this.tick(KEEPER); return this.directory.map; },
        };
    }
    deliver(from: string, to: string, op: string, body: Uint8Array): Reply {
        this.ensure(to);
        const env = this.env(to);
        wakeIfLost(env);
        const r = to === KEEPER ? serveKeeperWith(env, this.dir(env), 't/' + from, op, body) : serveWith(env, KvStore, this.config, 't/' + from, op, body);
        return r ?? { status: 404, body: new Uint8Array() };
    }
    start(ask: Ask): string {
        const source = this.directory.map.entries.find(e => e.lo === ask.lo)!.target;
        const r = this.deliver('driver/main', source, 'start', encodeAsk(ask).finish());
        assert.equal(r.status, 200, new TextDecoder().decode(r.body));
        return source;
    }
    put(key: Uint8Array, data: Uint8Array): void {
        const target = lookup(this.directory.map, point(key)).target;
        this.ensure(target);
        try {
            const r = keyRequest(this.env(target), key, { kind: 'put', value: data });
            if (r.status === 200)
                this.known.set(hex(key), { key, data, uncertain: [] });
        }
        catch (e) {
            this.known.get(hex(key))?.uncertain.push(data);
            if (e instanceof Kill)
                this.restart(e.who);
            else if (!(e instanceof ShardError))
                throw e;
        }
    }
    /** The ranges an actor's bucket holds (a takeover brings them back). */
    bucketRanges(name: string): Range[] {
        const t = this.actors.get(name)!.bucket.find(t => t.name === 'wasmkeep_shard_ranges');
        const at = (v: Value) => new DataView((v as Uint8Array).buffer, (v as Uint8Array).byteOffset, 8).getBigUint64(0);
        return (t?.rows ?? []).map(r => ({ lo: at(r[0]), hi: r[1] === null ? undefined : at(r[1]), state: r[2] as Range['state'], version: 0n, held: r[4] !== 0n }));
    }
    invariant(): void {
        const before = this.faults;
        this.faults = false;
        try {
            const shards = [...this.actors].filter(([n]) => n !== KEEPER).map(([name]) => {
                const live = rangesIn(this.env(name))[0];
                return { name, states: [live, this.bucketRanges(name)] };
            });
            for (let i = 0; i < shards.length; i++)
                for (let j = i + 1; j < shards.length; j++)
                    for (const a of shards[i].states)
                        for (const b of shards[j].states) {
                            for (const x of a.filter(r => r.state === 'serving' && !r.held))
                                for (const y of b.filter(r => r.state === 'serving' && !r.held))
                                    assert(!((x.hi === undefined || y.lo < x.hi) && (y.hi === undefined || x.lo < y.hi)), `double serving: ${shards[i].name}, ${shards[j].name}`);
                        }
        }
        finally {
            this.faults = before;
        }
    }
    /** Fires the earliest alarm; `check`: the invariant after it (a world
     * a restore left with two servers checks its own). */
    step(check = true): boolean {
        // A kill the code swallowed (one at a `ROLLBACK`, which
        // `transaction` ignores, under another error) killed the actor all
        // the same: it comes back from its bucket.
        for (const [name, a] of this.actors)
            if (a.dead)
                this.restart(name);
        const previous = this.faults;
        this.faults = false;
        for (const [name] of this.actors) {
            const r = loadChange(this.env(name));
            if (r)
                this.steps.add(r.step);
        }
        this.faults = previous;
        let due: [
            string,
            bigint
        ] | undefined;
        for (const [name, a] of this.actors)
            if (a.alarm !== undefined && (!due || a.alarm < due[1]))
                due = [name, a.alarm];
        if (!due)
            return false;
        if (due[1] > this.now)
            this.now = due[1];
        const [name] = due, a = this.actors.get(name)!;
        a.alarm = undefined;
        try {
            onAlarmWith(this.env(name), this.config);
        }
        catch (e) {
            if (e instanceof Kill) {
                this.restart(e.who);
                a.alarm = this.now + 1n;
            }
            else
                throw e;
        }
        if (check)
            this.invariant();
        return true;
    }
    drain(): void {
        while (this.late.length) {
            const args = this.late.shift()!;
            try {
                this.deliver(...args);
            }
            catch (e) {
                if (e instanceof Kill)
                    this.restart(e.who);
                else
                    throw e;
            }
            this.invariant();
        }
    }
    finish(): void {
        this.faults = false;
        this.script = undefined;
        this.uploading = false;
        this.drain();
        for (let i = 0; i < 2000; i++) {
            for (const [name] of this.actors)
                wakeIfLost(this.env(name));
            if (!this.step())
                break;
            if (i === 1999)
                throw new Error('model did not settle');
        }
        this.invariant();
        for (const [name, a] of this.actors) {
            assert.equal(loadChange(this.env(name)), undefined, name + ' still changing');
            if (name === KEEPER)
                continue;
            const ranges = rangesIn(this.env(name))[0];
            for (const r of query(a.db, 'SELECT key, point FROM wasmkeep_shard_kv')) {
                const key = r[0] as Uint8Array, p = point(key);
                assert(ranges.some(r => r.state === 'serving' && !r.held && contains(r.lo, r.hi, p)), 'leftover row');
            }
        }
        for (const { key, data, uncertain } of this.known.values()) {
            let copies = 0;
            for (const [name] of this.actors) {
                if (name === KEEPER)
                    continue;
                const r = KvStore.row(this.env(name), key);
                if (r) {
                    copies++;
                    const rd = new Reader(r.data);
                    rd.u64();
                    rd.u64();
                    const actual = rd.bytes()!;
                    assert([data, ...uncertain].some(v => hex(v) === hex(actual)), 'acknowledged value lost');
                }
            }
            assert.equal(copies, 1, 'key lost or doubled');
        }
    }
    close(): void { for (const a of this.actors.values())
        a.db.close(); }
}
import { Reader } from '../src/wire';
