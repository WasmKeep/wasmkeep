/** Routed calls retry only explicit ownership refusals, never ambiguous calls. */
import { subscribeDuration } from 'wasi:clocks/monotonic-clock@0.2.12';
import { getRandomU64 } from 'wasi:random/random@0.2.12';
import { Client as Directory } from './directory-client';
import { lookup, type Map, type Entry, type Keep } from './directory-state';
import { call } from './call';
import { dispose } from './stream-error';
import { Reader, Writer, toBytes } from './wire';
import { Names, ShardError, PREFIX, RETRY_FOR_MS, shapeShard, checkShape, widestCut, encodeAsk, decodeKeeperStatus, decodeShardStatus, followsHint, num, bytes, end, eq, type Answer, type Route, type Kind, type KeeperStatus, type ShardStatus } from './shard-state';
export interface Io {
    nowMs(): number;
    sleepMs(ms: number): void;
    random(): bigint;
    lookup(p: bigint): {
        entry: Entry;
        version: bigint;
    };
    entries(): Map;
}
export function pause(ms: number): void { const p = subscribeDuration(BigInt(ms) * 1000000n); try {
    p.block();
}
finally {
    dispose(p);
} }
function directoryCall<T>(f: () => T): T {
    try { return f(); }
    catch (e) { throw new ShardError('call', `directory: ${e}`); }
}
export function liveIo(names: Names): Io { const d = new Directory(names.directory()); return { nowMs: () => Date.now(), sleepMs: pause, random: getRandomU64, lookup: p => directoryCall(() => d.lookup(p)), entries: () => directoryCall(() => d.entries()) }; }
export function targetOf(names: Names, target: string): string { if (names.shardNumber(target) === undefined)
    throw new ShardError('invalid', `the map names ${target}, not a shard of it`); return target; }
export interface Snapshot {
    map?: Map;
}
export type Attempt<T> = {
    served: T;
} | {
    refused: Answer;
};
export function routed<T>(names: Names, route: Route, snapshot: Snapshot, point: bigint, retryForMs: number, io: Io, attempt: (target: string) => Attempt<T>): T {
    names.validate();
    const deadline = io.nowMs() + retryForMs;
    const read = (): [
        string,
        bigint
    ] => {
        if (route.kind === 'snapshot') {
            const m = io.entries();
            snapshot.map = m;
            return [targetOf(names, lookup(m, point).target), m.version];
        }
        const { entry, version } = io.lookup(point);
        return [targetOf(names, entry.target), version];
    };
    let target: string, known: bigint | undefined;
    if (route.kind === 'shape')
        target = names.shard(shapeShard(route.count, point));
    else if (route.kind === 'snapshot' && snapshot.map) {
        target = targetOf(names, lookup(snapshot.map, point).target);
        known = snapshot.map.version;
    }
    else
        [target, known] = read();
    let wait = 50, justRead = false, hinted = false;
    for (;;) {
        const reply = attempt(target);
        if ('served' in reply)
            return reply.served;
        const a = reply.refused;
        // The hint, once per request: the shard it names checks its own rows.
        if (a.kind === 'moved' && a.hint !== undefined && !hinted && followsHint(names, target, a.hint)) {
            hinted = true;
            target = a.hint;
            continue;
        }
        if (a.kind === 'moved' && !justRead && route.kind !== 'directory' && (known === undefined || known < a.version)) {
            [target, known] = read();
            justRead = true;
            continue;
        }
        const now = io.nowMs();
        if (now >= deadline)
            throw new ShardError('closed');
        const jitter = Number(io.random() % BigInt(wait / 2 + 1));
        const delay = a.kind === 'closed' ? Number(a.delayMs > 800n ? 800n : a.delayMs) : 0;
        io.sleepMs(Math.min(Math.max(wait / 2 + jitter, delay), deadline - now));
        wait = Math.min(wait * 2, 800);
        [target, known] = read();
        justRead = false;
    }
}
export interface Status {
    keeper: KeeperStatus;
    source?: ShardStatus;
}
export function answerError(status: number, body: Uint8Array): ShardError {
    const text = new TextDecoder().decode(body).trim();
    return new ShardError(status === 400 ? 'invalid' : status === 403 ? 'forbidden' : status === 409 ? text.startsWith('busy') ? 'busy' : text.startsWith('conflict') ? 'conflict' : 'refused' : 'call', text);
}
/** Operator/app calls. Expose these only behind your application's access rule. */
export class Admin {
    private names: Names;
    constructor(cls: string, map: string) { this.names = new Names(cls, map); }
    withDirectoryClass(cls: string): this { this.names = this.names.withDirectoryClass(cls); return this; }
    private call(address: string, op: string, body: Uint8Array = new Uint8Array()): Uint8Array {
        const r = call(address, 'POST', PREFIX + op, [], body);
        if ('error' in r)
            throw new ShardError('call', r.error);
        if (r.reply.status !== 200)
            throw answerError(r.reply.status, r.reply.body);
        return r.reply.body;
    }
    entries(): Map { this.names.validate(); return directoryCall(() => new Directory(this.names.directory()).entries()); }
    private keeperStatus(): KeeperStatus { return decodeKeeperStatus(this.call(this.names.keeper(), 'status')); }
    private shardStatus(address: string): ShardStatus { return decodeShardStatus(this.call(address, 'status')); }
    status(): Status { this.names.validate(); const keeper = this.keeperStatus(); return { keeper, source: keeper.current && this.shardStatus(keeper.current.source) }; }
    cancel(): boolean { const g = this.keeperStatus().current; if (!g)
        return false; this.call(g.source, 'cancel', new Writer().u64(g.op).bytes(new Uint8Array()).finish()); return true; }
    split(lo: bigint, at: bigint): bigint {
        const e = this.entries().entries.find(e => e.lo === lo);
        if (!e)
            throw new ShardError('refused', 'the map has no entry at that lo');
        if (at <= lo || (e.hi !== undefined && at >= e.hi))
            throw new ShardError('invalid');
        return this.start(e.target, lo, e.hi, { kind: 'split', at });
    }
    merge(lo: bigint, keep: Keep): bigint { const e = this.entries().entries.find(e => e.lo === lo); if (!e)
        throw new ShardError('refused', 'the map has no entry at that lo'); return this.start(e.target, lo, e.hi, { kind: 'merge', keep }); }
    private start(source: string, lo: bigint, hi: bigint | undefined, kind: Kind): bigint {
        targetOf(this.names, source);
        const rd = new Reader(this.call(source, 'start', encodeAsk({ lo, hi, kind }).finish())), request = bytes(rd);
        end(rd);
        const deadline = Date.now() + RETRY_FOR_MS;
        for (;;) {
            const s = this.shardStatus(source), c = s.change;
            if (c && eq(c.request, request) && c.op !== undefined)
                return c.op;
            const outcome = s.outcomes.find(o => eq(o[0], request));
            if (outcome) {
                if (outcome[1] !== undefined && outcome[2] === 'done')
                    return outcome[1];
                throw new ShardError(outcome[2].startsWith('refused: busy') ? 'busy' : 'refused', outcome[2]);
            }
            if (Date.now() >= deadline)
                throw new ShardError('call', 'the change was not granted in time');
            pause(20);
        }
    }
    setup(n: number | bigint): bigint {
        this.names.validate();
        const count = checkShape(n), rd = new Reader(this.call(this.names.keeper(), 'setup', new Writer().u64(count).bytes(toBytes(this.names.directoryClass)).finish()));
        let have = num(rd);
        end(rd);
        const deadline = Date.now() + 20000;
        while (have < count) {
            const g = this.keeperStatus().current;
            const cut = g ? undefined : widestCut(this.entries());
            const op = g?.op ?? (cut ? this.split(...cut) : (() => { throw new ShardError('invalid'); })());
            while (this.keeperStatus().current?.op === op && Date.now() < deadline)
                pause(20);
            have = BigInt(this.entries().entries.length);
            if (Date.now() >= deadline && have < count)
                break;
        }
        if (have < count)
            throw new ShardError('not-built', `the map has ${have} of ${count} entries; run setup again`);
        return have;
    }
}
