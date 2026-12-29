/** The key-value API on an explicitly reshardable map. */
import { callKnown, getMany } from './call';
import { Reader, toBytes, toU64, toU32, hex, lossy, MAX_KEY_LEN, mergePages } from './wire';
import { point } from './directory-state';
import { Names, PREFIX, RETRY_FOR_MS, ShardError, HINT_HEADER, VERSION_HEADER, parseRefusal, coversOnce, num, bytes, getHi, end, type Route, type Bounds } from './shard-state';
import { routed, liveIo, targetOf, type Snapshot } from './shard-client';
import { KvError } from './kv-client';
/** Exact u64 versions and expiry times, including values above 2^53. */
export interface MapEntry {
    value: Uint8Array;
    version: bigint;
    expiresAt?: bigint;
}
export type MapExpect = 'any' | 'absent' | {
    version: bigint | number;
};
export interface MapPutOptions {
    expect?: MapExpect;
    ttlMs?: bigint | number;
    durable?: boolean;
}
export const EXPECT = 'x-wasmkeep-kv-expect', TTL = 'x-wasmkeep-kv-ttl-ms', DURABLE = 'x-wasmkeep-kv-durable';
export function encodeMapExpect(e: MapExpect): string { return typeof e === 'string' ? e : toU64(e.version).toString(); }
export function decodeMapEntry(body: Uint8Array): MapEntry { const r = new Reader(body), version = num(r), expiry = num(r), value = bytes(r); end(r); return { value, version, expiresAt: expiry === 0n ? undefined : expiry }; }
export function decodeListing(body: Uint8Array): [
    Bounds[],
    Uint8Array[]
] {
    const r = new Reader(body), n = num(r);
    if (n > 4096n)
        throw new ShardError('invalid');
    const ranges: Bounds[] = [];
    for (let i = 0n; i < n; i++) {
        const lo = num(r);
        ranges.push([lo, getHi(r, lo)]);
    }
    // The keys, a nested body: bytes after them are ignored too.
    const k = new Reader(bytes(r)), count = num(k), keys: Uint8Array[] = [];
    for (let i = 0n; i < count; i++)
        keys.push(bytes(k));
    end(k);
    end(r);
    return [ranges, keys];
}
const refused = (status: number, body: Uint8Array): never => { throw new KvError('refused', lossy(body), status); };
/** A mapped shard's answer to a get that is not a refusal: the entry, none
 * (`404`), or the request's error. */
export function mappedGet(s: number, b: Uint8Array): MapEntry | undefined { return s === 200 ? decodeReply(() => decodeMapEntry(b)) : s === 404 ? undefined : refused(s, b); }
/** Fixed replies have one word. Mapped v1 allows extension fields. */
export function written(status: number, body: Uint8Array, deletion: boolean, mapped: boolean): bigint {
  if (status === 409) throw new KvError("conflict");
  if (status !== 200) {
    const error = new KvError("refused", lossy(body), status);
    if ([400, 403, 404, 405, 413, 501, 503].includes(status)) throw error;
    throw new KvError("call", error.message, status);
  }
  const n = new Reader(body).u64();
  if (n === undefined || (!mapped && (body.length !== 8 || n > BigInt(Number.MAX_SAFE_INTEGER))) ||
      (deletion ? n > 1n : n === 0n)) {
    throw new KvError("call", "shard answered 200: malformed reply from shard", 200);
  }
  return n;
}

/** A mapped shard's answer to a put that is not a refusal: the new version. */
export function mappedPut(s: number, b: Uint8Array): bigint {
    return written(s, b, false, true);
}
/** A mapped shard's answer to a delete that is not a refusal: whether the key was there. */
export function mappedDelete(s: number, b: Uint8Array): boolean {
    return written(s, b, true, true) === 1n;
}
function convert(e: unknown): never { if (e instanceof ShardError)
    throw new KvError(e.kind === 'closed' ? 'closed' : e.kind === 'storage' ? 'storage' : 'call', e.message); throw e; }
function decodeReply<T>(f: () => T): T {
    try { return f(); }
    catch (e) {
        if (e instanceof ShardError && e.kind === 'invalid')
            throw new KvError('refused', 'malformed reply from shard', 200);
        throw e;
    }
}
/** Which shard answered a `MapClient`'s last key request, and under which map
 * version (`MapClient.lastAnswered()`). */
export interface Answered {
    /** The shard that served the request (`class/name`): the one called last. */
    shard: string;
    /** The map version of the range that served it, as the shard's own rows
     * hold it (`VERSION_HEADER`); `undefined` from a shard before 0.16.1. */
    version?: bigint;
}
/** No read cache: every key request is checked against the owner's database. */
export class MapClient {
    private answered: Answered | undefined;
    private names: Names;
    private routing: Route = { kind: 'directory' };
    private snapshot: Snapshot = {};
    private retryMs = RETRY_FOR_MS;
    constructor(cls: string, map: string) { this.names = new Names(cls, map); }
    route(route: Route): this { this.routing = route; if (route.kind === 'snapshot')
        this.snapshot.map = { version: route.map.version, entries: route.map.entries.map(e => ({ ...e, meta: e.meta.slice() })) }; return this; }
    directoryClass(cls: string): this { this.names = this.names.withDirectoryClass(cls); return this; }
    retryFor(ms: number): this { toU64(ms); this.retryMs = ms; return this; }
    private send<T>(key: string | Uint8Array, method: string, headers: [
        string,
        string
    ][], body: Uint8Array, served: (status: number, body: Uint8Array) => T): T {
        const k = toBytes(key);
        if (k.length > MAX_KEY_LEN)
            throw new KvError('key-too-long');
        this.answered = undefined;
        try {
            return routed<T>(this.names, this.routing, this.snapshot, point(k), this.retryMs, liveIo(this.names), target => {
                // This client reads the hint of a `409 moved` (ADR 0049).
                const r = callKnown(target, method, `${PREFIX}kv/k/${hex(k)}`, [...headers, [HINT_HEADER, '1']], body);
                if ('error' in r)
                    throw new KvError('call', r.error);
                const a = parseRefusal(r.reply.status, r.reply.body);
                if (a)
                    return { refused: a };
                const v = r.reply.headers?.find(([n]) => n.toLowerCase() === VERSION_HEADER)?.[1];
                this.answered = { shard: target, version: v !== undefined && /^[0-9]+$/.test(v) ? BigInt(v) : undefined };
                return { served: decodeReply(() => served(r.reply.status, r.reply.body)) };
            });
        }
        catch (e) {
            return convert(e);
        }
    }
    /** Which shard answered the last key request (`get`, a write or a
     * delete), and under which map version: `undefined` if it got no shard's
     * answer (a refusal for the whole retry time, a failed call). Set on a
     * conflict too, which is that shard's answer. */
    lastAnswered(): Answered | undefined { return this.answered && { ...this.answered }; }
    get(key: string | Uint8Array): MapEntry | undefined { return this.send(key, 'GET', [], new Uint8Array(), mappedGet); }
    put(key: string | Uint8Array, value: string | Uint8Array): bigint { return this.putWith(key, value); }
    compareAndSet(key: string | Uint8Array, expected: bigint | number | undefined, value: string | Uint8Array): bigint { return this.putWith(key, value, { expect: expected === undefined ? 'absent' : { version: expected } }); }
    putWith(key: string | Uint8Array, value: string | Uint8Array, options: MapPutOptions = {}): bigint {
        const headers: [
            string,
            string
        ][] = [[EXPECT, encodeMapExpect(options.expect ?? 'any')], [DURABLE, options.durable === false ? '0' : '1']];
        if (options.ttlMs !== undefined)
            headers.push([TTL, toU64(options.ttlMs).toString()]);
        return this.send(key, 'PUT', headers, toBytes(value), mappedPut);
    }
    delete(key: string | Uint8Array): boolean { return this.deleteWith(key, 'any'); }
    deleteIf(key: string | Uint8Array, version: bigint | number): boolean { return this.deleteWith(key, { version }); }
    private deleteWith(key: string | Uint8Array, expect: MapExpect): boolean {
        return this.send(key, 'DELETE', [[EXPECT, encodeMapExpect(expect)]], new Uint8Array(), mappedDelete);
    }
    /** Accepted only when the responding shards' served ranges cover the
     * whole map exactly once. This is not a cross-shard snapshot. */
    list(prefix: string | Uint8Array, after: string | Uint8Array | undefined, limit: number): Uint8Array[] {
        toU32(limit, 'limit');
        try { this.names.validate(); } catch (e) { return convert(e); }
        const io = liveIo(this.names), deadline = io.nowMs() + this.retryMs;
        let path = `${PREFIX}kv/list?prefix=${hex(toBytes(prefix))}&limit=${limit}`;
        if (after !== undefined)
            path += `&after=${hex(toBytes(after))}`;
        let wait = 50;
        try {
            for (;;) {
                const targets = [...new Set(io.entries().entries.map(e => targetOf(this.names, e.target)))], ranges: Bounds[] = [], pages: Uint8Array[][] = [];
                let complete = true;
                for (let i = 0; i < targets.length; i += 16)
                    for (const answer of getMany(targets.slice(i, i + 16), path)) {
                        if ('error' in answer)
                            throw new KvError('call', `listing a shard: ${answer.error}`);
                        const r = answer.reply;
                        if (parseRefusal(r.status, r.body)) {
                            complete = false;
                            continue;
                        }
                        if (r.status !== 200)
                            refused(r.status, r.body);
                        const [rs, keys] = decodeReply(() => decodeListing(r.body));
                        ranges.push(...rs);
                        pages.push(keys);
                    }
                if (complete && coversOnce(ranges))
                    return mergePages(pages, limit);
                const now = io.nowMs();
                if (now >= deadline)
                    throw new KvError('closed');
                io.sleepMs(Math.min(wait, deadline - now));
                wait = Math.min(wait * 2, 800);
            }
        }
        catch (e) {
            return convert(e);
        }
    }
}
