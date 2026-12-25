/** A mapped KV class: range ownership, transactional deltas, expiry and resharding. */
import type { ActorDefinition, ActorRequest, ActorResponse } from './index';
import { Reader, Writer, toBytes, MAX_KEY_LEN, header } from './wire';
import { point } from './directory-state';
import { PREFIX, HINT_HEADER, VERSION_HEADER, parseRefusal, defaultConfig, parseRole, sat, num, bytes, end, corrupt, ShardError, type Config, type Row, type Bounds, type Reply } from './shard-state';
import { host, hostDir } from './shard';
import { initWith as shardInit, heldIn, heldAnswer, HOLD_RECHECK_MS, admitIn, servedVersionIn, refuseIn, servingIn, deltaNeeded, recordDelta, wakeIfLost, transaction, int, blob, pointOf, pt, optPt, textReply, errorReply, type Db, type Env, type Store, type Dir, type Value } from './shard-node';
import { drive, serveWith } from './shard-change';
import { serveKeeperWith } from './shard-keeper';
import { ensure, fromPlain } from './schema';
import { SHARD_KV } from './forms';
import { EXPECT, TTL, DURABLE, encodeMapEntry, decodeMapEntry, encodeListing, type MapEntry, type MapExpect, type MapPutOptions } from './kv-map-client';
const KV = 'wasmkeep_shard_kv';
export const MAX_MAPPED_VALUE = 16 * 1024 * 1024 - 64 * 1024;
function seq(db: Db): bigint { return int(db.query('SELECT seq FROM wasmkeep_shard_kv_meta WHERE id = 1')[0]?.[0]) ?? corrupt(); }
function rowOf(r: Value[], p: bigint, key: Uint8Array): Row { return { point: p, key, data: encodeMapEntry({ value: blob(r[0]) ?? new Uint8Array(), version: int(r[1]) ?? corrupt(), expiresAt: int(r[2]) }) }; }
export const KvStore: Store = {
    rowsAfter(db, lo, hi, after, maxRows, maxBytes) {
        const ap = after ? pt(after[0]) : null, ak = after?.[1] ?? null;
        const filter = `FROM ${KV} WHERE point >= ?1 AND (?2 IS NULL OR point < ?2) AND (?3 IS NULL OR point > ?3 OR (point = ?3 AND key > ?4)) ORDER BY point, key LIMIT ?5`;
        const sizes = db.query(`SELECT length(key) + length(value) ${filter}`, [pt(lo), optPt(hi), ap, ak, BigInt(maxRows + 1)]);
        let count = 0, size = 0;
        for (const r of sizes) {
            const n = Number(int(r[0]) ?? 0n);
            if (count > 0 && (count === maxRows || size + n > maxBytes))
                break;
            count++;
            size += n;
        }
        const rows = db.query(`SELECT value, version, expires_at, point, key ${filter}`, [pt(lo), optPt(hi), ap, ak, BigInt(count)]).map(r => rowOf(r, pointOf(r[3]), blob(r[4]) ?? corrupt()));
        return [rows, count < sizes.length];
    },
    row(db, key) { const r = db.query(`SELECT value, version, expires_at, point FROM ${KV} WHERE key = ?1`, [key])[0]; return r && rowOf(r, pointOf(r[3]), key); },
    apply(db, rows, absent) {
        for (const r of rows) {
            if (point(r.key) !== r.point)
                throw new ShardError('invalid', 'a row with another point');
            const e = decodeMapEntry(r.data);
            db.exec(`INSERT OR REPLACE INTO ${KV} (key, point, value, version, expires_at) VALUES (?1, ?2, ?3, ?4, ?5)`, [r.key, pt(r.point), e.value, e.version, e.expiresAt ?? null]);
        }
        for (const k of absent)
            db.exec(`DELETE FROM ${KV} WHERE key = ?1`, [k]);
    },
    deleteRange(db, lo, hi, limit) { return db.exec(`DELETE FROM ${KV} WHERE key IN (SELECT key FROM ${KV} WHERE point >= ?1 AND (?2 IS NULL OR point < ?2) LIMIT ?3)`, [pt(lo), optPt(hi), BigInt(limit)]); },
    sealData(db) { return new Writer().u64(seq(db)).finish(); },
    size(db, lo, hi) {
        const r = db.query(SIZE_SQL, [pt(lo), optPt(hi)])[0];
        return [int(r?.[0]) ?? 0n, int(r?.[1]) ?? 0n];
    },
    applySeal(db, data) { const theirs = num(new Reader(data)); db.exec('UPDATE wasmkeep_shard_kv_meta SET seq = max(seq, ?1) WHERE id = 1', [theirs]); },
};
/** A range's rows and bytes, read from the table's own b-tree: through the
 * `(point, key)` index each row is a lookup in the table, which reads its
 * overflow pages. `NOT INDEXED` alone does not keep this WITHOUT ROWID
 * table off the index; the `+point` terms do (as in the Rust SDK). */
export const SIZE_SQL = `SELECT count(*), coalesce(sum(length(key) + length(value)), 0) FROM ${KV} NOT INDEXED WHERE +point >= ?1 AND (?2 IS NULL OR +point < ?2)`;
/** Creates the shard module's tables and the store's, and writes the
 * shard's first state if it has none. Throws when they are in a form this
 * SDK does not read (`wasmkeep_schema`). */
export function initWith(env: Env): void {
    shardInit(env);
    ensure(fromPlain(env), SHARD_KV);
    for (const s of [
        SHARD_KV.tables[0].ddl,
        `CREATE INDEX IF NOT EXISTS wasmkeep_shard_kv_point ON ${KV} (point, key)`,
        `CREATE INDEX IF NOT EXISTS wasmkeep_shard_kv_expiry ON ${KV} (expires_at) WHERE expires_at IS NOT NULL`,
        SHARD_KV.tables[1].ddl,
        'INSERT OR IGNORE INTO wasmkeep_shard_kv_meta (id, seq) VALUES (1, 0)',
    ])
        env.exec(s);
}
export type KeyOp = {
    kind: 'get';
} | {
    kind: 'put';
    value: Uint8Array;
    options?: MapPutOptions;
} | {
    kind: 'delete';
    expect?: MapExpect;
    durable?: boolean;
};
function live(db: Db, key: Uint8Array, now: bigint): MapEntry | undefined {
    const r = db.query(`SELECT value, version, expires_at FROM ${KV} WHERE key = ?1 AND (expires_at IS NULL OR expires_at > ?2)`, [key, now])[0];
    return r && { value: blob(r[0]) ?? new Uint8Array(), version: int(r[1]) ?? 0n, expiresAt: int(r[2]) };
}
function write(db: Db, key: Uint8Array, expect: MapExpect, durable: boolean, now: bigint, put?: [
    Uint8Array,
    bigint | undefined
]): [
    bigint,
    boolean
] {
    const p = point(key);
    return transaction(db, durable, db => {
        const current = live(db, key, now)?.version;
        if (expect === 'absent' ? current !== undefined : expect !== 'any' && current !== BigInt(expect.version))
            throw new ShardError('conflict');
        let version = 0n;
        if (put) {
            db.exec('UPDATE wasmkeep_shard_kv_meta SET seq = seq + 1 WHERE id = 1');
            version = seq(db);
            db.exec(`INSERT INTO ${KV} (key, point, value, version, expires_at) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (key) DO UPDATE SET value = excluded.value, version = excluded.version, expires_at = excluded.expires_at`, [key, pt(p), put[0], version, put[1] ?? null]);
        }
        else
            db.exec(`DELETE FROM ${KV} WHERE key = ?1`, [key]);
        if (deltaNeeded(db, p))
            recordDelta(db, key);
        return [version, current !== undefined];
    });
}
export function keyRequest(env: Env, key: Uint8Array, op: KeyOp): Reply { return keyRequestWith(env, key, op, false); }
/** `keyRequest` for a caller that reads the hint of a `409 moved` (`hint`:
 * the request carried `HINT_HEADER`). */
export function keyRequestWith(env: Env, key: Uint8Array, op: KeyOp, hint: boolean): Reply {
    if (key.length > MAX_KEY_LEN)
        return textReply(400, 'key too long');
    if (heldIn(env))
        return heldAnswer();
    const p = point(key), refused = refuseIn(env, admitIn(env, p), p, hint);
    if (refused)
        return refused;
    const now = env.nowMs();
    if (op.kind === 'get') {
        const e = live(env, key, now);
        return e ? { status: 200, body: encodeMapEntry(e) } : textReply(404, 'no such key');
    }
    if (op.kind === 'put') {
        if (op.value.length > MAX_MAPPED_VALUE)
            return textReply(413, 'value too large for a mapped shard');
        // An expiry past SQLite's integer range is kept at the largest one, as the Rust shards store it.
        const options = op.options ?? {}, expires = options.ttlMs === undefined ? undefined : minBig(sat(now + BigInt(options.ttlMs)), I64_MAX);
        const [v] = write(env, key, options.expect ?? 'any', options.durable !== false, now, [op.value, expires]);
        const pending = env.alarm();
        if (expires !== undefined && (pending === undefined || pending > expires))
            env.setAlarm(expires);
        return { status: 200, body: new Writer().u64(v).finish() };
    }
    const [, removed] = write(env, key, op.expect ?? 'any', op.durable !== false, now);
    return { status: 200, body: new Writer().u64(removed ? 1 : 0).finish() };
}
export function inRanges(ranges: Bounds[], first: number): [
    string,
    Value[]
] {
    const params: Value[] = [], clauses: string[] = [];
    for (const [lo, hi] of ranges) {
        const p = first + params.length;
        params.push(pt(lo), optPt(hi));
        clauses.push(`(point >= ?${p} AND (?${p + 1} IS NULL OR point < ?${p + 1}))`);
    }
    return [clauses.length ? '(' + clauses.join(' OR ') + ')' : '0', params];
}
export function listRequest(env: Env, prefix: Uint8Array, after: Uint8Array | undefined, limit: number): Reply {
    if (heldIn(env))
        return heldAnswer();
    const serving = servingIn(env), [filter, more] = inRanges(serving, 6);
    const rows = env.query(`SELECT key FROM ${KV} WHERE key >= ?1 AND substr(key, 1, ?2) = ?1 AND (?3 IS NULL OR key > ?3) AND (expires_at IS NULL OR expires_at > ?4) AND ${filter} ORDER BY key LIMIT ?5`, [prefix, BigInt(prefix.length), after ?? null, env.nowMs(), BigInt(limit), ...more]);
    return { status: 200, body: encodeListing(serving, rows.map(r => blob(r[0]) ?? corrupt())) };
}
function purge(db: Db, ranges: Bounds[], now: bigint): bigint | undefined {
    const [filter, more] = inRanges(ranges, 3);
    db.exec(`DELETE FROM ${KV} WHERE key IN (SELECT key FROM ${KV} WHERE expires_at IS NOT NULL AND expires_at <= ?1 AND ${filter} ORDER BY expires_at LIMIT ?2)`, [now, 500n, ...more]);
    const [nextFilter, params] = inRanges(ranges, 1);
    return int(db.query(`SELECT MIN(expires_at) FROM ${KV} WHERE expires_at IS NOT NULL AND ${nextFilter}`, params)[0]?.[0]);
}
export function onAlarmWith(env: Env, config: Config): void {
    if (heldIn(env)) {
        // The hold (ADR 0049, section 9): no step, nothing deleted; the
        // alarm looks again so that the shard resumes once it is lifted.
        const next = drive(env, KvStore, config);
        env.setAlarm(next ?? sat(env.nowMs() + HOLD_RECHECK_MS));
        return;
    }
    let next: bigint | undefined, failure: unknown;
    try {
        next = drive(env, KvStore, config);
    }
    catch (e) {
        if (!(e instanceof Error))
            throw e;
        failure = e;
    }
    const now = env.nowMs(), expiry = purge(env, servingIn(env), now);
    if (expiry !== undefined && (next === undefined || expiry < next))
        next = expiry;
    env.setAlarm(failure ? now + 250n : next);
    if (failure)
        throw failure;
}
const I64_MAX = (1n << 63n) - 1n;
function minBig(a: bigint, b: bigint): bigint { return a < b ? a : b; }
function parseInteger(s: string | undefined): bigint | undefined { if (s === undefined || !/^\+?[0-9]+$/.test(s))
    return; const n = BigInt(s); return n <= (1n << 64n) - 1n ? n : undefined; }
function requestWith(env: Env, dir: Dir, req: ActorRequest, config: Config, allow: (caller: string) => boolean): Reply {
    const caller = header(req.headers, 'x-wasmkeep-caller');
    if (!caller || !allow(caller))
        return textReply(403, 'only other actors may use this shard');
    if (!req.path.startsWith(PREFIX))
        return textReply(404, 'not a shard path');
    try {
        const rest = req.path.slice(PREFIX.length);
        let role;
        try {
            role = parseRole(env.me().name);
        }
        catch {
            return textReply(404, 'not an actor of a map');
        }
        if (role.kind === 'keeper') {
            if (req.method !== 'POST')
                return textReply(405, 'use POST');
            const body = req.bytes(64 * 1024);
            return body ? serveKeeperWith(env, dir, caller, rest, body) ?? textReply(404, 'not a keeper call') : textReply(413, 'body too large');
        }
        wakeIfLost(env);
        if (rest.startsWith('kv/k/')) {
            const key = unhex(rest.slice(5).split('?')[0]);
            if (!key)
                return textReply(400, 'key is not hex');
            const raw = header(req.headers, EXPECT);
            let expect: MapExpect = 'any';
            if (raw !== undefined) {
                if (raw === 'any' || raw === 'absent')
                    expect = raw;
                else {
                    const n = parseInteger(raw);
                    if (n === undefined)
                        return textReply(400, 'bad expect header');
                    expect = { version: n };
                }
            }
            const durable = header(req.headers, DURABLE) !== '0', hint = header(req.headers, HINT_HEADER) === '1';
            if (req.method === 'GET')
                return keyRequestWith(env, key, { kind: 'get' }, hint);
            if (req.method === 'DELETE')
                return keyRequestWith(env, key, { kind: 'delete', expect, durable }, hint);
            if (req.method !== 'PUT')
                return textReply(405, 'use GET, PUT or DELETE');
            const value = req.bytes(16 * 1024 * 1024);
            if (!value)
                return textReply(413, 'value too large');
            // A present TTL must be a u64: a malformed one is refused, not stored without expiry.
            const rawTtl = header(req.headers, TTL), ttlMs = rawTtl === undefined ? undefined : parseInteger(rawTtl);
            if (rawTtl !== undefined && ttlMs === undefined)
                return textReply(400, 'bad ttl header');
            return keyRequestWith(env, key, { kind: 'put', value, options: { expect, durable, ttlMs } }, hint);
        }
        if (rest.startsWith('kv/list') && req.method === 'GET') {
            // The wire query contains only hex and decimal; no URL API needed in QuickJS.
            const params = new Map((rest.split('?')[1] ?? '').split('&').map(s => { const i = s.indexOf('='); return [s.slice(0, i), s.slice(i + 1)]; }));
            const prefix = unhex(params.get('prefix') ?? ''), after = params.has('after') ? unhex(params.get('after')!) : undefined, n = parseInteger(params.get('limit'));
            if (!prefix || (params.has('after') && !after))
                return textReply(400, 'prefix or after is not hex');
            return listRequest(env, prefix, after, n !== undefined && n <= 0xffffffffn ? Number(n) : 1000);
        }
        if (req.method === 'POST') {
            const body = req.bytes(16 * 1024 * 1024 + 64 * 1024);
            if (!body)
                return textReply(413, 'body too large');
            return serveWith(env, KvStore, config, caller, rest, body) ?? textReply(404, 'not a shard path');
        }
        return textReply(404, 'not a shard path');
    }
    catch (e) {
        if (!(e instanceof Error))
            throw e;
        return errorReply(e);
    }
}
export function handleWith(env: Env, dir: Dir, req: ActorRequest, config: Config = defaultConfig, allow: (caller: string) => boolean = () => true): ActorResponse {
    const reply = requestWith(env, dir, req, config, allow);
    const headers: Record<string, string> = { 'content-type': reply.status === 200 ? 'application/octet-stream' : 'text/plain' };
    // A key request this shard served: the version of the range that served
    // it, read in the same event as the check (never on a refusal).
    const caller = header(req.headers, 'x-wasmkeep-caller');
    const key = req.path.startsWith(PREFIX + 'kv/k/') && caller && allow(caller) ? unhex(req.path.slice(PREFIX.length + 5).split('?')[0]) : undefined;
    if (key && !parseRefusal(reply.status, reply.body)) {
        try {
            const v = servedVersionIn(env, point(key));
            if (v !== undefined)
                headers[VERSION_HEADER] = v.toString();
        }
        catch {
            // No version: the answer stands.
        }
    }
    return { ...reply, headers };
}
/** @deprecated As `defineMapped`. */
export interface MappedOptions {
    config?: Partial<Config>;
    allow?: (caller: string) => boolean;
}
/** Deploy the same internal class for <map> (keeper) and <map>.<n> (shards).
 *
 * @deprecated Goes in 0.21: deploy the release's `sharded-kv.wasm` as this class
 * and `directory.wasm` as the directory's, both in one deploy. They keep the map
 * and its rows, and the clients stay as they are. */
export function defineMapped(options: MappedOptions = {}): ActorDefinition {
    const config = { ...defaultConfig, ...options.config };
    return { init: () => initWith(host), alarm: () => onAlarmWith(host, config), fetch: req => handleWith(host, hostDir, req, config, options.allow) };
}
/** @deprecated As `defineMapped`. */
export const mapped = { init: () => initWith(host), onAlarm: () => onAlarmWith(host, defaultConfig), handle: (req: ActorRequest) => handleWith(host, hostDir, req), initWith, onAlarmWith, handleWith, keyRequest, keyRequestWith, listRequest };
function unhex(s: string): Uint8Array | undefined { if (s.length % 2 || /[^0-9a-fA-F]/.test(s))
    return; return Uint8Array.from(s.match(/../g) ?? [], b => parseInt(b, 16)); }
