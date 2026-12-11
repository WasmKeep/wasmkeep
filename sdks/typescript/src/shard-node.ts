/** Database and host seams shared by the live shard and deterministic model. */
import type { Change, Map } from './directory-state';
import { check, contains, corrupt, invalid, Names, parseRole, ShardError, u64s, num, type Bounds, type Config, type Range, type Row, type Reply, type ChangeRow } from './shard-state';
import { Reader } from './wire';
import { initKeeper } from './shard-keeper';
import { ensure, fromPlain, type Pattern } from './schema';
export type Value = null | bigint | string | Uint8Array;
export interface Db {
    exec(sql: string, params?: Value[]): bigint;
    execDurable(sql: string, params?: Value[]): bigint;
    query(sql: string, params?: Value[]): Value[][];
    flush(): void;
}
export interface Me {
    tenant: string;
    class: string;
    name: string;
}
export interface Env extends Db {
    nowMs(): bigint;
    random(): Uint8Array;
    alarm(): bigint | undefined;
    setAlarm(at: bigint | undefined): void;
    me(): Me;
    call(to: string, op: string, body: Uint8Array): Reply;
}
export interface Dir {
    create(address: string, target: string): Map;
    entries(address: string): Map;
    change(address: string, c: Change): Map;
}
export interface Store {
    rowsAfter(db: Db, lo: bigint, hi: bigint | undefined, after: [
        bigint,
        Uint8Array
    ] | undefined, maxRows: number, maxBytes: number): [
        Row[],
        boolean
    ];
    row(db: Db, key: Uint8Array): Row | undefined;
    apply(db: Db, rows: Row[], absent: Uint8Array[]): void;
    deleteRange(db: Db, lo: bigint, hi: bigint | undefined, limit: number): bigint;
    sealData(db: Db): Uint8Array;
    applySeal(db: Db, data: Uint8Array): void;
}
export const int = (v: Value | undefined): bigint | undefined => typeof v === 'bigint' && v >= 0n ? v : undefined;
export const blob = (v: Value | undefined): Uint8Array | undefined => v instanceof Uint8Array ? v : undefined;
export const str = (v: Value | undefined): string | undefined => typeof v === 'string' ? v : undefined;
export const pt = (n: bigint): Uint8Array => u64s(n);
export const optPt = (n?: bigint): Value => n === undefined ? null : pt(n);
export function pointOf(v: Value | undefined): bigint { const b = blob(v); if (!b || b.length !== 8)
    corrupt(); return num(new Reader(b)); }
export const optPoint = (v: Value | undefined): bigint | undefined => v == null ? undefined : pointOf(v);
export function transaction<T>(db: Db, durable: boolean, f: (db: Db) => T): T {
    db.exec('BEGIN');
    try {
        const t = f(db);
        if (durable)
            db.execDurable('COMMIT');
        else
            db.exec('COMMIT');
        return t;
    }
    catch (e) {
        try {
            db.exec('ROLLBACK');
        }
        catch { /* A commit can have landed. */ }
        throw e;
    }
}
export function flush(db: Db): boolean { try {
    db.flush();
    return true;
}
catch (e) {
    if (String(e).includes('still uploading'))
        return false;
    throw e;
} }
export function rangesIn(db: Db): [
    Range[],
    bigint
] {
    const rs = db.query('SELECT lo, hi, state, version, held FROM wasmkeep_shard_ranges ORDER BY lo').map(r => {
        const state = str(r[2]);
        if (!['serving', 'closed', 'incoming', 'aside'].includes(state ?? ''))
            corrupt();
        return { lo: pointOf(r[0]), hi: optPoint(r[1]), state: state as Range['state'], version: int(r[3]) ?? corrupt(), held: (int(r[4]) ?? corrupt()) !== 0n };
    });
    return [rs, int(db.query('SELECT version FROM wasmkeep_shard_meta WHERE id = 1')[0]?.[0]) ?? corrupt()];
}
export function admitIn(db: Db, point: bigint) { const [rs, v] = rangesIn(db); return check(rs, v, point); }
export function servingIn(db: Db): Bounds[] { return rangesIn(db)[0].filter(r => r.state === 'serving' && !r.held).map(r => [r.lo, r.hi]); }
export function deltaNeeded(db: Db, point: bigint): boolean {
    const r = db.query("SELECT lo, hi FROM wasmkeep_shard_change WHERE id = 1 AND role = 'source' AND step = 'copying'")[0];
    return !!r && contains(pointOf(r[0]), optPoint(r[1]), point);
}
export function recordDelta(db: Db, key: Uint8Array): void { db.exec('INSERT OR IGNORE INTO wasmkeep_shard_delta (key) VALUES (?1)', [key]); }
export function coalesce(db: Db): void {
    const rs = rangesIn(db)[0];
    let k = 0;
    while (k + 1 < rs.length) {
        const a = rs[k], b = rs[k + 1];
        if (a.state === 'serving' && b.state === 'serving' && !a.held && !b.held && a.hi === b.lo) {
            a.hi = b.hi;
            a.version = a.version > b.version ? a.version : b.version;
            db.exec('DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1', [pt(b.lo)]);
            db.exec('UPDATE wasmkeep_shard_ranges SET hi = ?1, version = ?2 WHERE lo = ?3', [optPt(a.hi), a.version, pt(a.lo)]);
            rs.splice(k + 1, 1);
        }
        else
            k++;
    }
}
export function releaseHeld(db: Db): boolean {
    if ((int(db.query('SELECT count(*) FROM wasmkeep_shard_ranges WHERE held = 1')[0]?.[0]) ?? 0n) === 0n)
        return true;
    if (!flush(db))
        return false;
    db.exec('UPDATE wasmkeep_shard_ranges SET held = 0 WHERE held = 1');
    return true;
}
export function namesOf(env: Env): [
    Names,
    string
] {
    const me = env.me(), role = parseRole(me.name);
    if (role.kind !== 'shard')
        invalid();
    return [new Names(me.class, role.map), `${me.class}/${me.name}`];
}
export function shardCaller(env: Env, names: Names, caller: string): string | undefined {
    const prefix = env.me().tenant + '/';
    if (!caller.startsWith(prefix))
        return;
    const rest = caller.slice(prefix.length);
    return names.shardNumber(rest) === undefined ? undefined : rest;
}
export function textReply(status: number, s: string): Reply { return { status, body: new TextEncoder().encode(s + '\n') }; }
export function errorReply(e: unknown): Reply { return textReply(e instanceof ShardError ? e.kind === 'invalid' ? 400 : e.kind === 'forbidden' ? 403 : e.kind === 'conflict' ? 409 : 500 : 500, e instanceof Error ? e.message : String(e)); }
export function flushed(db: Db, answer: Reply): Reply { return flush(db) ? answer : textReply(503, 'not durable: still uploading'); }
export function callOrFail(env: Env, target: string, op: string, body: Uint8Array): Reply | undefined { try {
    return env.call(target, op, body);
}
catch (e) {
    if (e instanceof ShardError && e.kind === 'call')
        return;
    throw e;
} }
export const CHANGE_TABLE = `CREATE TABLE IF NOT EXISTS wasmkeep_shard_change (
 id INTEGER PRIMARY KEY CHECK (id = 1), role TEXT NOT NULL, op INTEGER, request BLOB, kind TEXT, entry BLOB, at BLOB, keep TEXT,
 lo BLOB NOT NULL, hi BLOB, peer TEXT, step TEXT NOT NULL, round INTEGER NOT NULL, have INTEGER, cursor BLOB NOT NULL, last_id BLOB NOT NULL,
 sealed INTEGER NOT NULL, walked INTEGER, closed_at INTEGER, fence_after INTEGER NOT NULL, fence_wait INTEGER NOT NULL,
 retry_at INTEGER NOT NULL, backoff INTEGER NOT NULL, version INTEGER, cancel INTEGER NOT NULL, reopenings INTEGER NOT NULL,
 pages INTEGER NOT NULL, started INTEGER NOT NULL, closed_ms INTEGER NOT NULL)`;
const columns = 'role, op, request, kind, entry, at, keep, lo, hi, peer, step, round, have, cursor, last_id, sealed, walked, closed_at, fence_after, fence_wait, retry_at, backoff, version, cancel, reopenings, pages, started, closed_ms';
export function loadChange(db: Db): ChangeRow | undefined {
    const r = db.query(`SELECT ${columns} FROM wasmkeep_shard_change WHERE id = 1`)[0];
    if (!r)
        return;
    const side = str(r[0]), step = str(r[10]);
    if ((side !== 'source' && side !== 'target') || !['asked', 'copying', 'closed', 'sealed', 'committed', 'cleaning', 'finishing', 'cancelling', 'incoming', 'open'].includes(step ?? ''))
        corrupt();
    const n = (i: number) => int(r[i]) ?? corrupt(), kind = str(r[3]);
    const keep = str(r[6]);
    if (kind === 'merge' && keep !== 'left' && keep !== 'right')
        corrupt();
    if (kind !== undefined && kind !== 'split' && kind !== 'merge')
        corrupt();
    return { side, step: step as ChangeRow['step'], op: int(r[1]), request: blob(r[2]) ?? new Uint8Array(),
        kind: kind === 'split' ? { kind, at: pointOf(r[5]) } : kind === 'merge' ? { kind, keep: keep as 'left' | 'right' } : undefined,
        entry: optPoint(r[4]) ?? 0n, lo: pointOf(r[7]), hi: optPoint(r[8]), peer: str(r[9]), round: n(11), have: int(r[12]),
        cursor: blob(r[13]) ?? corrupt(), lastId: blob(r[14]) ?? corrupt(), sealed: n(15), walked: int(r[16]), closedAt: int(r[17]),
        fenceAfter: n(18), fenceWait: n(19), retryAt: n(20), backoff: n(21), version: int(r[22]), cancel: n(23) !== 0n,
        reopenings: n(24), pages: n(25), started: n(26), closedMs: n(27) };
}
export function saveChange(db: Db, r: ChangeRow): void {
    const p: Value[] = [r.side, r.op ?? null, r.request, r.kind?.kind ?? null, pt(r.entry), r.kind?.kind === 'split' ? pt(r.kind.at) : null,
        r.kind?.kind === 'merge' ? r.kind.keep : null, pt(r.lo), optPt(r.hi), r.peer ?? null, r.step, r.round, r.have ?? null,
        r.cursor, r.lastId, r.sealed, r.walked ?? null, r.closedAt ?? null, r.fenceAfter, r.fenceWait, r.retryAt, r.backoff,
        r.version ?? null, r.cancel ? 1n : 0n, r.reopenings, r.pages, r.started, r.closedMs];
    db.exec(`INSERT OR REPLACE INTO wasmkeep_shard_change (id, ${columns}) VALUES (1, ${p.map((_, i) => '?' + (i + 1)).join(', ')})`, p);
}
export function deleteChange(db: Db): void { db.exec('DELETE FROM wasmkeep_shard_change WHERE id = 1'); }
export function meta(db: Db): [
    bigint,
    bigint
] { const r = db.query('SELECT seen, ended FROM wasmkeep_shard_meta WHERE id = 1')[0] ?? corrupt(); return [int(r[0]) ?? corrupt(), int(r[1]) ?? corrupt()]; }
export function setEnded(db: Db, op: bigint): void { db.exec('UPDATE wasmkeep_shard_meta SET ended = max(ended, ?1), seen = max(seen, ?1) WHERE id = 1', [op]); }
export function outcome(db: Db, request: Uint8Array, op: bigint | undefined, result: string, now: bigint): void {
    db.exec('INSERT OR REPLACE INTO wasmkeep_shard_outcome (request, op, result, at) VALUES (?1, ?2, ?3, ?4)', [request, op ?? null, result, now]);
    db.exec('DELETE FROM wasmkeep_shard_outcome WHERE request NOT IN (SELECT request FROM wasmkeep_shard_outcome ORDER BY at DESC LIMIT ?1)', [16n]);
}
export function setRange(db: Db, lo: bigint, state: Range['state'], held: boolean): void {
    if (db.exec('UPDATE wasmkeep_shard_ranges SET state = ?1, held = ?2 WHERE lo = ?3', [state, held ? 1n : 0n, pt(lo)]) !== 1n)
        corrupt();
}
/** A shard's tables, in the form `wasmkeep_schema` names. */
export const PATTERN: Pattern = {
    name: 'shard',
    version: 1,
    tables: [
        {
            name: 'wasmkeep_shard_ranges',
            ddl: 'CREATE TABLE IF NOT EXISTS wasmkeep_shard_ranges (lo BLOB PRIMARY KEY CHECK (length(lo) = 8), hi BLOB CHECK (hi IS NULL OR length(hi) = 8), state TEXT NOT NULL, version INTEGER NOT NULL, held INTEGER NOT NULL DEFAULT 0)',
            columns: [['lo', 'BLOB'], ['hi', 'BLOB'], ['state', 'TEXT'], ['version', 'INTEGER'], ['held', 'INTEGER']],
        },
        {
            name: 'wasmkeep_shard_change',
            ddl: CHANGE_TABLE,
            columns: [
                ['id', 'INTEGER'], ['role', 'TEXT'], ['op', 'INTEGER'], ['request', 'BLOB'], ['kind', 'TEXT'], ['entry', 'BLOB'], ['at', 'BLOB'], ['keep', 'TEXT'],
                ['lo', 'BLOB'], ['hi', 'BLOB'], ['peer', 'TEXT'], ['step', 'TEXT'], ['round', 'INTEGER'], ['have', 'INTEGER'], ['cursor', 'BLOB'], ['last_id', 'BLOB'],
                ['sealed', 'INTEGER'], ['walked', 'INTEGER'], ['closed_at', 'INTEGER'], ['fence_after', 'INTEGER'], ['fence_wait', 'INTEGER'],
                ['retry_at', 'INTEGER'], ['backoff', 'INTEGER'], ['version', 'INTEGER'], ['cancel', 'INTEGER'], ['reopenings', 'INTEGER'], ['pages', 'INTEGER'],
                ['started', 'INTEGER'], ['closed_ms', 'INTEGER'],
            ],
        },
        {
            name: 'wasmkeep_shard_delta',
            ddl: 'CREATE TABLE IF NOT EXISTS wasmkeep_shard_delta (key BLOB PRIMARY KEY)',
            columns: [['key', 'BLOB']],
        },
        {
            name: 'wasmkeep_shard_meta',
            ddl: 'CREATE TABLE IF NOT EXISTS wasmkeep_shard_meta (id INTEGER PRIMARY KEY CHECK (id = 1), born INTEGER NOT NULL, version INTEGER NOT NULL, seen INTEGER NOT NULL DEFAULT 0, ended INTEGER NOT NULL DEFAULT 0, asks INTEGER NOT NULL DEFAULT 0)',
            columns: [['id', 'INTEGER'], ['born', 'INTEGER'], ['version', 'INTEGER'], ['seen', 'INTEGER'], ['ended', 'INTEGER'], ['asks', 'INTEGER']],
        },
        {
            name: 'wasmkeep_shard_outcome',
            ddl: 'CREATE TABLE IF NOT EXISTS wasmkeep_shard_outcome (request BLOB PRIMARY KEY, op INTEGER, result TEXT NOT NULL, at INTEGER NOT NULL)',
            columns: [['request', 'BLOB'], ['op', 'INTEGER'], ['result', 'TEXT'], ['at', 'INTEGER']],
        },
    ],
};
/** Creates the tables, then writes the shard's first state if it has
 * none. Throws when the tables are in a form this SDK does not read
 * (`wasmkeep_schema`). */
export function initWith(env: Env): void {
    ensure(fromPlain(env), PATTERN);
    for (const t of PATTERN.tables)
        env.exec(t.ddl);
    const role = parseRole(env.me().name);
    if (role.kind === 'keeper')
        initKeeper(env);
    const now = env.nowMs();
    transaction(env, false, db => {
        const first = role.kind === 'shard' && role.number === 0n;
        if (db.exec('INSERT OR IGNORE INTO wasmkeep_shard_meta (id, born, version) VALUES (1, ?1, ?2)', [now, first ? 1n : 0n]) === 1n && first)
            db.exec("INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, NULL, 'serving', 1)", [pt(0n)]);
    });
}
export function wakeIfLost(env: Env): void { if (env.alarm() === undefined && loadChange(env)?.side === 'source')
    env.setAlarm(env.nowMs()); }
