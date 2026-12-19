/** Database and host seams shared by the live shard and deterministic model. */
import type { Change, Map } from './directory-state';
import { check, contains, corrupt, invalid, Names, parseRole, refusal, ShardError, u64s, num, type Answer, type Bounds, type Config, type Range, type Row, type Reply, type ChangeRow } from './shard-state';
import { Reader } from './wire';
import { initKeeper } from './shard-keeper';
import { ensure, fromPlain } from './schema';
import { SHARD, CHANGE_TABLE } from './forms';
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
    /** The class's configuration value `name` (`env.get`), read for the
     * hold (`HOLD_VAR`). The live `host` reads the host's; an `Env`
     * without it is never held. */
    var?(name: string): string | undefined;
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
    /** Deletes up to `limit` rows of `[lo, hi)`; returns how many. A
     * target's reset (section 9's guard) calls it inside a transaction
     * that also saves the emptied copy's new round: a custom store must
     * not open (or commit) a transaction of its own here. */
    deleteRange(db: Db, lo: bigint, hi: bigint | undefined, limit: number): bigint;
    sealData(db: Db): Uint8Array;
    applySeal(db: Db, data: Uint8Array): void;
    /** The rows of `[lo, hi)` and their bytes, for `status` and `check`;
     * `undefined` (or no method) if the store does not count them. */
    size?(db: Db, lo: bigint, hi: bigint | undefined): [
        bigint,
        bigint
    ] | undefined;
}
/** The configuration value that holds maps after a restore (ADR 0049,
 * section 9): map names separated by commas or spaces, or `*` for every
 * map of the class. While it names a shard's map, the shard answers
 * `heldAnswer()` to requests for keys, to listings and to `start` and
 * `cancel`, and its alarm takes no step of a change and deletes nothing;
 * `status`, `inspect` (what `check` reads) and the calls of a change
 * between shards are served. Set it in the deployed configuration of the
 * shard class, so that every node holds the map. */
export const HOLD_VAR = 'WASMKEEP_SHARD_HOLD';
/** How often a held shard's alarm looks again, so that a change resumes
 * soon after the hold is lifted. */
export const HOLD_RECHECK_MS = 10000n;
/** Whether `value` (the hold's configuration value) names `map`. */
export function holdNames(value: string, map: string): boolean {
    return value.split(/[,\s]/).some(m => m === '*' || m === map);
}
/** Whether this shard's map is held: `HOLD_VAR` names it. A keeper is
 * never held. */
export function heldIn(env: Env): boolean {
    let role;
    try {
        role = parseRole(env.me().name);
    }
    catch {
        return false;
    }
    if (role.kind !== 'shard')
        return false;
    const v = env.var?.(HOLD_VAR);
    return v !== undefined && v !== null && holdNames(v, role.map);
}
/** The answer of a held shard: `503`, with a text body starting `held`.
 * It is not a shard's tagged refusal, so a client of any version reports
 * it as refused and never waits it out. */
export function heldAnswer(): Reply { return textReply(503, 'held: the map is held for a check after a restore'); }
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
/** The map version of the range that serves `point` now (sent as
 * `VERSION_HEADER`), or `undefined` when this shard does not serve it (a
 * refusal, or the hold). */
export function servedVersionIn(env: Env, point: bigint): bigint | undefined {
    if (heldIn(env))
        return undefined;
    const [rs, v] = rangesIn(env);
    return check(rs, v, point).kind === 'serve' ? rs.find(r => r.lo <= point && (r.hi === undefined || point < r.hi))?.version : undefined;
}
/** The refusal for an answer, for a request that asked for the hint
 * (`HINT_HEADER`) or not: a `409 moved` then names the shard the range went
 * to when this shard's own rows know it (its change as the source, past the
 * directory's change). */
export function refuseIn(db: Db, a: Answer, point: bigint, hint: boolean): Reply | undefined {
    return refusal(a, a.kind === 'moved' && hint ? movedTo(db, point) : undefined);
}
function movedTo(db: Db, point: bigint): string | undefined {
    const r = db.query("SELECT lo, hi, peer FROM wasmkeep_shard_change WHERE id = 1 AND role = 'source' AND peer IS NOT NULL AND step IN ('committed', 'cleaning', 'finishing')")[0];
    return r && contains(pointOf(r[0]), optPoint(r[1]), point) ? str(r[2]) : undefined;
}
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
export { CHANGE_TABLE };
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
    if (kind !== undefined && kind !== 'split' && kind !== 'merge' && kind !== 'move')
        corrupt();
    return { side, step: step as ChangeRow['step'], op: int(r[1]), request: blob(r[2]) ?? new Uint8Array(),
        kind: kind === 'split' ? { kind, at: pointOf(r[5]) } : kind === 'merge' ? { kind, keep: keep as 'left' | 'right' } : kind === 'move' ? { kind } : undefined,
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
/** Creates the tables, then writes the shard's first state if it has
 * none. Throws when the tables are in a form this SDK does not read
 * (`wasmkeep_schema`). */
export function initWith(env: Env): void {
    ensure(fromPlain(env), SHARD);
    for (const t of SHARD.tables)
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
