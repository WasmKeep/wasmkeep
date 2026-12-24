/** The keeper owns the directory map and serializes changes. */
import { Reader, Writer, toBytes } from './wire';
import { DirectoryError, MAX_ENTRIES, type Change, type Map } from './directory-state';
import { Names, ShardError, checkShape, corrupt, invalid, decodeAsk, encodeAsk, encodeKeeperStatus, end, eq, num, bytes, text, one, u64s, parseRole, type Ask, type Reply, type Granted } from './shard-state';
import { int, str, blob, transaction, flushed, textReply, errorReply, HOLD_VAR, holdNames, type Db, type Env, type Dir, type Value } from './shard-node';
import { ensure, fromPlain } from './schema';
import { SHARD_KEEPER } from './forms';
export function initKeeper(db: Db): void {
    ensure(fromPlain(db), SHARD_KEEPER);
    for (const t of SHARD_KEEPER.tables)
        db.exec(t.ddl);
}
interface Keeper {
    directory: string;
    nextShard: bigint;
    nextOp: bigint;
    current?: bigint;
    lastEnded: bigint;
}
function load(db: Db): Keeper | undefined {
    const r = db.query('SELECT directory, next_shard, next_op, current, last_ended FROM wasmkeep_shard_keeper WHERE id = 1')[0];
    return r && { directory: str(r[0]) ?? corrupt(), nextShard: int(r[1]) ?? corrupt(), nextOp: int(r[2]) ?? corrupt(), current: int(r[3]), lastEnded: int(r[4]) ?? corrupt() };
}
function save(db: Db, k: Keeper): void { db.exec('INSERT OR REPLACE INTO wasmkeep_shard_keeper (id, directory, next_shard, next_op, current, last_ended) VALUES (1, ?1, ?2, ?3, ?4, ?5)', [k.directory, k.nextShard, k.nextOp, k.current ?? null, k.lastEnded]); }
interface Grant {
    seq: bigint;
    caller: string;
    args: Uint8Array;
    status: number;
    answer: Uint8Array;
    op?: bigint;
    state: string;
    change?: Change;
    version?: bigint;
    target?: string;
}
function grantWhere(db: Db, filter: string, params: Value[]): Grant | undefined {
    const r = db.query(`SELECT seq, caller, args, status, answer, op, state, change, version, target FROM wasmkeep_shard_grants WHERE ${filter}`, params)[0];
    if (!r)
        return;
    const b = blob(r[7]);
    return { seq: int(r[0]) ?? corrupt(), caller: str(r[1]) ?? corrupt(), args: blob(r[2]) ?? corrupt(), status: Number(int(r[3]) ?? corrupt()), answer: blob(r[4]) ?? corrupt(), op: int(r[5]), state: str(r[6]) ?? corrupt(), change: b && decodeChange(b), version: int(r[8]), target: str(r[9]) };
}
function encodeChange(c: Change): Uint8Array {
    return new Writer().u64(c.kind === 'split' ? 0 : 1).u64(c.lo).u64(c.kind === 'split' ? c.at : c.keep === 'right' ? 1 : 0)
        .bytes(toBytes(c.kind === 'split' ? c.target : '')).u64(c.expect).bytes(toBytes(c.op)).finish();
}
function decodeChange(b: Uint8Array): Change {
    const r = new Reader(b), kind = num(r), lo = num(r), x = num(r), target = text(r), expect = num(r), op = text(r);
    return kind === 0n ? { kind: 'split', lo, at: x, target, expect, op, meta: new Uint8Array() } : { kind: 'merge', lo, keep: x === 1n ? 'right' : 'left', expect, op };
}
/** `setup`'s request: the shard count and the directory's class, then, from a
 * caller of 0.19, whether the map has lived, as the first shard says (any other
 * word is no answer). This keeper does not ask for it. */
export function decodeKeeperSetup(body: Uint8Array): [bigint, string, boolean | undefined] {
    const r = new Reader(body), n = num(r), cls = text(r), lived = r.u64();
    end(r);
    return [n, cls, lived === 0n ? false : lived === 1n ? true : undefined];
}
function setup(env: Env, dir: Dir, names: Names, body: Uint8Array): Reply {
    const [n, cls] = decodeKeeperSetup(body);
    checkShape(n);
    names = names.withDirectoryClass(cls);
    names.validate();
    const k = load(env);
    if (k && k.directory !== names.directory())
        throw new ShardError('invalid', `the map is published in ${k.directory}`);
    let map: Map;
    try {
        map = dir.create(names.directory(), names.shard(0));
    }
    catch (e) {
        if (e instanceof DirectoryError && e.status === 409)
            throw new ShardError('conflict', 'conflict: the map belongs to another actor');
        throw e;
    }
    if (!load(env))
        save(env, { directory: names.directory(), nextShard: 1n, nextOp: 1n, lastEnded: 0n });
    return flushed(env, { status: 200, body: u64s(BigInt(map.entries.length)) });
}
/** Whether the hold names the keeper's map: a repair's calls and a move are
 * served only then. */
function keeperHeld(env: Env, map: string): boolean {
    const v = env.var?.(HOLD_VAR);
    return v !== undefined && v !== null && holdNames(v, map);
}
const REPAIR_REFUSED = 'refused: repair runs only while the map is held';
/** A repair's first step (ADR 0049, section 9): the counters raised past
 * every `op` the shards have seen and every shard number the bucket holds,
 * so that a keeper put back by a restore never issues one twice. */
function raise(env: Env, body: Uint8Array): Reply {
    const r = new Reader(body), op = num(r), shard = num(r);
    end(r);
    const k = load(env);
    if (!k)
        return textReply(409, 'refused: the map is not set up');
    if (k.nextOp < op + 1n)
        k.nextOp = op + 1n;
    if (k.nextShard < shard)
        k.nextShard = shard;
    save(env, k);
    return flushed(env, textReply(200, 'raised'));
}
/** A repair's step: ends the grant whose source has no change (the source
 * was put back before it), as its `end` would. */
function abandon(env: Env, body: Uint8Array): Reply {
    const op = one(body)[0], k = load(env);
    if (!k)
        return textReply(409, 'refused: the map is not set up');
    const g = k.current === undefined ? undefined : grantWhere(env, 'seq = ?1', [k.current]);
    if (g && g.op === op) {
        const now = env.nowMs();
        k.current = undefined;
        if (op > k.lastEnded)
            k.lastEnded = op;
        transaction(env, false, db => { db.exec("UPDATE wasmkeep_shard_grants SET state = 'ended', ended = ?1 WHERE seq = ?2", [now, g.seq]); save(db, k); });
        return flushed(env, textReply(200, 'ended'));
    }
    return op > 0n && op < k.nextOp ? flushed(env, textReply(200, 'ended')) : textReply(409, 'stale: the keeper never issued that op');
}
/** Whether `map` holds `change`: a split's new entry; a merge's entry gone
 * and its range given to the change's `target` (#686). */
export function holds(map: Map, c: Change, target: string): boolean {
    if (c.kind === 'split')
        return map.entries.some(e => e.lo === c.at && e.target === c.target);
    const at = map.entries.find(e => e.lo <= c.lo && (e.hi === undefined || c.lo < e.hi));
    return !map.entries.some(e => e.lo === c.lo) && at?.target === target;
}
/** The caller gives the source entry to its neighbour on keep's side. A
 * repair's move changes no entry: the range lies in one entry, which names
 * another shard of the map. */
export function plan(names: Names, map: Map, caller: string, ask: Ask, nextShard: bigint): [
    Change | undefined,
    string,
    bigint
] {
    const refuse = (s: string): never => { throw new ShardError('refused', s); };
    if (ask.kind.kind === 'move') {
        const e = map.entries.find(e => e.lo <= ask.lo && (e.hi === undefined || (ask.hi !== undefined && ask.hi <= e.hi))) ?? refuse('the map has no entry holding that range');
        if (e.target === caller || names.shardNumber(e.target) === undefined)
            refuse('the map does not give that range to another shard');
        return [undefined, e.target, nextShard];
    }
    const i = map.entries.findIndex(e => e.lo === ask.lo && e.hi === ask.hi);
    if (i < 0)
        refuse('the map has no such entry');
    if (ask.kind.kind === 'split') {
        if (map.entries[i].target !== caller)
            refuse("the entry is not the caller's");
        if (map.entries.length >= MAX_ENTRIES)
            refuse('the map is full');
        const highest = map.entries.reduce((n, e) => { const x = names.shardNumber(e.target) ?? 0n; return x > n ? x : n; }, 0n);
        const n = nextShard > highest + 1n ? nextShard : highest + 1n, target = names.shard(n);
        return [{ kind: 'split', lo: ask.lo, at: ask.kind.at, target, meta: new Uint8Array(), expect: map.version, op: '' }, target, n + 1n];
    }
    const keep = ask.kind.keep, other = keep === 'left' ? i - 1 : i + 1;
    if (other < 0 || other >= map.entries.length)
        refuse('the entry has no neighbour on that side');
    if (map.entries[i].target !== caller)
        refuse("the entry is not the caller's");
    const target = map.entries[other].target;
    if (target === caller)
        refuse("both entries are the caller's");
    return [{ kind: 'merge', lo: map.entries[keep === 'left' ? i : other].lo, keep, expect: map.version, op: '' }, target, nextShard];
}
function begin(env: Env, dir: Dir, names: Names, caller: string, body: Uint8Array): Reply {
    const r = new Reader(body), requestBytes = bytes(r);
    if (requestBytes.length !== 8)
        invalid();
    // The arguments a repeated request must match are the ask's own bytes: a
    // later version's fields after it are ignored here too.
    const request = num(new Reader(requestBytes)), ask = decodeAsk(r), args = encodeAsk(ask).finish();
    end(r);
    if (names.shardNumber(caller) === undefined)
        throw new ShardError('forbidden');
    const g = grantWhere(env, 'caller = ?1 AND request = ?2', [caller, request]);
    if (g)
        return eq(g.args, args) ? flushed(env, { status: g.status, body: g.answer }) : textReply(409, 'conflict: that request was made with other arguments');
    const last = int(env.query('SELECT last FROM wasmkeep_shard_callers WHERE caller = ?1', [caller])[0]?.[0]);
    if (last !== undefined && request <= last)
        return textReply(409, 'stale: an older request of this shard');
    const k = load(env);
    if (!k)
        return textReply(409, 'refused: the map is not set up');
    const now = env.nowMs();
    const record = (db: Db, answer: Reply, op: bigint | undefined, state: string, change?: Change, target?: string): bigint => {
        db.exec('INSERT INTO wasmkeep_shard_grants (request, caller, args, status, answer, op, state, change, target, begun) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)', [request, caller, args, BigInt(answer.status), answer.body, op ?? null, state, change ? encodeChange(change) : null, target ?? null, now]);
        db.exec('INSERT OR REPLACE INTO wasmkeep_shard_callers (caller, last) VALUES (?1, ?2)', [caller, request]);
        const seq = int(db.query('SELECT seq FROM wasmkeep_shard_grants WHERE caller = ?1 AND request = ?2', [caller, request])[0]?.[0]) ?? corrupt();
        db.exec('DELETE FROM wasmkeep_shard_grants WHERE seq NOT IN (SELECT seq FROM wasmkeep_shard_grants ORDER BY seq DESC LIMIT ?1) AND seq IS NOT ?2 AND seq IS NOT ?3 AND NOT EXISTS (SELECT 1 FROM wasmkeep_shard_callers c WHERE c.caller = wasmkeep_shard_grants.caller AND c.last = wasmkeep_shard_grants.request)', [256n, k.current ?? null, seq]);
        save(db, k);
        return seq;
    };
    if (k.current !== undefined) {
        const op = grantWhere(env, 'seq = ?1', [k.current])?.op;
        const answer = textReply(409, op === undefined ? 'busy' : `busy: op ${op} is in progress`);
        transaction(env, false, db => record(db, answer, undefined, 'refused'));
        return flushed(env, answer);
    }
    // A move is granted only while the map is held: it is a repair's.
    if (ask.kind.kind === 'move' && !keeperHeld(env, names.map)) {
        const answer = textReply(409, 'refused: a move is granted only while the map is held');
        transaction(env, false, db => record(db, answer, undefined, 'refused'));
        return flushed(env, answer);
    }
    let map: Map;
    try {
        map = dir.entries(k.directory);
    }
    catch (e) {
        if (!(e instanceof Error))
            throw e;
        return textReply(503, `the directory did not answer: ${e}`);
    }
    let c: Change | undefined, target: string, next: bigint;
    try {
        [c, target, next] = plan(names, map, caller, ask, k.nextShard);
    }
    catch (e) {
        if (!(e instanceof ShardError && e.kind === 'refused'))
            throw e;
        const answer = textReply(409, `refused: ${e.message}`);
        transaction(env, false, db => record(db, answer, undefined, 'refused'));
        return flushed(env, answer);
    }
    const op = k.nextOp++;
    k.nextShard = next;
    if (c)
        c.op = op.toString();
    const answer = { status: 200, body: new Writer().u64(op).bytes(toBytes(target)).u64(map.version).finish() };
    transaction(env, false, db => { k.current = record(db, answer, op, 'granted', c, target); save(db, k); });
    return flushed(env, answer);
}
function commit(env: Env, dir: Dir, caller: string, body: Uint8Array): Reply {
    const op = one(body)[0], g = grantWhere(env, 'op = ?1', [op]);
    if (!g)
        return textReply(409, 'stale: no such change');
    if (g.caller !== caller)
        return textReply(409, "stale: not the change's source");
    if (g.state === 'committed')
        return flushed(env, { status: 200, body: u64s(g.version ?? corrupt()) });
    if (g.state === 'failed')
        return flushed(env, textReply(409, 'failed'));
    if (g.state !== 'granted')
        return textReply(409, 'stale: the change has ended');
    const k = load(env) ?? corrupt();
    if (k.current !== g.seq)
        return textReply(409, 'stale: not the change in progress');
    let state: string, version: bigint | undefined, answer: Reply;
    try {
        const change = g.change ?? corrupt(), m = dir.change(k.directory, change);
        // The map the directory answers must hold the change: a directory put
        // back by a restore can remember this `op` from a change a keeper put
        // back issued before.
        if (holds(m, change, g.target ?? '')) {
            state = 'committed';
            version = m.version;
            answer = { status: 200, body: u64s(version) };
        }
        else {
            state = 'failed';
            answer = textReply(409, 'failed');
        }
    }
    catch (e) {
        if (e instanceof DirectoryError && e.status === 409) {
            state = 'failed';
            answer = textReply(409, 'failed');
        }
        else {
            if (!(e instanceof Error))
                throw e;
            return textReply(503, `the directory did not answer: ${e}`);
        }
    }
    env.exec('UPDATE wasmkeep_shard_grants SET state = ?1, version = ?2 WHERE seq = ?3', [state, version ?? null, g.seq]);
    return flushed(env, answer);
}
function endGrant(env: Env, caller: string, body: Uint8Array): Reply {
    const op = one(body)[0], k = load(env);
    if (!k)
        return textReply(409, 'stale: no such change');
    const g = k.current === undefined ? undefined : grantWhere(env, 'seq = ?1', [k.current]);
    if (g?.op === op) {
        if (g.caller !== caller)
            return textReply(409, "stale: not the change's source");
        const now = env.nowMs();
        k.current = undefined;
        if (op > k.lastEnded)
            k.lastEnded = op;
        transaction(env, false, db => { db.exec("UPDATE wasmkeep_shard_grants SET state = 'ended', ended = ?1 WHERE seq = ?2", [now, g.seq]); save(db, k); });
        return flushed(env, textReply(200, 'ended'));
    }
    return op > 0n && op < k.nextOp ? flushed(env, textReply(200, 'ended')) : textReply(409, 'stale: the keeper never issued that op');
}
function status(env: Env): Reply {
    const k = load(env);
    let current: Granted | undefined;
    const changes = env.query('SELECT op, caller, target, state, begun, ended, seq FROM wasmkeep_shard_grants WHERE op IS NOT NULL ORDER BY op DESC LIMIT ?1', [64n]).map(r => {
        const g = { op: int(r[0]) ?? corrupt(), source: str(r[1]) ?? '', target: str(r[2]) ?? '', state: str(r[3]) ?? '', begun: int(r[4]) ?? 0n, ended: int(r[5]) };
        if (k?.current !== undefined && k.current === int(r[6]))
            current = g;
        return g;
    });
    return { status: 200, body: encodeKeeperStatus({ current, lastEnded: k?.lastEnded ?? 0n, changes }) };
}
export function serveKeeperWith(env: Env, dir: Dir, caller: string, op: string, body: Uint8Array): Reply | undefined {
    const me = env.me(), role = parseRole(me.name);
    if (role.kind !== 'keeper')
        return;
    const names = new Names(me.class, role.map), prefix = me.tenant + '/', local = caller.startsWith(prefix) ? caller.slice(prefix.length) : '';
    try {
        switch (op) {
            case 'setup': return setup(env, dir, names, body);
            case 'begin': return begin(env, dir, names, local, body);
            case 'commit': return commit(env, dir, local, body);
            case 'end': return endGrant(env, local, body);
            case 'status': return status(env);
            case 'raise': return keeperHeld(env, role.map) ? raise(env, body) : textReply(409, REPAIR_REFUSED);
            case 'abandon': return keeperHeld(env, role.map) ? abandon(env, body) : textReply(409, REPAIR_REFUSED);
        }
    }
    catch (e) {
        if (!(e instanceof Error))
            throw e;
        return errorReply(e);
    }
}
