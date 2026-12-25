/** Source-driven split/merge protocol. Calls leave the source only in drive(). */
import { Reader, Writer } from './wire';
import { point } from './directory-state';
import { WALKED, PAGE_ROWS, U64_MAX, ShardError, askMoving, corrupt, invalid, eq, sat, contains, nextAction, pageGap, retry, newChange, decodeAsk, encodeAsk, decodePage, encodePage, decodeProgress, encodeProgress, encodeShardStatus, pageDecision, olderRound, parseCursor, walkCursor, num, bytes, text, putHi, getHi, end, one, u64s, type ChangeRow, type Config, type Page, type Progress, type PageDecision, type Reply, type Row } from './shard-state';
import { inspect } from './shard-restore';
import { serveRepair } from './shard-repair';
import { transaction, flush, heldIn, heldAnswer, HOLD_RECHECK_MS, releaseHeld, coalesce, loadChange, saveChange, deleteChange, meta, setEnded, outcome, setRange, namesOf, shardCaller, rangesIn, pt, optPt, int, blob, str, textReply, errorReply, callOrFail, type Db, type Env, type Store } from './shard-node';
type Next = 'continue' | 'yield' | bigint;
const succeeded = (r: ChangeRow) => { r.retryAt = 0n; r.backoff = 0n; };
function failed(env: Env, r: ChangeRow, now: bigint): bigint { [r.retryAt, r.backoff] = retry(r, now); r.have = undefined; saveChange(env, r); return r.retryAt; }
const peer = (r: ChangeRow): string => r.peer ?? corrupt();
const opOf = (r: ChangeRow): bigint => r.op ?? corrupt();
const keeper = (e: Env): string => namesOf(e)[0].keeper();
/** After a page: in `copying` the next one waits for `pageGap`, so that the
 * source serves the ranges it keeps in between, unless `paced` is false (a
 * `delta` that did not fit one page catches up at once). The closed window
 * never waits, nor does a held shard (a repair's move), which serves no
 * key. Only the time of the next step changes, never which step it is. */
function pace(env: Env, r: ChangeRow, now: bigint, paced: boolean): Next {
    if (!paced || r.step !== 'copying' || heldIn(env))
        return 'yield';
    r.retryAt = pageGap(now, env.nowMs());
    return r.retryAt;
}
export function drive(env: Env, store: Store, config: Config): bigint | undefined {
    const now = env.nowMs();
    // The hold (ADR 0049, section 9): no step of a change, nothing released.
    // A move (a repair's) goes on: it is the repair.
    if (heldIn(env)) {
        const held = loadChange(env);
        if (held?.kind?.kind !== 'move')
            return held ? sat(now + HOLD_RECHECK_MS) : undefined;
    }
    if (!releaseHeld(env))
        return now + 50n;
    for (let i = 0; i < 32; i++) {
        const r = loadChange(env);
        if (!r || r.side !== 'source')
            return;
        let page: DeltaPage | undefined;
        if (r.step === 'copying' && r.have !== undefined && eq(r.cursor, WALKED))
            page = deltaPage(env, store, config);
        const a = nextAction(r, now, config, page?.all ?? false, !!page && !page.rows.length && !page.absent.length);
        if (typeof a === 'object')
            return a.wait === U64_MAX ? undefined : a.wait;
        let next: Next;
        switch (a) {
            case 'begin':
                next = begin(env, r, now);
                break;
            case 'progress':
                next = progress(env, r, now);
                break;
            case 'walk':
                next = walk(env, store, config, r, now);
                break;
            case 'delta':
                next = sendDelta(env, r, page!, 0n, new Uint8Array(), now);
                break;
            case 'fence':
                next = fence(env, r, now);
                break;
            case 'last':
                next = last(env, store, config, r, now);
                break;
            case 'reopen':
                next = reopen(env, r, now);
                break;
            case 'commit':
                next = commit(env, r, now);
                break;
            case 'open':
                next = open(env, r, now);
                break;
            case 'clean':
                next = clean(env, store, config, r, now);
                break;
            case 'finish':
                next = finish(env, r, now);
                break;
            case 'cancel':
                cancelNow(env, r, now);
                next = 'continue';
                break;
            case 'drop':
                next = dropTarget(env, r, now);
                break;
        }
        if (next === 'yield')
            return now;
        if (typeof next === 'bigint')
            return next;
    }
    return now;
}
function begin(env: Env, r: ChangeRow, now: bigint): Next {
    if (!flush(env))
        return now + 50n;
    const kind = r.kind ?? corrupt(), body = encodeAsk({ lo: r.entry, hi: r.hi, kind }, new Writer().bytes(r.request)).finish();
    const answer = callOrFail(env, keeper(env), 'begin', body);
    if (answer?.status === 200) {
        const rd = new Reader(answer.body), op = num(rd), target = text(rd), expect = num(rd);
        end(rd);
        r.op = op;
        r.peer = target;
        // A move: the map already names the target, its version is the activation's.
        if (kind.kind === 'move')
            r.version = expect;
        r.started = now;
        succeeded(r);
        transaction(env, false, db => {
            if (r.cancel)
                r.step = 'cancelling';
            else {
                if (kind.kind === 'split') {
                    if (db.exec("UPDATE wasmkeep_shard_ranges SET hi = ?1 WHERE lo = ?2 AND state = 'serving' AND held = 0 AND hi IS ?3", [pt(kind.at), pt(r.entry), optPt(r.hi)]) !== 1n)
                        corrupt();
                    db.exec("INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) SELECT ?1, ?2, 'serving', version FROM wasmkeep_shard_ranges WHERE lo = ?3", [pt(kind.at), optPt(r.hi), pt(r.entry)]);
                }
                if (kind.kind === 'move')
                    cutOut(db, r.lo, r.hi);
                r.step = 'copying';
                r.have = undefined;
                // The mark of a copy that sent nothing yet: a target that
                // holds a page of this round then holds a page of a history
                // a restore took back (#686).
                r.lastId = sentMark(0n, new Uint8Array());
            }
            saveChange(db, r);
        });
        return 'continue';
    }
    if (answer?.status === 409) {
        transaction(env, false, db => { deleteChange(db); outcome(db, r.request, undefined, `refused: ${new TextDecoder().decode(answer.body).trim()}`, now); });
        flush(env);
        return 'continue';
    }
    return failed(env, r, now);
}
/** Section 9's guard: the source removed `delta` keys for `pages` pages the
 * target answered, so a target that answers a lower `have` was put back
 * behind the copy (a restore), and the copy starts again from an empty
 * target. A target that took a page of a round past this source's (#686)
 * holds a copy from a history the restore took back, the source's own put
 * back to an older round: it is emptied too, and the source moves past
 * that round.
 *
 * So is a target that holds a page this source never sent: the source
 * records, before each attempt at a page, its `seq` and its id, and a target
 * past that `seq`, or at it with another page's id, took a page from the
 * history the restore took back (in this round or another, or another
 * attempt at the same `seq` that carried later writes). A source that went
 * on from that target's cursor would leave rows of that history in its
 * copy, never sent again. */
export function behind(r: ChangeRow, p: Progress): boolean { return p.have < r.pages || erased(r, p); }
/** Whether the target's copy holds pages of a history this source does not
 * have (#686): a round past its own, a page past the last it tried, or at it
 * but another attempt's. */
function erased(r: ChangeRow, p: Progress): boolean {
    const sent = sentOf(r);
    return (p.round !== undefined && p.round > r.round) || (sent !== undefined && (p.have > sent.seq || (p.have === sent.seq && !eq(p.lastId, sent.id))));
}
/** The mark's tag: a source's `lastId` holds no other value that starts with
 * it (a source before 0.17 kept a target's page id there, 16 random bytes). */
const SENT = new TextEncoder().encode('wk-sent:');
/** The source's mark: the `seq` and id of its last attempt at a page, kept in
 * its row's `lastId` (which a source uses for nothing else), in the bucket
 * before the page leaves, since the source flushes before every page.
 * A grant sets the mark of no page (`seq` 0), so a row of this version
 * always holds one. undefined: a row granted by a source before 0.17, which
 * compares rounds alone, as that version did, until its next page sets the
 * mark. */
function sentOf(r: ChangeRow): { seq: bigint; id: Uint8Array } | undefined {
    const b = r.lastId, n = SENT.length;
    if (b.length < n + 8 || !eq(b.subarray(0, n), SENT))
        return undefined;
    return { seq: new DataView(b.buffer, b.byteOffset + n, 8).getBigUint64(0), id: b.subarray(n + 8) };
}
const sentMark = (seq: bigint, id: Uint8Array): Uint8Array => { const b = new Uint8Array(SENT.length + 8 + id.length); b.set(SENT); b.set(u64s(seq), SENT.length); b.set(id, SENT.length + 8); return b; };
/** Empties the target's range (`reset`, a page of rows per call), then
 * starts the copy again from the start. A source past the seal stays closed
 * and sends the copy and the seal again, never reopening.
 *
 * The new copy is a new round, past both the source's and the target's
 * (`theirs`, if the target named one): the target then refuses every page of
 * an older round, a late page of the copy it was emptied of included, which
 * would otherwise apply to the empty range in place of the new copy's first
 * page, and a page of a history the restore took back (#686). That is not a
 * reopening, and does not count toward the reopen limit. */
function resetTarget(env: Env, r: ChangeRow, now: bigint, theirs?: bigint): Next {
    // The new round goes with `reset`, and the target keeps it as it empties
    // the range: a late page of the copy it held is refused from then on.
    const other = theirs ?? 0n, round = sat((r.round > other ? r.round : other) + 1n);
    const a = callOrFail(env, peer(r), 'reset', u64s(opOf(r), round));
    if (a?.status !== 200)
        return failed(env, r, now);
    if (!eq(a.body, u64s(1n)))
        return 'yield';
    r.have = 0n;
    r.cursor = new Uint8Array();
    // A new copy: nothing of it sent yet.
    r.lastId = sentMark(0n, new Uint8Array());
    r.pages = 0n;
    r.walked = undefined;
    r.started = now;
    // Past the seal stays past it (never reopened); otherwise no seal of the
    // new round is seen yet.
    const pastSeal = r.sealed === r.round;
    r.round = round;
    r.sealed = pastSeal ? r.round : 0n;
    if (r.step === 'sealed' || r.step === 'committed')
        r.step = 'closed';
    succeeded(r);
    saveChange(env, r);
    return 'continue';
}
/** Whether the range `[rlo, rhi)` holds `[lo, hi)`. */
export function holdsRange(rlo: bigint, rhi: bigint | undefined, lo: bigint, hi: bigint | undefined): boolean {
    return rlo <= lo && (rhi === undefined || (hi !== undefined && hi <= rhi));
}
/** A move's cut: `[lo, hi)` becomes a serving row of its own, out of the
 * serving row that holds it. */
function cutOut(db: Db, lo: bigint, hi: bigint | undefined): void {
    const r = rangesIn(db)[0].find(r => r.state === 'serving' && !r.held && holdsRange(r.lo, r.hi, lo, hi)) ?? corrupt();
    if (r.lo === lo && r.hi === hi)
        return;
    db.exec('DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1', [pt(r.lo)]);
    const pieces: [bigint, bigint | undefined][] = [[lo, hi]];
    if (r.lo < lo)
        pieces.push([r.lo, lo]);
    if (hi !== undefined && (r.hi === undefined || hi < r.hi))
        pieces.push([hi, r.hi]);
    for (const [a, b] of pieces)
        db.exec("INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, ?2, 'serving', ?3)", [pt(a), optPt(b), r.version]);
}
/** The source's `lastId` is its mark (`sentOf`), not the target's. */
function adopt(r: ChangeRow, p: Progress, now: bigint): void { r.have = p.have; r.cursor = p.cursor; if (eq(r.cursor, WALKED) && r.walked === undefined)
    r.walked = now; }
function sealed(env: Env, r: ChangeRow, now: bigint): Next { r.sealed = r.round; r.step = 'sealed'; succeeded(r); saveChange(env, r); return flush(env) ? 'continue' : now + 50n; }
function progress(env: Env, r: ChangeRow, now: bigint): Next {
    // After the `op`, the source's round (#686): a target of 0.17 or later
    // then answers its own, one before ignores it.
    const a = callOrFail(env, peer(r), 'progress', u64s(opOf(r), r.round));
    if (a?.status !== 200)
        return failed(env, r, now);
    const p = decodeProgress(a.body);
    if (behind(r, p))
        return resetTarget(env, r, now, p.round);
    adopt(r, p, now);
    if (r.step === 'closed' && p.sealed === r.round)
        return sealed(env, r, now);
    succeeded(r);
    saveChange(env, r);
    return 'continue';
}
/** `'emptying'`: a cleanup began on the copy and did not end: what is left of it
 * is not a copy of anything. */
function send(env: Env, r: ChangeRow, page: Page): Progress | 'emptying' | undefined {
    const a = callOrFail(env, peer(r), 'page', encodePage(page));
    if (a?.status === 409 && new TextDecoder().decode(a.body).startsWith('emptying:'))
        return 'emptying';
    if (a?.status !== 200)
        return;
    try {
        return decodeProgress(a.body);
    }
    catch (e) {
        if (e instanceof ShardError && e.kind === 'invalid')
            return;
        throw e;
    }
}
/** A page of the next `seq`, with a new id, recorded in the source's mark
 * (#686); the caller flushes before it leaves. */
function newPage(env: Env, r: ChangeRow): Page {
    const seq = (r.have ?? corrupt()) + 1n, id = env.random();
    r.lastId = sentMark(seq, id);
    saveChange(env, r);
    return { op: opOf(r), lo: r.lo, hi: r.hi, seq, id, after: r.cursor, end: new Uint8Array(), last: 0n, seal: new Uint8Array(), rows: [], absent: [], round: r.round };
}
function walk(env: Env, store: Store, config: Config, r: ChangeRow, now: bigint): Next {
    const page = newPage(env, r);
    if (!flush(env))
        return now + 50n;
    const [rows, more] = store.rowsAfter(env, r.lo, r.hi, parseCursor(r.cursor), Math.max(1, Math.min(config.pageRows, PAGE_ROWS)), config.pageBytes);
    const last = rows.at(-1);
    page.end = more && last ? walkCursor(last.point, last.key) : WALKED;
    page.rows = rows;
    const p = send(env, r, page);
    if (p === 'emptying')
        return resetTarget(env, r, now);
    if (!p)
        return failed(env, r, now);
    if (behind(r, p))
        return resetTarget(env, r, now, p.round);
    adopt(r, p, now);
    if (eq(p.lastId, page.id)) {
        // Its number, not one more: a page whose answer was lost and that
        // `progress` confirmed is counted too, or the guard would miss a target
        // put back to it (#920).
        r.pages = page.seq;
        r.started = now;
    }
    succeeded(r);
    const next = pace(env, r, now, true);
    saveChange(env, r);
    return next;
}
export interface DeltaPage {
    rows: Row[];
    absent: Uint8Array[];
    keys: Uint8Array[];
    all: boolean;
}
export function deltaPage(db: Db, store: Store, c: Config): DeltaPage {
    const max = Math.max(1, Math.min(c.pageRows, PAGE_ROWS)), keys = db.query('SELECT key FROM wasmkeep_shard_delta ORDER BY key LIMIT ?1', [BigInt(max + 1)]);
    const p: DeltaPage = { rows: [], absent: [], keys: [], all: true };
    let size = 0;
    for (const k of keys) {
        const key = blob(k[0]) ?? corrupt(), row = store.row(db, key), n = key.length + (row?.data.length ?? 0);
        if (p.keys.length && (p.keys.length === max || size + n > c.pageBytes)) {
            p.all = false;
            break;
        }
        size += n;
        if (row)
            p.rows.push(row);
        else
            p.absent.push(key);
        p.keys.push(key);
    }
    return p;
}
function sendDelta(env: Env, r: ChangeRow, d: DeltaPage, last: bigint, seal: Uint8Array, now: bigint): Next {
    const page = newPage(env, r);
    if (!flush(env))
        return now + 50n;
    Object.assign(page, { after: WALKED, end: WALKED, rows: d.rows, absent: d.absent, last, seal });
    const p = send(env, r, page);
    if (p === 'emptying')
        return resetTarget(env, r, now);
    if (!p)
        return failed(env, r, now);
    if (behind(r, p))
        return resetTarget(env, r, now, p.round);
    adopt(r, p, now);
    if (eq(p.lastId, page.id)) {
        r.pages = page.seq; // As in `walk` (#920).
        transaction(env, false, db => { for (const k of d.keys)
            db.exec('DELETE FROM wasmkeep_shard_delta WHERE key = ?1', [k]); });
    }
    if (last > 0n && p.sealed === last && last === r.round)
        return sealed(env, r, now);
    succeeded(r);
    const next = pace(env, r, now, d.all);
    saveChange(env, r);
    return next;
}
function fence(env: Env, r: ChangeRow, now: bigint): Next {
    transaction(env, false, db => { setRange(db, r.lo, 'closed', false); r.step = 'closed'; r.closedAt = now; succeeded(r); saveChange(db, r); });
    return flush(env) ? 'continue' : now + 50n;
}
function last(env: Env, store: Store, c: Config, r: ChangeRow, now: bigint): Next {
    if (!flush(env))
        return now + 50n;
    const d = deltaPage(env, store, c);
    return sendDelta(env, r, d, d.all ? r.round : 0n, d.all ? store.sealData(env) : new Uint8Array(), now);
}
function reopen(env: Env, r: ChangeRow, now: bigint): Next {
    transaction(env, false, db => {
        setRange(db, r.lo, 'serving', true);
        r.round++;
        r.sealed = 0n;
        r.step = 'copying';
        r.have = undefined;
        r.fenceWait = r.fenceWait * 2n < 1000n ? 1000n : r.fenceWait * 2n > 60000n ? 60000n : r.fenceWait * 2n;
        r.fenceAfter = sat(now + r.fenceWait);
        r.reopenings++;
        r.closedMs += sat(now - (r.closedAt ?? now));
        r.closedAt = undefined;
        succeeded(r);
        saveChange(db, r);
    });
    return releaseHeld(env) ? 'continue' : now + 50n;
}
export function cancelNow(db: Db, r: ChangeRow, now: bigint): void {
    transaction(db, false, db => {
        if (r.step === 'closed' || r.step === 'sealed') {
            setRange(db, r.lo, 'serving', true);
            r.closedMs += sat(now - (r.closedAt ?? now));
            r.closedAt = undefined;
        }
        r.round++;
        r.sealed = 0n;
        r.step = 'cancelling';
        succeeded(r);
        saveChange(db, r);
    });
    if (releaseHeld(db))
        flush(db);
}
function commit(env: Env, r: ChangeRow, now: bigint): Next {
    if (r.sealed !== r.round)
        corrupt();
    if (!flush(env))
        return now + 50n;
    if (r.kind?.kind === 'move') {
        // No directory step: the map names the target already.
        if (r.version === undefined)
            corrupt();
        r.step = 'committed';
        succeeded(r);
        saveChange(env, r);
        return 'continue';
    }
    const a = callOrFail(env, keeper(env), 'commit', u64s(opOf(r)));
    if (a?.status === 200) {
        r.version = one(a.body)[0];
        r.step = 'committed';
        succeeded(r);
        saveChange(env, r);
        return 'continue';
    }
    if (a?.status === 409 && new TextDecoder().decode(a.body).startsWith('failed')) {
        cancelNow(env, r, now);
        return 'continue';
    }
    return failed(env, r, now);
}
/** `open`'s body: the op, the round and the map's version, then the copy it
 * speaks of (from 0.19; a target before it ignores them): the range and the id
 * of the copy's last page. */
function openBody(r: ChangeRow): Uint8Array {
    const w = new Writer().u64(opOf(r)).u64(r.round).u64(r.version ?? corrupt()).u64(r.lo);
    return putHi(w, r.hi).bytes(sentOf(r)?.id ?? new Uint8Array()).finish();
}
/** What came of an `open`. */
type Opens = 'opened' | 'aside' | 'again' | 'failed';
/** Has the target open the copy, or say that it is open. **Only `200` says that
 * it serves the copy this source sent**, and only that lets a row go. */
function opens(env: Env, r: ChangeRow): Opens {
    const a = callOrFail(env, peer(r), 'open', openBody(r));
    if (a?.status === 200)
        return 'opened';
    const said = a?.status === 409 ? new TextDecoder().decode(a.body) : '';
    // The target was put back before its seal, or before its first page:
    // section 9's guard.
    if (said.startsWith('not sealed') || said.startsWith('stale: no such change'))
        return 'again';
    // Ended there: in a change that nobody put back, only this source's `done`
    // ends it, once it has cleaned. Any other end can be a repair's, with the
    // copy aside and rows missing in it. Or the target opened another copy, or
    // the map names another shard (a Rust target says these two).
    return ['stale: that change has ended here', 'other:', 'not named:'].some(w => said.startsWith(w)) ? 'aside' : 'failed';
}
/** The target does not hold the copy this source sent, and never will: the
 * source's rows are kept, aside, and the change ends. */
function setAside(env: Env, r: ChangeRow): Next {
    transaction(env, false, db => {
        // Cleaned, no row holds it: an empty range says what it had.
        const version = r.version ?? 0n;
        if (db.exec("UPDATE wasmkeep_shard_ranges SET state = 'aside', held = 0 WHERE lo = ?1", [pt(r.lo)]) === 0n)
            db.exec("INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, ?2, 'aside', ?3)", [pt(r.lo), optPt(r.hi), version]);
        db.exec('DELETE FROM wasmkeep_shard_delta');
        db.exec('UPDATE wasmkeep_shard_meta SET version = max(version, ?1) WHERE id = 1', [version]);
        r.step = 'finishing';
        r.closedAt = undefined;
        succeeded(r);
        saveChange(db, r);
    });
    return 'continue';
}
function open(env: Env, r: ChangeRow, now: bigint): Next {
    switch (opens(env, r)) {
        case 'again': return resetTarget(env, r, now);
        case 'aside': return setAside(env, r);
        case 'failed': return failed(env, r, now);
    }
    r.step = 'cleaning';
    r.closedMs += sat(now - (r.closedAt ?? now));
    r.closedAt = undefined;
    succeeded(r);
    saveChange(env, r);
    return 'continue';
}
/** P8: deletes the moved rows, a batch per alarm, then the range. Each batch
 * first sends `open` again, which a target that opened the range answers at
 * once: a target put back by a restore to before it opened (#786) would
 * leave these rows the only copy. One holding the copy sealed in this round
 * opens it. One that has ended the change proves nothing: what is left is set
 * aside. Any other refuses, and the source keeps its rows and asks again
 * (`check` reports the range `lost`). */
function clean(env: Env, store: Store, c: Config, r: ChangeRow, now: bigint): Next {
    const can = opens(env, r);
    if (can !== 'opened')
        return can === 'aside' ? setAside(env, r) : failed(env, r, now);
    // A guard that passes ends the backoff of one that failed (a target
    // still uploading answers 503).
    if (r.backoff !== 0n) {
        succeeded(r);
        saveChange(env, r);
    }
    if (store.deleteRange(env, r.lo, r.hi, Math.max(c.cleanRows, 1)) > 0n)
        return 'yield';
    const v = r.version ?? corrupt();
    transaction(env, false, db => {
        db.exec('DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1', [pt(r.lo)]);
        db.exec('DELETE FROM wasmkeep_shard_delta');
        db.exec('UPDATE wasmkeep_shard_meta SET version = max(version, ?1) WHERE id = 1', [v]);
        db.exec('UPDATE wasmkeep_shard_ranges SET version = max(version, ?1)', [v]);
        r.step = 'finishing';
        saveChange(db, r);
    });
    return 'continue';
}
const NOT_CLEANED = 'done: its own range set aside, not cleaned: the target does not hold the copy it sent';
function finish(env: Env, r: ChangeRow, now: bigint): Next {
    if (!flush(env))
        return now + 50n;
    const op = opOf(r), d = callOrFail(env, peer(r), 'done', u64s(op));
    // The target was put back by a restore to before it opened (#786). Its
    // copy sealed in this round is complete: it opens it again, and the next
    // `done` ends the change. Any other copy is refused as not sealed, and the
    // range is lost (`check`'s line `lost`): the source keeps asking, and
    // holds the keeper's grant, so that nothing more changes the map.
    // One that set its range aside has nothing more to send, nor to delete:
    // whatever the target holds of the change is `check`'s to name.
    const aside = rangesIn(env)[0].some(g => g.lo === r.lo && g.state === 'aside');
    if (!aside && d?.status === 409 && new TextDecoder().decode(d.body).startsWith('not open')) {
        const can = opens(env, r);
        return can === 'opened' ? 'continue' : can === 'aside' ? setAside(env, r) : failed(env, r, now);
    }
    if (d?.status !== 200 && !(aside && d?.status === 409) || callOrFail(env, keeper(env), 'end', u64s(op))?.status !== 200)
        return failed(env, r, now);
    transaction(env, false, db => { deleteChange(db); setEnded(db, op); outcome(db, r.request, op, aside ? NOT_CLEANED : 'done', now); });
    flush(env);
    return 'continue';
}
function dropTarget(env: Env, r: ChangeRow, now: bigint): Next {
    if (!flush(env))
        return now + 50n;
    const op = opOf(r), a = callOrFail(env, peer(r), 'drop', u64s(op));
    if (a?.status !== 200)
        return failed(env, r, now);
    if (!eq(a.body, u64s(1n)))
        return 'yield';
    if (callOrFail(env, keeper(env), 'end', u64s(op))?.status !== 200)
        return failed(env, r, now);
    transaction(env, false, db => { deleteChange(db); db.exec('DELETE FROM wasmkeep_shard_delta'); setEnded(db, op); coalesce(db); outcome(db, r.request, op, 'cancelled', now); });
    flush(env);
    return 'continue';
}
function start(env: Env, body: Uint8Array): Reply {
    const rd = new Reader(body), ask = decodeAsk(rd);
    end(rd);
    namesOf(env);
    const current = loadChange(env);
    if (current)
        return textReply(409, `busy: a change is in progress (step ${current.step})`);
    if (!rangesIn(env)[0].some(r => r.state === 'serving' && !r.held && r.lo === ask.lo && r.hi === ask.hi))
        return textReply(409, 'refused: this shard does not serve that entry');
    const now = env.nowMs(), [lo, hi] = askMoving(ask), r = newChange('source', 'asked', lo, hi, now);
    // The request is this shard's own counter, never reused: the keeper
    // refuses a request at or below the last it saw from this shard. It
    // starts again past the clock, so that a shard put back by a restore (its
    // counter with it) asks past what the keeper saw.
    env.exec('UPDATE wasmkeep_shard_meta SET asks = max(asks + 1, ?1) WHERE id = 1', [now]);
    r.request = u64s(int(env.query('SELECT asks FROM wasmkeep_shard_meta WHERE id = 1')[0]?.[0]) ?? corrupt());
    r.kind = ask.kind;
    r.entry = ask.lo;
    saveChange(env, r);
    if (!flush(env)) {
        env.setAlarm(now + 50n);
        return textReply(503, 'not durable: still uploading');
    }
    env.setAlarm(now);
    return { status: 200, body: new Writer().bytes(r.request).finish() };
}
/** `cancel`'s request: the change's `op` (0 before the grant) and the request
 * id `start` answered (empty: none). */
export function decodeCancel(body: Uint8Array): [bigint, Uint8Array] {
    const rd = new Reader(body), op = num(rd), request = bytes(rd);
    end(rd);
    return [op, request];
}
function cancel(env: Env, body: Uint8Array): Reply {
    const [op, request] = decodeCancel(body);
    const now = env.nowMs(), r = loadChange(env);
    if (!r)
        return textReply(409, 'no change in progress');
    if (!((op !== 0n && r.op === op) || (request.length > 0 && eq(r.request, request))))
        return textReply(409, 'stale: not the change in progress');
    if (r.side !== 'source')
        return textReply(409, 'this shard is the target of the change');
    switch (r.step) {
        case 'asked':
            r.cancel = true;
            saveChange(env, r);
            break;
        case 'copying':
            cancelNow(env, r, now);
            break;
        case 'closed':
            if (r.sealed === r.round)
                return textReply(409, 'sealed: the change can no longer be cancelled');
            cancelNow(env, r, now);
            break;
        case 'cancelling': break;
        default: return textReply(409, 'sealed: the change can no longer be cancelled');
    }
    env.setAlarm(now);
    // A shard that begins again from its bucket has it only then: not known
    // until then, and asked again.
    return flush(env) ? textReply(200, 'cancelling') : textReply(503, 'not durable: still uploading');
}
function status(env: Env, c: Config): Reply {
    const now = env.nowMs(), delta = int(env.query('SELECT count(*) FROM wasmkeep_shard_delta')[0]?.[0]) ?? 0n, r = loadChange(env);
    const change = r && { source: r.side === 'source', op: r.op, request: r.request, step: r.step, round: r.round, lo: r.lo, hi: r.hi, peer: r.peer ?? '', delta,
        stalled: r.step === 'copying' && r.walked !== undefined && now >= sat(r.walked + c.stallAfterMs), closedMs: r.closedMs + (r.closedAt === undefined ? 0n : sat(now - r.closedAt)), reopenings: r.reopenings, pages: r.pages };
    const outcomes = env.query('SELECT request, op, result FROM wasmkeep_shard_outcome ORDER BY at DESC').map(r => [blob(r[0]) ?? new Uint8Array(), int(r[1]), str(r[2]) ?? ''] as [
        Uint8Array,
        bigint | undefined,
        string
    ]);
    return { status: 200, body: encodeShardStatus({ change, outcomes }) };
}
/** The target's state, as a page or `progress` answers it, once flushed. Its
 * round only to a source that sent one (`rounds`): a source before 0.16
 * refuses any byte after the fields it knows. */
function stateAnswer(env: Env, r: ChangeRow, decision: PageDecision, rounds: boolean): Reply {
    if (!flush(env))
        return textReply(503, 'not durable: still uploading');
    return { status: 200, body: encodeProgress({ decision, have: r.have ?? 0n, cursor: r.cursor, lastId: r.lastId, sealed: r.sealed, round: rounds ? r.round : undefined }) };
}
function page(env: Env, store: Store, caller: string, body: Uint8Array): Reply {
    const [names] = namesOf(env), from = shardCaller(env, names, caller);
    if (!from)
        return textReply(403, 'only a shard of this map may send pages');
    const p = decodePage(body), [seen, ended] = meta(env);
    if (p.op <= ended)
        return textReply(409, 'stale: that change has ended here');
    let r = loadChange(env), creating = false;
    if (!r) {
        const overlaps = rangesIn(env)[0].some(r => (r.hi === undefined || p.lo < r.hi) && (p.hi === undefined || r.lo < p.hi));
        if (p.seq !== 1n || p.op <= seen || p.after.length > 0 || overlaps)
            return textReply(409, 'stale: not the first page of a new change');
        r = newChange('target', 'incoming', p.lo, p.hi, env.nowMs());
        r.op = p.op;
        r.peer = from;
        r.have = 0n;
        // A target's `round` is the highest round it took a page of.
        r.round = p.round ?? 1n;
        creating = true;
    }
    else if (r.side !== 'target' || r.op !== p.op || r.peer !== from || r.lo !== p.lo || r.hi !== p.hi)
        return textReply(409, 'busy: another change holds this shard');
    // A cleanup has deleted rows of this copy: a page that came late could seal
    // it with rows missing.
    if (r.cancel)
        return textReply(409, 'emptying: a cleanup of this copy has begun');
    // A page of a round older than one this target took (#686) is from a
    // source put back by a restore: nothing of it is applied, and the answer
    // names the newer round so that the source moves past it.
    const row = r, rounds = p.round !== undefined;
    const decision = olderRound(row.round, p.round) ? 'refuse' : pageDecision(row.have ?? 0n, row.cursor, row.step === 'open', p.seq, p.after);
    if (decision !== 'apply')
        return stateAnswer(env, row, decision, rounds);
    if (!p.rows.every(r => contains(p.lo, p.hi, r.point)) || !p.absent.every(k => contains(p.lo, p.hi, point(k))))
        throw new ShardError('invalid', "a row outside the page's range");
    transaction(env, false, db => {
        if (creating) {
            db.exec("INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, ?2, 'incoming', 0)", [pt(p.lo), optPt(p.hi)]);
            db.exec('UPDATE wasmkeep_shard_meta SET seen = max(seen, ?1) WHERE id = 1', [p.op]);
        }
        store.apply(db, p.rows, p.absent);
        row.have = p.seq;
        row.cursor = p.end;
        row.lastId = p.id;
        row.sealed = p.last;
        if (p.round !== undefined && p.round > row.round)
            row.round = p.round;
        if (p.last > 0n)
            store.applySeal(db, p.seal);
        saveChange(db, row);
    });
    return stateAnswer(env, row, 'apply', rounds);
}
/** undefined means ended; a 404 reply means no page has arrived yet. */
function targetRow(env: Env, caller: string, op: bigint): ChangeRow | Reply | undefined {
    const from = shardCaller(env, namesOf(env)[0], caller);
    if (!from)
        return textReply(403, 'only a shard of this map');
    if (op <= meta(env)[1])
        return;
    const r = loadChange(env);
    if (!r)
        return { status: 404, body: new Uint8Array() };
    return r.side === 'target' && r.op === op && r.peer === from ? r : textReply(409, 'busy: another change holds this shard');
}
function targetProgress(env: Env, caller: string, body: Uint8Array): Reply {
    // The source's round, after the `op`, from 0.17 (#686).
    const reader = new Reader(body), op = num(reader), rounds = !reader.isEmpty();
    const r = targetRow(env, caller, op);
    if (!r)
        return textReply(409, 'stale: that change has ended here');
    if ('status' in r) {
        if (r.status !== 404)
            return r;
        const empty = newChange('target', 'incoming', 0n, undefined, 0n);
        empty.have = 0n;
        empty.round = 0n;
        return stateAnswer(env, empty, 'skip', rounds);
    }
    return stateAnswer(env, r, 'skip', rounds);
}
function targetOpen(env: Env, caller: string, body: Uint8Array): Reply {
    const rd = new Reader(body), op = num(rd), round = num(rd), version = num(rd), r = targetRow(env, caller, op);
    // The copy it speaks of: a source before 0.19 names none.
    const of = (lo: bigint) => ({ lo, hi: getHi(rd, lo), id: bytes(rd) }), copy = rd.isEmpty() ? undefined : of(num(rd));
    if (!r)
        return textReply(409, 'stale: that change has ended here');
    if ('status' in r)
        return r.status === 404 ? textReply(409, 'stale: no such change here') : r;
    const thatCopy = !copy || r.sealed === round && r.lo === copy.lo && r.hi === copy.hi && eq(r.lastId, copy.id);
    if (r.step === 'open' && !thatCopy)
        return textReply(409, 'other: the range was opened from another copy');
    if (r.step === 'incoming') {
        if (r.sealed === 0n || r.sealed !== round || olderRound(r.round, round))
            return textReply(409, 'not sealed in that round');
        if (!thatCopy)
            return textReply(409, "not sealed by that copy's last page");
        transaction(env, false, db => {
            if (db.exec("UPDATE wasmkeep_shard_ranges SET state = 'serving', version = ?1, held = 0 WHERE lo = ?2 AND state = 'incoming'", [version, pt(r.lo)]) !== 1n)
                corrupt();
            db.exec('UPDATE wasmkeep_shard_meta SET version = max(version, ?1) WHERE id = 1', [version]);
            coalesce(db);
            r.step = 'open';
            saveChange(db, r);
        });
    }
    if (!flush(env))
        return textReply(503, 'not durable: still uploading');
    const now = env.nowMs(), at = env.alarm();
    if (at === undefined || at > now)
        env.setAlarm(now);
    return textReply(200, 'open');
}
/** Deletes a batch of an unopened copy; true once none is left. The first one
 * marks the copy (a target's `cancel`) and takes its seal: with rows missing it
 * takes no page and opens for nobody, a repair included, until it is emptied. */
function deleteBatch(db: Db, store: Store, c: Config, r: ChangeRow): boolean {
    const batch = Math.max(c.cleanRows, 1), n = store.deleteRange(db, r.lo, r.hi, batch);
    if (n > 0n && !r.cancel) {
        r.cancel = true;
        r.sealed = 0n;
        saveChange(db, r);
    }
    return n < BigInt(batch);
}
function targetDrop(env: Env, store: Store, c: Config, caller: string, body: Uint8Array): Reply {
    const op = one(body)[0];
    let r = targetRow(env, caller, op);
    // Ended here: a retry answers once that end is in the bucket, as the first
    // call does, or the source would end a change a restored target still holds.
    if (!r)
        return flush(env) ? { status: 200, body: u64s(1n) } : textReply(503, 'not durable: still uploading');
    if ('status' in r) {
        if (r.status !== 404)
            return r;
        r = undefined;
    }
    if (r) {
        if (r.step === 'open')
            return textReply(409, 'open: an opened range is never dropped');
        const row = r;
        if (!transaction(env, false, db => deleteBatch(db, store, c, row)))
            return { status: 200, body: u64s(0n) };
    }
    const row = r;
    transaction(env, false, db => { if (row) {
        db.exec("DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1 AND state = 'incoming'", [pt(row.lo)]);
        deleteChange(db);
    } setEnded(db, op); });
    return flush(env) ? { status: 200, body: u64s(1n) } : textReply(503, 'not durable: still uploading');
}
/** Section 9's guard at the target: empties the range of an `incoming`
 * change (a page of rows per call) and its progress, so that the copy
 * starts again; answers 1 once done. A target with no row for the change
 * has nothing to empty. Never an opened range. */
function targetReset(env: Env, store: Store, c: Config, caller: string, body: Uint8Array): Reply {
    const rd = new Reader(body), op = num(rd);
    // The source's new round, after the `op`, from 0.17 (#686).
    const round = rd.u64() ?? 0n;
    let r = targetRow(env, caller, op);
    if (!r)
        return textReply(409, 'stale: that change has ended here');
    if ('status' in r) {
        if (r.status !== 404)
            return r;
        r = undefined;
    }
    if (r) {
        if (r.step === 'open')
            return textReply(409, 'open: an opened range is never reset');
        // A reset of a round this target already holds is done: it emptied
        // the range for that round, and a late or repeated call would empty
        // the copy that came after it (a source before 0.17 sends none).
        if (round !== 0n && round <= r.round)
            return { status: 200, body: u64s(1n) };
        // The last batch and the emptied copy, its round with it, in one
        // transaction: a target never holds the new round over rows of the
        // old copy, nor an empty range under the old round.
        const row = r;
        const emptied = transaction(env, false, db => {
            if (!deleteBatch(db, store, c, row))
                return false;
            row.cancel = false;
            row.have = 0n;
            row.cursor = new Uint8Array();
            row.lastId = new Uint8Array();
            row.sealed = 0n;
            if (round > row.round)
                row.round = round;
            saveChange(db, row);
            return true;
        });
        if (!emptied)
            return { status: 200, body: u64s(0n) };
    }
    return flush(env) ? { status: 200, body: u64s(1n) } : textReply(503, 'not durable: still uploading');
}
function targetDone(env: Env, caller: string, body: Uint8Array): Reply {
    const op = one(body)[0], r = targetRow(env, caller, op);
    // Ended here: answered once that end is in the bucket (`targetDrop`).
    if (!r)
        return flush(env) ? textReply(200, 'done') : textReply(503, 'not durable: still uploading');
    if ('status' in r)
        return r.status === 404 ? textReply(409, 'stale: no such change here') : r;
    if (r.step !== 'open')
        return textReply(409, 'not open');
    transaction(env, false, db => { deleteChange(db); setEnded(db, op); });
    return flush(env) ? textReply(200, 'done') : textReply(503, 'not durable: still uploading');
}
export function serveWith(env: Env, store: Store, config: Config, caller: string, op: string, body: Uint8Array): Reply | undefined {
    try {
        if ((op === 'start' || op === 'cancel') && heldIn(env))
            return heldAnswer();
        switch (op) {
            case 'start': return start(env, body);
            case 'cancel': return cancel(env, body);
            case 'status': return status(env, config);
            case 'inspect': return inspect(env, store);
            case 'repair': return serveRepair(env, body);
            case 'reset': return targetReset(env, store, config, caller, body);
            case 'page': return page(env, store, caller, body);
            case 'progress': return targetProgress(env, caller, body);
            case 'open': return targetOpen(env, caller, body);
            case 'drop': return targetDrop(env, store, config, caller, body);
            case 'done': return targetDone(env, caller, body);
        }
    }
    catch (e) {
        if (!(e instanceof Error))
            throw e;
        return errorReply(e);
    }
}
