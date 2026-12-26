import * as storage from 'wasmkeep:actor/storage@0.2.0';
import * as alarms from 'wasmkeep:actor/alarms@0.2.0';
import * as actors from 'wasmkeep:actor/actors@0.2.0';
import { Client as Directory } from './directory-client';
import { Reader } from './wire';
import { errorMessage } from './broadcast-core';
import { Scaling, ScaleWindow, decide, type ScaleState, type Command, type Child } from './room-scale';
import { asSource, type Round, type RoundResult, type Source } from './broadcast-round';
import type { Core } from './broadcast-core';
import { ensure, fromStorage } from './schema';
import { ROOM_SCALE } from './forms';
import { DirectoryError } from './directory-state';
import { INCARNATION, init as initLife, isOf, putBack, storedFor } from './life';
import * as env from 'wasmkeep:actor/env@0.2.0';
/** Scale windows kept per statement: two parameters each, under SQLite's
 * smallest limit of 999 parameters a statement. */
const KEPT_PER_WRITE = 256;
const encode = (s: unknown) => JSON.stringify(s, (_k, v) => typeof v === 'bigint' ? { $u64: v.toString() } : v);
const decode = (s: string) => JSON.parse(s, (_k, v) => v && typeof v === 'object' && '$u64' in v ? BigInt(v.$u64) : v);
/** @deprecated As `definePusher`. */
export interface ScaleOptions {
    directory: string;
    edgeClass: string;
    capacity?: number;
    relayClass?: string;
    hysteresisMs?: number;
}
/** The number of the range that an edge kept, if that is what it answered. */
function laterNumber(body: Uint8Array): number | undefined {
    try {
        const has = JSON.parse(new TextDecoder().decode(body))?.later;
        return Number.isSafeInteger(has) && has >= 0 ? has : undefined;
    }
    catch {
        return undefined;
    }
}
export class ScaleHost {
    private scaling: Scaling;
    private head = { e: 0, n: 0 };
    /** The pusher's counter, which goes into each range that an edge is given. */
    private by = 0;
    private hasLater?: number;
    private room: string;
    /** `room` is the controller's own address: since 0.7.0 the pusher's
     * (ADR 0040, section 13), whatever the class is named. */
    constructor(private options: ScaleOptions) {
        const a = actors.selfAddress();
        this.room = `${a.tenant}/${a.class}/${a.name}`;
        this.scaling = new Scaling(this, `${options.edgeClass}/${a.name}`, options.capacity ?? 500, `${options.relayClass ?? "relay"}/${a.name}`, options.hysteresisMs ?? 60000);
    }
    private checked = false;
    /** Creates the tables (but the migration row's, created by `migrate`).
     * The schema check runs once an instance. Throws when the tables are
     * in a form this SDK does not read (`wasmkeep_schema`): another SDK's
     * pusher wrote `data` and `args` as bytes. */
    init() {
        if (!this.checked) {
            ensure(fromStorage(storage), ROOM_SCALE);
            this.checked = true;
        }
        // `wasmkeep_room_windows` since 0.10.0, beside the rows of the
        // first two: an earlier build ignores it.
        for (const t of ROOM_SCALE.tables.slice(0, 3))
            storage.exec(t.ddl, []);
    }
    /** The scale windows this pusher kept, of `children` only; the rows of
     * other names (children merged away) are deleted. Best effort: a
     * failed read is no window, which errs towards not merging. */
    private readWindows(children: Child[]): [string, ScaleWindow][] {
        const kept: [string, ScaleWindow][] = [];
        try {
            const names = new Set(children.map(c => c.name));
            for (const [name, data] of storage.query('SELECT name,data FROM wasmkeep_room_windows', []).values) {
                if (name?.tag !== 'text' || data?.tag !== 'text')
                    continue;
                if (!names.has(name.val))
                    storage.exec('DELETE FROM wasmkeep_room_windows WHERE name=?1', [{ tag: 'text', val: name.val }]);
                else {
                    const w = ScaleWindow.decode(data.val);
                    if (w)
                        kept.push([name.val, w]);
                }
            }
        }
        catch { /* no window */ }
        return kept;
    }
    /** Deletes the kept window of a child no longer in the group (best
     * effort: a row left over is deleted when the rows are read back). */
    private forgetWindow(name: string) {
        try {
            storage.exec('DELETE FROM wasmkeep_room_windows WHERE name=?1', [{ tag: 'text', val: name }]);
        }
        catch { /* read back later */ }
    }
    /** Keeps the changed scale windows, `KEPT_PER_WRITE` children to a
     * statement: a cold pusher's first round has every child's window to
     * keep, and with one statement per child those writes took about as
     * much CPU as the rest of that round on StarlingMonkey (#357). Answers
     * the names kept; those of a statement that failed are written again
     * next time. */
    private keepWindows(rows: [string, string][]): string[] {
        const kept: string[] = [];
        for (let i = 0; i < rows.length; i += KEPT_PER_WRITE) {
            const chunk = rows.slice(i, i + KEPT_PER_WRITE);
            const values = chunk.map((_, j) => `(?${2 * j + 1},?${2 * j + 2})`).join(',');
            try {
                storage.exec(`INSERT INTO wasmkeep_room_windows(name,data) VALUES${values} ON CONFLICT(name) DO UPDATE SET data=excluded.data`, chunk.flatMap(([name, data]) => [{ tag: 'text' as const, val: name }, { tag: 'text' as const, val: data }]));
                for (const [name] of chunk)
                    kept.push(name);
            }
            catch { /* written again next time */ }
        }
        return kept;
    }
    load(): ScaleState | undefined {
        const row = storage.query('SELECT data FROM wasmkeep_room_scale WHERE id=1', []).values[0]?.[0];
        if (row?.tag !== 'text')
            return;
        const state = decode(row.val) as ScaleState;
        const op = storage.query('SELECT args FROM wasmkeep_room_ops', []).values[0]?.[0];
        state.op = op?.tag === 'text' ? decode(op.val) : undefined;
        this.by = state.next;
        return state;
    }
    map() {
        try {
            const map = new Directory(this.options.directory).entries();
            return { version: map.version, entries: map.entries.map(e => ({ name: e.target, lo: e.lo, hi: e.hi })) };
        }
        catch (e) {
            if (e instanceof DirectoryError && e.status === 404)
                return undefined;
            throw e;
        }
    }
    /** Whether the pusher was put back, or made anew, since `settled`. */
    private putBack(): boolean {
        const own = env.get(INCARNATION);
        if (own === undefined)
            return false;
        const db = fromStorage(storage);
        initLife(db);
        const stored = storedFor(db, ROOM_SCALE.name);
        if (putBack(stored, own))
            return true;
        if (stored === undefined)
            isOf(db, ROOM_SCALE.name, own);
        return false;
    }
    settled() {
        const own = env.get(INCARNATION);
        if (own !== undefined)
            isOf(fromStorage(storage), ROOM_SCALE.name, own);
    }
    countsFrom(next: number) { this.by = next; }
    later() {
        const has = this.hasLater;
        this.hasLater = undefined;
        return has;
    }
    save(state: ScaleState, open = false) {
        this.by = state.next;
        if (!open)
            storage.exec('BEGIN', []);
        try {
            storage.exec('INSERT INTO wasmkeep_room_scale(id,data) VALUES(1,?1) ON CONFLICT(id) DO UPDATE SET data=excluded.data', [{ tag: 'text', val: encode({ ...state, op: undefined, children: state.children.map(c => ({ ...c, sockets: undefined })) }) }]);
            storage.exec('DELETE FROM wasmkeep_room_ops', []);
            if (state.op)
                storage.exec('INSERT INTO wasmkeep_room_ops(id,kind,step,args) VALUES(?1,?2,?3,?4)', [{ tag: 'text', val: state.op.id }, { tag: 'text', val: state.op.kind }, { tag: 'integer', val: BigInt(state.op.step) }, { tag: 'text', val: encode(state.op) }]);
            storage.execDurable('COMMIT', []);
        }
        catch (e) {
            storage.exec('ROLLBACK', []);
            throw e;
        }
    }
    execute(c: Command) {
        if (c.kind === 'relay-init' || c.kind === 'relay-end') {
            const r = actors.call(c.name, { method: 'POST', path: `/wasmkeep-relay/v1/${c.kind === 'relay-init' ? 'init' : 'end'}`, headers: [], body: new Uint8Array() });
            if (r.status !== 200)
                throw Error(`scale ${c.kind} answered ${r.status}`);
            return;
        }
        const dir = new Directory(this.options.directory);
        if (c.kind === 'create') {
            dir.create(c.child.name);
            return;
        }
        if (c.kind === 'change') {
            dir.change(c.change);
            return;
        }
        if (c.kind === 'split' || c.kind === 'merge') {
            const o = c.op;
            dir.change(c.kind === 'split' ? { kind: 'split', lo: o.a.lo, at: o.b.lo, target: o.b.name, meta: new Uint8Array(), expect: o.expect, op: o.id } : { kind: 'merge', lo: o.a.lo > o.b.lo ? o.a.lo : o.b.lo, keep: o.b.lo < o.a.lo ? 'left' : 'right', expect: o.expect, op: o.id });
            return;
        }
        if (!('child' in c))
            throw Error('invalid scale command');
        const child = c.child;
        const hex = (n: bigint) => n.toString(16).padStart(16, '0');
        const body = c.kind === 'end' ? (c.force ? 'force' : '') : JSON.stringify({ by: this.by, room: this.room, relayPrefix: `${this.room.split("/")[0]}/${this.options.relayClass ?? "relay"}/${this.room.split("/").slice(2).join("/")}.r`, lo: hex(child.lo), hi: child.hi === undefined ? undefined : hex(child.hi), state: c.kind === 'drain' ? 'draining' : 'active', cap: this.options.capacity ?? 500, ...this.head });
        const r = actors.call(child.name, { method: 'POST', path: `/wasmkeep-edge/v1/${c.kind}`, headers: [], body: new TextEncoder().encode(body) });
        if (r.status === 200) {
            const has = laterNumber(r.body);
            if (has !== undefined) {
                this.hasLater = Math.max(this.hasLater ?? 0, has);
                throw Error(`scale ${c.kind}: the edge has a later range, number ${has}`);
            }
        }
        // 409 from an edge of this SDK, 400 from one of the Rust SDK: it knows of nothing,
        // since it was deleted, or put back to before it was an edge.
        const unknown = r.status === 409 || r.status === 400;
        if (c.kind === 'range' && unknown)
            this.execute({ kind: 'init', child });
        else if (r.status !== 200 && !(c.kind === 'drain' && unknown))
            throw Error(`scale ${c.kind} answered ${r.status}`);
    }
    /** One durable step of the pending operation, or of a new one the
     * counts call for: never more per event, so publishes, pokes and
     * history wait behind at most one step's calls and save (ADR 0040,
     * section 7). False when there is nothing to do. */
    private advance(state: ScaleState, now: number): boolean {
        // A step that fails (or the edge ceiling) leaves its operation for
        // the alarm 2 s later; with nothing to do the round's alarm stands.
        // Right on either host: before 0.7.0 `before` may be the delivered
        // time, which that host clears after on-alarm; since, it is none
        // or the round's own alarm.
        const before = alarms.getAlarm();
        alarms.setAlarm(BigInt(now + 2000));
        if (!this.scaling.begin(state, now)) {
            if (before == null)
                alarms.clearAlarm();
            else
                alarms.setAlarm(before);
            return false;
        }
        try {
            this.scaling.step(state, now);
        }
        catch (e) {
            // The same step again, under a higher number.
            this.scaling.goesAbove(state, now);
            throw e;
        }
        return true;
    }
    private setHead(e: bigint, n: bigint) {
        if (e > 9007199254740991n || n > 9007199254740991n)
            throw Error('invalid browser integer');
        this.head = { e: Number(e), n: Number(n) };
    }
    /** One round, then at most one scale step. Answers the alarm that
     * stands afterwards, for the pusher's idle decision. */
    run(round: Round, from: Source | Core, now: number): RoundResult {
        const source = asSource(from);
        this.init();
        const state = this.scaling.state();
        let stepped = false, failed = false;
        // A step that fails (a directory or an edge unreachable, the edge
        // ceiling) is retried 2 s later, its operation kept; it never keeps
        // the round from running or the pusher from saying it is idle, so
        // publishes still poke it (section 13).
        const step = () => {
            try {
                return this.advance(state, now);
            }
            catch (e) {
                failed = true;
                // The directory has another version, or no map.
                if (e instanceof DirectoryError && (e.status === 409 || e.status === 404))
                    round.agreeing.due = true;
                console.error(`room scale step failed, retried in 2 s: ${errorMessage(e)}`);
                return false;
            }
        };
        const agree = (told: string[] = []) => {
            try {
                return this.scaling.agree(round.agreeing, state, now, told);
            }
            catch (e) {
                failed = true;
                console.error(`room group: not agreed, again in 2 s: ${errorMessage(e)}`);
                return false;
            }
        };
        if (!round.agreeing.began && this.putBack())
            round.agreeing.isBack();
        // A group without children boots first, so this round reaches its edge; if there is
        // a directory already, the pusher was made anew, and goes by that.
        if (!state.children.length) {
            const h = source.pull(undefined, 0, false, now);
            this.setHead(h.e, h.head);
            if (!state.op)
                stepped = agree();
            // The directory was not read: the edge gets what is published all the same, and
            // it is asked again.
            failed = false;
            stepped ||= step();
        }
        round.sync(state.children, state.relays);
        const result = round.run(source, now);
        if (result.delivered)
            this.setHead(result.delivered.e, result.delivered.n);
        // The windows go on across a hibernation or a move: read back once
        // per instance, kept when they change (ADR 0040, section 7, second
        // amendment of 2026-11-28).
        if (round.windowsUnread())
            round.readWindows(this.readWindows(state.children));
        const held = new Map<string, number>();
        for (const c of state.children) {
            c.sockets = round.count(c.name);
            const n = round.held(c.name, c.lo, c.hi, now, this.options.hysteresisMs ?? 60000, this.options.capacity ?? 500);
            if (n !== undefined)
                held.set(c.name, n);
        }
        // Kept at most once a second, and always before the pusher goes
        // idle (it hibernates only after 30 s idle): a reconnect wave's
        // rising counts cost one write a child, not one a round.
        for (const name of round.goneWindows())
            this.forgetWindow(name);
        const idle = result.next === undefined || result.next > now + 20;
        if (round.windowsDue(now, idle))
            for (const name of this.keepWindows(round.changedWindows()))
                round.windowKept(name);
        this.scaling.held = held;
        const told = round.told();
        if (!stepped && !failed && round.agreeing.isDue(state, now, !result.occupied, told.length > 0))
            stepped = agree(told);
        if (!stepped && !failed)
            stepped = step();
        // The alarm the round set stands unless scaling has more to do.
        if (stepped) {
            // now + 1, not now: a host before 0.7.0 clears an alarm left at
            // the delivered time after on-alarm (ADR 0009, amendment of
            // 2026-11-20). Kept while the SDK supports such hosts.
            const at = state.op || round.agreeing.pass ? now + 1 : now + 20;
            alarms.setAlarm(BigInt(at));
            return { ...result, next: at };
        }
        if (failed) {
            const at = Math.min(result.next ?? Infinity, now + 2000);
            alarms.setAlarm(BigInt(at));
            return { ...result, next: at };
        }
        // Not getAlarm(): inside on-alarm a host before 0.7.0 answers the
        // alarm being delivered (none since, until the handler sets one).
        return result;
    }
    /** Section 13: a 0.6.0 room's scale rows move to this pusher, one step
     * per alarm. True once there is nothing (left) to move. */
    migrate(room: { adopt(kind: number, directory?: string, edges?: string[]): Uint8Array }, now: number): boolean {
        if (this.migrated)
            return true;
        this.init();
        storage.exec(ROOM_SCALE.tables[3].ddl, []);
        const row = storage.query('SELECT step FROM wasmkeep_pusher_migration WHERE id=1', []).values[0]?.[0];
        let step = row?.tag === 'integer' ? Number(row.val) : undefined;
        const finish = () => {
            storage.execDurable('INSERT INTO wasmkeep_pusher_migration(id,step) VALUES(1,-1) ON CONFLICT(id) DO UPDATE SET step=-1', []);
            this.migrated = true;
            return true;
        };
        if (step === -1) {
            this.migrated = true;
            return true;
        }
        try {
            if (step === undefined) {
                if (this.load())
                    return finish(); // A pusher with its own state: nothing to move.
                const r = new Reader(room.adopt(0));
                const data = r.u64() === 1n ? r.bytes() : undefined, op = r.u64() === 1n ? r.bytes() : undefined;
                if (!data)
                    return finish();
                const legacy = decode(new TextDecoder().decode(data)) as ScaleState;
                legacy.op = op ? decode(new TextDecoder().decode(op)) : undefined;
                // The adopted state and the migration row land together.
                storage.exec('BEGIN', []);
                try {
                    storage.exec('INSERT INTO wasmkeep_pusher_migration(id,step) VALUES(1,1) ON CONFLICT(id) DO UPDATE SET step=1', []);
                    this.save(legacy, true);
                }
                catch (e) {
                    try {
                        storage.exec('ROLLBACK', []);
                    }
                    catch { /* save rolled back already */ }
                    throw e;
                }
                alarms.setAlarm(BigInt(now + 1));
                return false;
            }
            const names = (this.load()?.children ?? []).map(c => c.name);
            const steps = Math.max(1, Math.ceil(names.length / 16));
            if (step <= steps)
                room.adopt(1, step === 1 ? this.options.directory : '', names.slice((step - 1) * 16, step * 16));
            else {
                room.adopt(2);
                return finish();
            }
            storage.execDurable('UPDATE wasmkeep_pusher_migration SET step=?1 WHERE id=1', [{ tag: 'integer', val: BigInt(step + 1) }]);
            alarms.setAlarm(BigInt(now + 1));
        }
        catch {
            // Every step repeats after an unknown outcome.
            alarms.setAlarm(BigInt(now + 2000));
        }
        return false;
    }
    private migrated = false;
}
