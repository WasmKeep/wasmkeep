/** Aggregation trees (ADR 0047), preview in 0.11. Export `define()` as the
 * app's internal `leaf` class and again as its internal `sum` class, beside
 * a directory class. Deploy both batched. Only alarms call upward; request
 * handlers never call another actor.
 *
 * Reads are eventual. Plain adds can be lost with unreplicated writes;
 * sealed batches are replayable. Retrying an add can count it twice.
 * Saturation is per merge (signed saturation is not associative). */
import * as storage from "wasmkeep:actor/storage@0.2.0";
import * as alarms from "wasmkeep:actor/alarms@0.2.0";
import * as wkActors from "wasmkeep:actor/actors@0.2.0";
import type { Value } from "wasmkeep:actor/types@0.2.0";
import type { ActorDefinition, ActorRequest, ActorResponse } from "./index";
import { call } from "./call";
import { ensure, fromStorage, type Pattern } from "./schema";
import * as directory from "./directory-client";
import { DirectoryError } from "./directory-state";
import { Reader, Writer, header, toBytes } from "./wire";
import {
    PREFIX, AggregateError, invalid, makeConfig, parseRole, parentOf, accepts, newState, cloneState, add, seal, apply, confirmChildren, acknowledge,
    statsOf, flushPlan, nextAlarm, split, encodeApply, decodeApply, decodeAck, decodeBatch, encodeStats, decodeStats, number, text, end, seriesOk,
    putTotal, leafAddress, directoryAddress, fromBits, type Config, type ConfigOptions, type State, type Total, type Role, type Durable,
} from "./aggregate-state";
export { Client, type Route, type ClientOptions, type Page } from "./aggregate-client";
export { AggregateError, makeConfig, type Config, type ConfigOptions, type Total, type Stats, type ErrorKind } from "./aggregate-state";

const integer = (val: bigint): Value => ({ tag: "integer", val });
const string = (val: string): Value => ({ tag: "text", val });
const blob = (val: Uint8Array): Value => ({ tag: "blob", val });
/** The u64 held in SQLite's signed integer, bit for bit. */
const asI64 = (v: bigint) => integer(BigInt.asIntN(64, v));
const storageFailure = (e: unknown): AggregateError => {
    const p = (e as { payload?: { message?: string } }).payload;
    return new AggregateError("storage", p?.message ?? (e instanceof Error ? e.message : String(e)));
};
function sql<T>(f: () => T): T {
    try {
        return f();
    }
    catch (e) {
        if (e instanceof AggregateError)
            throw e;
        throw storageFailure(e);
    }
}
type Row = Record<string, Value>;
function rows(statement: string, params: Value[] = []): Row[] {
    const r = sql(() => storage.query(statement, params));
    return r.values.map(values => Object.fromEntries(r.columns.map((c, i) => [c, values[i]])));
}
function value<T extends Value["tag"]>(v: Value | undefined, tag: T): Extract<Value, { tag: T }> {
    if (v?.tag !== tag)
        throw new AggregateError("storage", "invalid aggregation state");
    return v as Extract<Value, { tag: T }>;
}
const u64 = (v: Value | undefined) => BigInt.asUintN(64, value(v, "integer").val);

const SERIES: readonly (readonly [string, string])[] = [["series", "TEXT"], ["count", "INTEGER"], ["sum", "INTEGER"]];
/** A node's tables, in the form `wasmkeep_schema` names. */
export const PATTERN: Pattern = {
    name: "aggregate",
    version: 1,
    tables: [
        ...["pending", "totals"].map(table => ({
            name: `wasmkeep_aggregate_${table}`,
            ddl: `CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_${table} (series TEXT PRIMARY KEY,count INTEGER NOT NULL,sum INTEGER NOT NULL)`,
            columns: SERIES,
        })),
        {
            name: "wasmkeep_aggregate_outbox",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_outbox (seq INTEGER PRIMARY KEY,body BLOB NOT NULL)",
            columns: [["seq", "INTEGER"], ["body", "BLOB"]],
        },
        {
            name: "wasmkeep_aggregate_children",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_children (child TEXT PRIMARY KEY,have INTEGER NOT NULL,durable INTEGER NOT NULL)",
            columns: [["child", "TEXT"], ["have", "INTEGER"], ["durable", "INTEGER"]],
        },
        {
            name: "wasmkeep_aggregate_meta",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_aggregate_meta (id INTEGER PRIMARY KEY CHECK(id=1),next_seq INTEGER NOT NULL,confirm_wait INTEGER NOT NULL,stats BLOB NOT NULL)",
            columns: [["id", "INTEGER"], ["next_seq", "INTEGER"], ["confirm_wait", "INTEGER"], ["stats", "BLOB"]],
        },
    ],
};
/** The tables of one node (every role has all of them; a role uses its
 * own). Throws when they are in a form this SDK does not read
 * (`wasmkeep_schema`). */
export function init(): void {
    sql(() => {
        ensure(fromStorage(storage), PATTERN);
        for (const t of PATTERN.tables)
            storage.exec(t.ddl, []);
    });
}

function rowTotals(r: Row[]): Map<string, Total> {
    return new Map(r.map(row => [value(row.series, "text").val, { count: u64(row.count), sum: value(row.sum, "integer").val }]));
}
/** Pending is capped by MAX_SERIES. Root totals are unbounded: fetched by key or by a SQL-limited page, never by this loader. */
function load(): State {
    const s = newState();
    s.pending = rowTotals(rows("SELECT series,count,sum FROM wasmkeep_aggregate_pending"));
    for (const row of rows("SELECT seq,body FROM wasmkeep_aggregate_outbox ORDER BY seq"))
        s.outbox.set(u64(row.seq), value(row.body, "blob").val);
    for (const row of rows("SELECT child,have,durable FROM wasmkeep_aggregate_children"))
        s.children.set(value(row.child, "text").val, { have: u64(row.have), durable: u64(row.durable) });
    const [meta] = rows("SELECT next_seq,confirm_wait,stats FROM wasmkeep_aggregate_meta WHERE id=1");
    if (meta) {
        s.nextSeq = u64(meta.next_seq);
        s.confirmWait = Number(u64(meta.confirm_wait));
        s.stats = decodeStats(value(meta.stats, "blob").val);
    }
    return s;
}
function loadTotals(names: string[]): Map<string, Total> {
    const totals = new Map<string, Total>();
    // Bound both the result size and the number of SQL bind parameters.
    for (let i = 0; i < names.length; i += 64) {
        const chunk = names.slice(i, i + 64);
        for (const [k, t] of rowTotals(rows(`SELECT series,count,sum FROM wasmkeep_aggregate_totals WHERE series IN (${chunk.map(() => "?").join(",")})`, chunk.map(string))))
            totals.set(k, t);
    }
    return totals;
}
// Counts use all 64 bits of SQLite's integer, read back as unsigned.
// Arithmetic happens in the pure state, never in SQLite.
function saveRows(table: string, before: Map<string, Total>, after: Map<string, Total>): void {
    for (const k of before.keys())
        if (!after.has(k))
            storage.exec(`DELETE FROM wasmkeep_aggregate_${table} WHERE series=?1`, [string(k)]);
    for (const [k, t] of after) {
        const old = before.get(k);
        if (old && old.count === t.count && old.sum === t.sum)
            continue;
        storage.exec(`INSERT INTO wasmkeep_aggregate_${table} (series,count,sum) VALUES (?1,?2,?3) ON CONFLICT(series) DO UPDATE SET count=excluded.count,sum=excluded.sum`, [string(k), asI64(t.count), integer(t.sum)]);
    }
}
const same = (a: Uint8Array | undefined, b: Uint8Array) => a !== undefined && a.length === b.length && a.every((x, i) => x === b[i]);
function save(before: State, after: State): void {
    saveRows("pending", before.pending, after.pending);
    saveRows("totals", before.totals, after.totals);
    for (const seq of before.outbox.keys())
        if (!after.outbox.has(seq))
            storage.exec("DELETE FROM wasmkeep_aggregate_outbox WHERE seq=?1", [asI64(seq)]);
    for (const [seq, body] of after.outbox)
        if (!same(before.outbox.get(seq), body))
            storage.exec("INSERT INTO wasmkeep_aggregate_outbox (seq,body) VALUES (?1,?2)", [asI64(seq), blob(body)]);
    for (const [child, ack] of after.children) {
        const old = before.children.get(child);
        if (old && old.have === ack.have && old.durable === ack.durable)
            continue;
        storage.exec("INSERT INTO wasmkeep_aggregate_children (child,have,durable) VALUES (?1,?2,?3) ON CONFLICT(child) DO UPDATE SET have=excluded.have,durable=excluded.durable", [string(child), asI64(ack.have), asI64(ack.durable)]);
    }
    storage.exec("INSERT INTO wasmkeep_aggregate_meta (id,next_seq,confirm_wait,stats) VALUES (1,?1,?2,?3) ON CONFLICT(id) DO UPDATE SET next_seq=excluded.next_seq,confirm_wait=excluded.confirm_wait,stats=excluded.stats", [asI64(after.nextSeq), integer(BigInt(after.confirmWait)), blob(encodeStats(after.stats))]);
}
function persist(before: State, after: State, durable: boolean): void {
    sql(() => {
        storage.exec("BEGIN", []);
        try {
            save(before, after);
            if (durable)
                storage.execDurable("COMMIT", []);
            else
                storage.exec("COMMIT", []);
        }
        catch (e) {
            try {
                storage.exec("ROLLBACK", []);
            }
            catch { /* The commit may already have applied. */ }
            throw e;
        }
    });
}
function arm(c: Config): void {
    if (sql(() => alarms.getAlarm()) == null)
        alarms.setAlarm(BigInt(Date.now() + c.flushEveryMs));
}

function serve(c: Config, role: Role, tree: string, tenant: string, caller: string, op: string, body: Uint8Array): { status: number; body: Uint8Array } {
    const r = new Reader(body);
    if (op === "apply" && !accepts(c, tree, role, tenant, caller))
        throw new AggregateError("forbidden");
    const before = load(), s = cloneState(before);
    switch (true) {
        case (op === "add" || op === "add-durable") && role.kind === "leaf": {
            const n = number(r);
            if (n === 0n || n > 64n)
                invalid();
            const amounts: [string, bigint][] = [];
            for (let i = 0n; i < n; i++)
                amounts.push([text(r), fromBits(number(r))]);
            end(r);
            add(s, amounts);
            arm(c);
            persist(before, s, op === "add-durable");
            return { status: 204, body: new Uint8Array() };
        }
        case op === "apply" && role.kind !== "leaf": {
            const batches = decodeApply(body);
            if (role.kind === "root") {
                const have = s.children.get(caller)?.have ?? 0n, names = new Set<string>();
                for (const [seq, b] of batches)
                    if (seq > have)
                        for (const k of decodeBatch(b).keys())
                            names.add(k);
                before.totals = loadTotals([...names]);
                s.totals = new Map([...before.totals].map(([k, t]) => [k, { ...t }]));
            }
            const ack = apply(s, caller, batches, role.kind === "root");
            arm(c);
            persist(before, s, false);
            return { status: 200, body: new Writer().u64(ack.have).u64(ack.durable).finish() };
        }
        case op === "setup" && role.kind === "root": {
            const n = number(r);
            end(r);
            if (n < 1n || n > 4096n)
                invalid();
            const known = s.stats.wanted > s.stats.reached ? s.stats.wanted : s.stats.reached;
            if (n < known)
                throw new AggregateError("conflict");
            s.stats.wanted = n;
            alarms.setAlarm(BigInt(Date.now()));
            persist(before, s, true);
            return { status: 200, body: new Uint8Array() };
        }
        case op === "read" && role.kind === "root": {
            const n = number(r);
            if (n > 1024n)
                invalid();
            const names: string[] = [];
            for (let i = 0n; i < n; i++) {
                const name = text(r);
                if (!seriesOk(name))
                    invalid();
                names.push(name);
            }
            end(r);
            const totals = loadTotals(names), w = new Writer();
            for (const name of names) {
                const t = totals.get(name);
                if (t) {
                    w.u64(1);
                    putTotal(w, t);
                }
                else
                    w.u64(0);
            }
            return { status: 200, body: w.finish() };
        }
        case op === "list" && role.kind === "root": {
            const prefix = text(r), after = text(r), n = number(r);
            end(r);
            if (toBytes(prefix).length > 128 || /[\x00-\x1f\x7f-\x9f]/.test(prefix) || (after !== "" && !seriesOk(after)) || n < 1n || n > 1024n)
                invalid();
            // BINARY order matches byte order; substr treats %, _ and non-ASCII prefixes literally, unlike LIKE.
            const found = rowTotals(rows("SELECT series,count,sum FROM wasmkeep_aggregate_totals WHERE series>=?1 AND series>?2 AND substr(series,1,length(?1))=?1 ORDER BY series LIMIT ?3", [string(prefix), string(after), integer(n + 1n)]));
            const page = [...found].slice(0, Number(n)), w = new Writer().u64(found.size > Number(n) ? 1 : 0).u64(page.length);
            for (const [name, t] of page) {
                w.bytes(toBytes(name));
                putTotal(w, t);
            }
            return { status: 200, body: w.finish() };
        }
        case op === "stats" && role.kind === "root": {
            end(r);
            const stats = statsOf(s, true);
            stats.series = u64(rows("SELECT COUNT(*) AS n FROM wasmkeep_aggregate_totals")[0]?.n);
            return { status: 200, body: encodeStats(stats) };
        }
        default:
            return invalid();
    }
}

/** Serves only local database operations. Requires a trusted inside caller. */
export function handle(c: Config, req: ActorRequest): ActorResponse {
    let status: number, body: Uint8Array | string;
    try {
        const a = wkActors.selfAddress();
        const { tree, role } = parseRole(c, a.class, a.name);
        const caller = header(req.headers, "x-wasmkeep-caller");
        if (!caller)
            throw new AggregateError("forbidden");
        if (req.method !== "POST" || !req.path.startsWith(PREFIX))
            invalid();
        const input = req.bytes(1024 * 1024);
        if (input === undefined)
            invalid();
        ({ status, body } = serve(c, role, tree, a.tenant, caller, req.path.slice(PREFIX.length), input));
    }
    catch (e) {
        if (!(e instanceof AggregateError)) {
            console.error(`aggregate: ${e instanceof Error ? e.message : String(e)}`);
            return { status: 500, body: "aggregate failure" };
        }
        if (e.kind === "full")
            alarms.setAlarm(BigInt(Date.now()));
        status = { full: 503, forbidden: 403, conflict: 409, invalid: 400, storage: 500, call: 500 }[e.kind];
        body = e.message;
    }
    return { status, headers: { "content-type": "application/octet-stream" }, body };
}

function shape(c: Config, tree: string, s: State): void {
    if (s.stats.reached >= s.stats.wanted)
        return;
    const dir = new directory.Client(directoryAddress(c, tree));
    let map;
    try {
        map = dir.entries();
    }
    catch (e) {
        if (!(e instanceof DirectoryError && e.status === 404))
            throw e;
        map = dir.create(leafAddress(c, tree, 0));
    }
    s.stats.reached = BigInt(map.entries.length);
    if (s.stats.reached < s.stats.wanted) {
        map = dir.change(split(c, tree, map));
        s.stats.reached = BigInt(map.entries.length);
    }
}

/** Establishes durability before any upward send. A timed-out durable point
 * retries in 50 ms; other storage errors propagate to the host's alarm retry.
 * `afterDurable` is for tests: it runs right after a successful durable
 * point, before any child is confirmed or anything is sent. */
export function alarm(c: Config, afterDurable?: () => void): void {
    const a = wkActors.selfAddress();
    const { tree, role } = parseRole(c, a.class, a.name);
    const parent = parentOf(c, tree, role);
    const before = load(), s = cloneState(before);
    let plan = flushPlan(s, parent !== undefined, "ready", Date.now());
    const sealed = plan.seal ? seal(s) : false;
    let failure: unknown, outcome: Durable = "ready";
    try {
        if (sealed)
            persist(before, s, true);
        else
            sql(() => storage.flush());
    }
    catch (e) {
        failure = e;
        outcome = e instanceof AggregateError && e.message.includes("not durable: still uploading") ? "uploading" : "stopped";
    }
    plan = flushPlan(s, parent !== undefined, outcome, Date.now());
    if (plan.retry !== undefined) {
        alarms.setAlarm(BigInt(plan.retry));
        return;
    }
    if (plan.stopped)
        throw failure;
    afterDurable?.();
    // No event can run between the durable point and this plain update.
    const durableState = cloneState(s);
    confirmChildren(s);
    persist(durableState, s, false);
    const beforeSend = cloneState(s);
    let failed = false;
    if (role.kind === "root") {
        try {
            shape(c, tree, s);
        }
        catch {
            failed = true;
        }
    }
    if (plan.send && parent !== undefined) {
        try {
            const result = call(parent, "POST", PREFIX + "apply", [], encodeApply(s.outbox));
            if ("reply" in result && result.reply.status === 200)
                acknowledge(s, decodeAck(result.reply.body));
            else
                failed = true;
        }
        catch {
            failed = true;
        }
    }
    const at = nextAlarm(s, c, Date.now(), failed, sealed);
    if (at !== undefined)
        alarms.setAlarm(BigInt(at));
    persist(beforeSend, s, false);
}

export interface DefineOptions extends ConfigOptions {
}
/** One node of a tree; deploy it as the leaf class and as the sum class. */
export function define(options: DefineOptions = {}): ActorDefinition {
    const c = makeConfig(options);
    return { init, fetch: req => handle(c, req), alarm: () => alarm(c) };
}
