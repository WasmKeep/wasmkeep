/** Aggregation trees (ADR 0047), preview in 0.11. Deploy the release's
 * `tree.wasm` as the app's internal `leaf` class and again as its internal
 * `sum` class, beside `directory.wasm`. Deploy both batched. Only alarms call upward; request
 * handlers never call another actor.
 *
 * Reads are eventual. Plain adds can be lost with unreplicated writes;
 * sealed batches are replayable. Retrying an add can count it twice; the
 * client itself tries the next leaf once only when the first never ran the
 * add (its queue or its series were full). Saturation is per merge (signed
 * saturation is not associative). */
import * as storage from "wasmkeep:actor/storage@0.2.0";
import * as alarms from "wasmkeep:actor/alarms@0.2.0";
import * as wkActors from "wasmkeep:actor/actors@0.2.0";
import type { Value } from "wasmkeep:actor/types@0.2.0";
import type { ActorDefinition, ActorRequest, ActorResponse } from "./index";
import { call } from "./call";
import { ensure, fromStorage } from "./schema";
import { AGGREGATE } from "./forms";
import * as wkEnv from "wasmkeep:actor/env@0.2.0";
import * as life from "./life";
import * as directory from "./directory-client";
import { DirectoryError } from "./directory-state";
import { Reader, Writer, header, toBytes } from "./wire";
import {
    PREFIX, OUTBOX_SIZE, SEAL_SIZE, SEALS_PER_ALARM, AggregateError, invalid, makeConfig, parseRole, parentOf, accepts, newState, cloneState, add, sealAll, incoming, applyIncoming, sendBatches,
    confirmChildren, stalled, statsOf, flushPlan, nextAlarm, armAt, split, encodeApply, splitApply, decodeAck, encodeStats, encodeMeta, decodeMeta,
    decodeAdd, decodeSetup, decodeRead, decodeList, putTotal, leafAddress, directoryAddress, type Config, type ConfigOptions, type State, type Total, type Role, type Durable,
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

/** The tables of one node (every role has all of them; a role uses its
 * own). Throws when they are in a form this SDK does not read
 * (`wasmkeep_schema`).
 * @deprecated As `define`. */
export function init(): void {
    sql(() => {
        ensure(fromStorage(storage), AGGREGATE);
        for (const t of AGGREGATE.tables)
            storage.exec(t.ddl, []);
        life.init(fromStorage(storage));
    });
}
/** Before a batch is numbered: a node that was put back goes on from the clock. Its
 * parent has batches under the numbers that it gave since, and would skip new ones
 * under the same numbers as repeats. */
function countsOn(): void {
    sql(() => life.countsOn(fromStorage(storage), AGGREGATE.name, wkEnv.get(life.INCARNATION) ?? undefined, Date.now(), clock => {
        const s = newState();
        storage.exec("INSERT INTO wasmkeep_aggregate_meta (id,next_seq,confirm_wait,stats) VALUES (1,?1,0,?2) ON CONFLICT(id) DO UPDATE SET next_seq=max(next_seq,excluded.next_seq)", [integer(clock), blob(encodeMeta(s.stats, s.progress))]);
    }));
}

/** `SELECT series,count,sum` rows, read by position. */
function totalsOf(statement: string, params: Value[] = []): Map<string, Total> {
    const r = sql(() => storage.query(statement, params)), out = new Map<string, Total>();
    for (const [series, count, sum] of r.values)
        out.set(value(series, "text").val, { count: u64(count), sum: value(sum, "integer").val });
    return out;
}
/** What an event reads of its node's state; the meta row always. Each
 * event loads only what it uses (#728): an add the series it adds, a seal
 * the series it can seal. Root totals are unbounded: fetched by key or by
 * a SQL-limited page only. */
interface Parts {
    /** The pending series of these names, or the first in byte order up
     * to what a seal can take (and one more, to know some are left). */
    pending?: string[] | "seal";
    outbox?: boolean;
    children?: boolean;
}
function load(parts: Parts): State {
    const s = newState();
    const [meta] = rows("SELECT next_seq,confirm_wait,stats FROM wasmkeep_aggregate_meta WHERE id=1");
    if (meta) {
        s.nextSeq = u64(meta.next_seq);
        s.confirmWait = Number(u64(meta.confirm_wait));
        ({ stats: s.stats, progress: s.progress } = decodeMeta(value(meta.stats, "blob").val));
    }
    if (parts.outbox)
        for (const row of rows("SELECT seq,body FROM wasmkeep_aggregate_outbox ORDER BY seq"))
            s.outbox.set(u64(row.seq), value(row.body, "blob").val);
    if (parts.children)
        for (const row of rows("SELECT child,have,durable FROM wasmkeep_aggregate_children"))
            s.children.set(value(row.child, "text").val, { have: u64(row.have), durable: u64(row.durable) });
    if (parts.pending === "seal") {
        // The next names after the cursor, wrapping to the first (`sealOrder`).
        const want = Math.max(Math.min(OUTBOX_SIZE - s.outbox.size, SEALS_PER_ALARM), 0) * SEAL_SIZE + 1, cursor = string(s.progress.cursor);
        s.pending = totalsOf("SELECT series,count,sum FROM wasmkeep_aggregate_pending WHERE series>?1 ORDER BY series LIMIT ?2", [cursor, integer(BigInt(want))]);
        if (s.pending.size < want)
            for (const [k, t] of totalsOf("SELECT series,count,sum FROM wasmkeep_aggregate_pending WHERE series<=?1 ORDER BY series LIMIT ?2", [cursor, integer(BigInt(want - s.pending.size))]))
                s.pending.set(k, t);
    }
    else if (parts.pending)
        s.pending = keyed("pending", parts.pending);
    return s;
}
/** The rows of `table` (`pending` or `totals`) of these names. */
function keyed(table: string, names: string[]): Map<string, Total> {
    const totals = new Map<string, Total>();
    // Bound both the result size and the number of SQL bind parameters.
    for (let i = 0; i < names.length; i += 64) {
        const chunk = names.slice(i, i + 64);
        for (const [k, t] of totalsOf(`SELECT series,count,sum FROM wasmkeep_aggregate_${table} WHERE series IN (${chunk.map(() => "?").join(",")})`, chunk.map(string)))
            totals.set(k, t);
    }
    return totals;
}
const loadTotals = (names: string[]) => keyed("totals", names);
/** How many pending series this node holds that `held` does not. */
function others(held: Map<string, Total>): number {
    return Number(u64(rows("SELECT COUNT(*) AS n FROM wasmkeep_aggregate_pending")[0]?.n)) - held.size;
}
// Counts use all 64 bits of SQLite's integer, read back as unsigned.
// Arithmetic happens in the pure state, never in SQLite.
function saveRows(table: string, before: Map<string, Total>, after: Map<string, Total>): void {
    const gone = [...before.keys()].filter(k => !after.has(k));
    for (let i = 0; i < gone.length; i += 64) {
        const chunk = gone.slice(i, i + 64);
        storage.exec(`DELETE FROM wasmkeep_aggregate_${table} WHERE series IN (${chunk.map(() => "?").join(",")})`, chunk.map(string));
    }
    const changed: [string, Total][] = [];
    for (const [k, t] of after) {
        const old = before.get(k);
        if (!old || old.count !== t.count || old.sum !== t.sum)
            changed.push([k, t]);
    }
    // One statement for up to 64 rows: a host call per series cost a root's
    // apply more than its arithmetic (#728).
    for (let i = 0; i < changed.length; i += 64) {
        const chunk = changed.slice(i, i + 64), params: Value[] = [];
        for (const [k, t] of chunk)
            params.push(string(k), asI64(t.count), integer(t.sum));
        storage.exec(`INSERT INTO wasmkeep_aggregate_${table} (series,count,sum) VALUES ${chunk.map(() => "(?,?,?)").join(",")} ON CONFLICT(series) DO UPDATE SET count=excluded.count,sum=excluded.sum`, params);
    }
}
function save(before: State, after: State): void {
    saveRows("pending", before.pending, after.pending);
    saveRows("totals", before.totals, after.totals);
    for (const seq of before.outbox.keys())
        if (!after.outbox.has(seq))
            storage.exec("DELETE FROM wasmkeep_aggregate_outbox WHERE seq=?1", [asI64(seq)]);
    // A sealed batch never changes: a row is written once, when it appears.
    for (const [seq, body] of after.outbox)
        if (!before.outbox.has(seq))
            storage.exec("INSERT INTO wasmkeep_aggregate_outbox (seq,body) VALUES (?1,?2)", [asI64(seq), blob(body)]);
    for (const [child, ack] of after.children) {
        const old = before.children.get(child);
        if (old && old.have === ack.have && old.durable === ack.durable)
            continue;
        storage.exec("INSERT INTO wasmkeep_aggregate_children (child,have,durable) VALUES (?1,?2,?3) ON CONFLICT(child) DO UPDATE SET have=excluded.have,durable=excluded.durable", [string(child), asI64(ack.have), asI64(ack.durable)]);
    }
    storage.exec("INSERT INTO wasmkeep_aggregate_meta (id,next_seq,confirm_wait,stats) VALUES (1,?1,?2,?3) ON CONFLICT(id) DO UPDATE SET next_seq=excluded.next_seq,confirm_wait=excluded.confirm_wait,stats=excluded.stats", [asI64(after.nextSeq), integer(BigInt(after.confirmWait)), blob(encodeMeta(after.stats, after.progress))]);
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
    const at = armAt(sql(() => alarms.getAlarm()), Date.now(), c);
    if (at !== undefined)
        alarms.setAlarm(BigInt(at));
}

function serve(c: Config, role: Role, tree: string, tenant: string, caller: string, op: string, body: Uint8Array): { status: number; body: Uint8Array } {
    if (op === "apply" && !accepts(c, tree, role, tenant, caller))
        throw new AggregateError("forbidden");
    switch (true) {
        case (op === "add" || op === "add-durable") && role.kind === "leaf": {
            // Only the series this add touches (#728), as a root reads its totals.
            const amounts = decodeAdd(body), before = load({ pending: [...new Set(amounts.map(([k]) => k))] }), s = cloneState(before);
            const fresh = amounts.some(([k]) => !before.pending.has(k));
            add(s, amounts, fresh ? others(before.pending) : 0);
            arm(c);
            persist(before, s, op === "add-durable");
            return { status: 204, body: new Uint8Array() };
        }
        case op === "apply" && role.kind !== "leaf": {
            const batches = splitApply(body), before = load({ children: true });
            // Each batch this node has not applied is decoded once; the others not at all.
            const decoded = incoming(before, caller, batches), names = new Set<string>();
            for (const rows of decoded.values())
                for (const k of rows?.keys() ?? [])
                    names.add(k);
            let rest = 0;
            if (role.kind === "root")
                before.totals = loadTotals([...names]);
            else {
                before.pending = keyed("pending", [...names]);
                rest = names.size > 0 ? others(before.pending) : 0;
            }
            const s = cloneState(before);
            const ack = applyIncoming(s, caller, decoded, role.kind === "root", rest);
            arm(c);
            persist(before, s, false);
            return { status: 200, body: new Writer().u64(ack.have).u64(ack.durable).finish() };
        }
        default:
            return serveRoot(role, op, body);
    }
}
function serveRoot(role: Role, op: string, body: Uint8Array): { status: number; body: Uint8Array } {
    const before = load({ children: op === "stats" }), s = cloneState(before);
    switch (true) {
        case op === "setup" && role.kind === "root": {
            const n = decodeSetup(body);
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
            const names = decodeRead(body);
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
            const [prefix, after, n] = decodeList(body);
            // BINARY order matches byte order; substr treats %, _ and non-ASCII prefixes literally, unlike LIKE.
            const found = totalsOf("SELECT series,count,sum FROM wasmkeep_aggregate_totals WHERE series>=?1 AND series>?2 AND substr(series,1,length(?1))=?1 ORDER BY series LIMIT ?3", [string(prefix), string(after), integer(n + 1n)]);
            const page = [...found].slice(0, Number(n)), w = new Writer().u64(found.size > Number(n) ? 1 : 0).u64(page.length);
            for (const [name, t] of page) {
                w.bytes(toBytes(name));
                putTotal(w, t);
            }
            return { status: 200, body: w.finish() };
        }
        case op === "stats" && role.kind === "root": {
            // A stats request has no fields: any body is a later version's, and ignored.
            const stats = statsOf(s, true);
            stats.series = u64(rows("SELECT COUNT(*) AS n FROM wasmkeep_aggregate_totals")[0]?.n);
            return { status: 200, body: encodeStats(stats) };
        }
        default:
            return invalid();
    }
}

/** Serves only local database operations. Requires a trusted inside caller.
 * @deprecated As `define`. */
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

/** Sends the outbox to `parent` one new batch per apply call, oldest
 * first (`nextApply`), so one apply costs the parent one batch at most
 * (#728). Stops at the first call that fails: a later batch must never
 * reach the parent before an earlier one. Whether a call failed. */
function send(parent: string, s: State): boolean {
    return sendBatches(s, batches => {
        try {
            const result = call(parent, "POST", PREFIX + "apply", [], encodeApply(batches));
            return "reply" in result && result.reply.status === 200 ? decodeAck(result.reply.body) : undefined;
        }
        catch {
            return undefined;
        }
    }, Date.now()).failed;
}
/** Logs, at most once a minute, that `parent` has stopped taking this
 * node's batches (`stalled`). Nothing is lost meanwhile: the batches stay
 * in the outbox and the adds in pending. */
function warnIfStalled(c: Config, parent: string, s: State, now: number): void {
    if (!stalled(s, c, now) || now - s.progress.warnedAt < 60_000)
        return;
    s.progress.warnedAt = now;
    const since = s.progress.progressAt > 0 ? `${Math.round((now - s.progress.progressAt) / 1000)} s` : "a while";
    console.error(`aggregate: ${parent} has confirmed no batch of this node for ${since} (${s.outbox.size} waiting, ${s.progress.failedSends} sends failed in a row); a parent over its CPU budget shows in wasmkeep_cpu_budget_exceeded_total`);
}

/** Establishes durability before any upward send. A timed-out durable point
 * retries in 50 ms; other storage errors propagate to the host's alarm retry.
 * `afterDurable` is for tests: it runs right after a successful durable
 * point, before any child is confirmed or anything is sent.
 * @deprecated As `define`. */
export function alarm(c: Config, afterDurable?: () => void): void {
    const a = wkActors.selfAddress();
    const { tree, role } = parseRole(c, a.class, a.name);
    const parent = parentOf(c, tree, role);
    if (parent !== undefined)
        countsOn();
    const before = load({ pending: "seal", outbox: true, children: true }), s = cloneState(before);
    let plan = flushPlan(s, parent !== undefined, "ready", Date.now());
    if ((plan.seal && s.outbox.size === 0) || (s.outbox.size > 0 && s.progress.progressAt === 0))
        // The wait for a confirmation starts with the first batch, or now
        // for batches a 0.16.0 node left (it kept no time).
        s.progress.progressAt = Date.now();
    // One batch of at most 128 series under one durable point (#728).
    const sealed = plan.seal ? sealAll(s) > 0 : false;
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
        catch (e) {
            console.error(`aggregate: setup of ${tree} failed: ${e instanceof Error ? e.message : String(e)}`);
            failed = true;
        }
    }
    const waiting = s.outbox.size;
    if (plan.send && parent !== undefined)
        failed = send(parent, s) || failed;
    if (parent !== undefined)
        warnIfStalled(c, parent, s, Date.now());
    const at = nextAlarm(s, c, Date.now(), failed, sealed, s.outbox.size < waiting);
    if (at !== undefined)
        alarms.setAlarm(BigInt(at));
    persist(beforeSend, s, false);
}

/** @deprecated As `define`. */
export interface DefineOptions extends ConfigOptions {
}
/** One node of a tree; deploy it as the leaf class and as the sum class.
 *
 * @deprecated Goes in 0.22: deploy the release's `tree.wasm` as both classes. It goes
 * on with what their databases hold, and `Client` stays as it is. `flushEveryMs` is
 * `FLUSH_EVERY_MS` in the configuration of both. */
export function define(options: DefineOptions = {}): ActorDefinition {
    const c = makeConfig(options);
    return { init, fetch: req => handle(c, req), alarm: () => alarm(c) };
}
