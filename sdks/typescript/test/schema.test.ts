// The form of the SDK's own tables (`wasmkeep_schema`, #480): the forms
// this SDK declares are the shared fixture's (conformance/schema), the
// Rust SDK's tests check the same file, and a database of 0.14.0 (no
// record) opens with no write while a later or another SDK's form is
// refused.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import type { Value } from "wasmkeep:actor/types@0.2.0";
import { ensure, RECORD, SchemaError, workflowValues, type Pattern, type Sql } from "../src/schema";
import * as forms from "../src/forms";
import { WORKFLOW } from "../src/forms";
import { init as workflowInit } from "../src/workflow";
// The modules the package exports as namespaces (src/index.ts), except
// `http` and `queue`, which import no form.
import * as dbNs from "../src/db";
import * as shardNs from "../src/shard";
import * as directoryNs from "../src/directory";
import * as aggregateNs from "../src/aggregate";
import * as broadcastNs from "../src/broadcast";
import * as kvNs from "../src/kv";
import * as workflowNs from "../src/workflow";
import * as stub from "./directory-storage-stub";

const PATTERNS: Pattern[] = [WORKFLOW];
/** Another pattern, for what a workflow's does not show. */
const NOTE: Pattern = { name: "note", version: 1, tables: [{ name: "note", ddl: "CREATE TABLE IF NOT EXISTS note (id INTEGER PRIMARY KEY, said TEXT NOT NULL)", columns: [["id", "INTEGER"], ["said", "TEXT"]] }] };

type Columns = [string, string][];
interface Form { pattern: string; version: number; sdks: string[]; tables: { table: string; columns: Columns; added?: Columns }[] }
const fixture = JSON.parse(readFileSync("../../conformance/schema/patterns.json", "utf8")) as { record: { table: string; columns: Columns }; patterns: Form[] };
const listed = (sdk: string) => fixture.patterns.filter(p => p.sdks.includes(sdk)).map(p => ({ pattern: p.pattern, version: p.version, tables: p.tables }));
const declared = (p: Pattern) => ({ pattern: p.name, version: p.version, tables: p.tables.map(t => ({ table: t.name, columns: t.columns.map(([c, ty]) => [c, ty]) })) });
const byName = <T extends { pattern: string }>(a: T, b: T) => a.pattern.localeCompare(b.pattern);

/** A database on node:sqlite, counting its changes. */
class Db implements Sql {
    db = new DatabaseSync(":memory:");
    exec(sql: string, params: Value[]) { this.db.prepare(sql).run(...params.map(v => (v.tag === "null" ? null : v.val) as never)); }
    query(sql: string, params: Value[]): Value[][] {
        return this.db.prepare(sql).all(...params.map(v => (v.tag === "null" ? null : v.val) as never)).map(r => Object.values(r).map((v): Value =>
            v === null ? { tag: "null" } : typeof v === "bigint" ? { tag: "integer", val: v } : typeof v === "number" ? (Number.isInteger(v) ? { tag: "integer", val: BigInt(v) } : { tag: "real", val: v }) :
                typeof v === "string" ? { tag: "text", val: v } : { tag: "blob", val: new Uint8Array(v as Uint8Array) }));
    }
    changes(): number { return Number(this.db.prepare("SELECT total_changes() AS n").all()[0].n); }
    tables(): string[] { return this.db.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").all().map(r => String(r.name)); }
    info(table: string): Columns { return this.db.prepare("SELECT name, type FROM pragma_table_info(?) ORDER BY cid").all(table).map(r => [String(r.name), String(r.type)]); }
    create(p: Pattern) { for (const t of p.tables) this.db.exec(t.ddl); }
    record(pattern: string): unknown { return this.db.prepare("SELECT version FROM wasmkeep_schema WHERE pattern = ?").all(pattern)[0]?.version; }
}

test("the declared forms are the shared fixture's", () => {
    assert.deepEqual(PATTERNS.map(declared).sort(byName), listed("typescript").sort(byName));
    const db = new Db();
    db.db.exec(RECORD);
    assert.equal(fixture.record.table, "wasmkeep_schema");
    assert.deepEqual(db.info("wasmkeep_schema"), fixture.record.columns);
});

test("every form is checked here, and none is in the package's exports", () => {
    const all = Object.values(forms).filter((v): v is Pattern => typeof v === "object" && v !== null && "tables" in v);
    assert.deepEqual(new Set(all), new Set(PATTERNS));
    const seen = new Set<unknown>();
    const walk = (v: unknown, depth: number) => {
        if (depth > 3 || v === null || typeof v !== "object" || seen.has(v))
            return;
        seen.add(v);
        assert(!all.includes(v as Pattern), "a form is exported");
        for (const k of Object.keys(v))
            walk((v as Record<string, unknown>)[k], depth + 1);
    };
    walk({ dbNs, shardNs, directoryNs, aggregateNs, broadcastNs, kvNs, workflowNs }, 0);
});

test("each statement declares its listed columns", () => {
    const db = new Db();
    for (const p of PATTERNS)
        for (const t of p.tables) {
            assert(t.ddl.startsWith(`CREATE TABLE IF NOT EXISTS ${t.name}`), t.name);
            db.db.exec(t.ddl);
            assert.deepEqual(db.info(t.name), t.columns.map(([c, ty]) => [c, ty]), t.name);
        }
});

test("a database of 0.14.0 opens with no write", () => {
    const db = new Db();
    for (const p of PATTERNS)
        db.create(p);
    db.db.exec("INSERT INTO wasmkeep_wf_event (name, payload, received_at) VALUES ('x', x'00', 1)");
    const before = [db.changes(), db.tables()];
    for (const p of PATTERNS)
        ensure(db, p);
    assert.deepEqual([db.changes(), db.tables()], before);
    assert(!db.tables().includes("wasmkeep_schema"));
});

test("a new database records each form once", () => {
    const db = new Db();
    for (const p of PATTERNS) {
        ensure(db, p);
        db.create(p);
        assert.equal(db.record(p.name), p.version);
    }
    const before = db.changes();
    for (const p of PATTERNS)
        ensure(db, p);
    assert.equal(db.changes(), before);
});

test("a later form is refused", () => {
    for (const tables of [false, true]) {
        const db = new Db();
        if (tables)
            db.create(WORKFLOW);
        db.db.exec(RECORD);
        db.db.exec("INSERT INTO wasmkeep_schema (pattern, version) VALUES ('workflow', 2)");
        const before = db.changes();
        assert.throws(() => ensure(db, WORKFLOW), e => e instanceof SchemaError && /workflow/.test(e.message) && /form 2/.test(e.message) && /form 1 at most/.test(e.message));
        assert.equal(db.changes(), before);
        ensure(db, NOTE);
    }
});

test("an unreadable form is refused", () => {
    // ('2' would be stored as the integer 2: the column's affinity.)
    for (const v of ["0", "-1", "'one'", "1.5", "x'01'"]) {
        const db = new Db();
        db.db.exec(RECORD);
        db.db.exec(`INSERT INTO wasmkeep_schema (pattern, version) VALUES ('note', ${v})`);
        assert.throws(() => ensure(db, NOTE), e => e instanceof SchemaError && /not one this SDK knows/.test(e.message), v);
    }
});

test("a table that another SDK wrote in its own form is refused", () => {
    // A class deployed with one SDK, then with another: read as this one's, it
    // would have no state, and be written over.
    for (const recorded of [false, true]) {
        const db = new Db();
        db.db.exec("CREATE TABLE note (id INTEGER PRIMARY KEY, said BLOB NOT NULL)");
        if (recorded) {
            db.db.exec(RECORD);
            db.db.exec("INSERT INTO wasmkeep_schema (pattern, version) VALUES ('note', 1)");
        }
        assert.throws(() => ensure(db, NOTE), e => e instanceof SchemaError && /written by another SDK/.test(e.message) && /note\.said is declared BLOB/.test(e.message));
    }
});

test("a table of the same form with more or fewer columns opens", () => {
    const db = new Db();
    db.db.exec("CREATE TABLE wasmkeep_wf_event (seq INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)");
    db.db.exec("CREATE TABLE note (id INTEGER PRIMARY KEY, extra TEXT)");
    const before = db.changes();
    ensure(db, WORKFLOW);
    ensure(db, NOTE);
    assert.equal(db.changes(), before);
});

test("every form opens with columns added to it", () => {
    // One that a later release added, or will: an SDK that does not know it
    // opens the table, and writes nothing.
    for (const form of fixture.patterns.filter(p => p.sdks.includes("typescript"))) {
        const p = PATTERNS.find(q => q.name === form.pattern)!;
        const db = new Db();
        db.create(p);
        for (const t of form.tables)
            for (const [column, type] of [...(t.added ?? []), ["of_a_later_release", "INTEGER"]])
                db.db.exec(`ALTER TABLE ${t.table} ADD COLUMN ${column} ${type} NOT NULL DEFAULT 0`);
        const before = db.changes();
        ensure(db, p);
        assert.equal(db.changes(), before);
    }
});

test("a database of 0.25.0 keeps its tables, and 0.25.0 can write to ours", () => {
    // The Rust SDK's test holds every form to this; the workflow's is made by both.
    const released = JSON.parse(readFileSync("../../conformance/schema/tables-0.25.0.json", "utf8")) as { record: string; patterns: { pattern: string; version: number; tables: string[] }[] };
    assert.equal(released.record, RECORD);
    for (const p of PATTERNS) {
        const old = released.patterns.find(q => q.pattern === p.name && q.version === p.version)!;
        const [theirs, ours] = [new Db(), new Db()];
        for (const ddl of old.tables)
            theirs.db.exec(ddl);
        const columns = (db: Db, t: string) => db.db.prepare("SELECT name, type, \"notnull\" = 1 AND dflt_value IS NULL AND pk = 0 AS needed, pk FROM pragma_table_info(?)").all(t).map(r => ({ ...r }));
        const before = theirs.tables().map(t => [t, columns(theirs, t)] as const);
        ensure(theirs, p);
        theirs.create(p);
        ours.create(p);
        for (const [t, had] of before) {
            assert.deepEqual(columns(theirs, t), had);
            const now = columns(ours, t);
            for (const c of had)
                assert.deepEqual(now.find(n => n.name === c.name), c);
            assert(now.every(n => n.needed === 0 || had.some(c => c.name === n.name)), t);
        }
    }
});

test("an instance opens only with the SDK of its values", () => {
    type Marks = [string, number][] | null;
    const { cases } = JSON.parse(readFileSync("../../conformance/schema/workflow-values.json", "utf8")) as {
        cases: { name: string; before: Marks; instance: boolean; typescript: Marks | "refuses" }[];
    };
    assert.equal(cases.length, 10);
    const marks = (db: Db): Marks =>
        db.tables().includes("wasmkeep_schema")
            ? db.db.prepare("SELECT pattern, version FROM wasmkeep_schema WHERE pattern LIKE 'workflow.values.%' ORDER BY pattern").all().map(r => [String(r.pattern), Number(r.version)])
            : null;
    for (const c of cases) {
        const db = new Db();
        db.create(WORKFLOW);
        if (c.before) {
            db.db.exec(RECORD);
            for (const row of c.before)
                db.db.prepare("INSERT INTO wasmkeep_schema VALUES (?, ?)").run(...row);
        }
        if (c.instance)
            db.db.exec("INSERT INTO wasmkeep_wf (id, status, run_id, input, created_at, updated_at) VALUES (1, 'running', 'r', x'', 1, 1)");
        const changes = db.changes();
        if (c.typescript === "refuses") {
            assert.throws(() => workflowValues(db), (e: unknown) => e instanceof SchemaError && e.message.includes("another name"), c.name);
            assert.deepEqual([marks(db), db.changes()], [c.before, changes], c.name);
        } else {
            workflowValues(db);
            assert.deepEqual(marks(db), c.typescript, c.name);
            // The next start finds it as it should be, and writes nothing.
            const after = db.changes();
            workflowValues(db);
            assert.equal(db.changes(), after, c.name);
        }
    }
});

test("a pattern's init checks the form first", () => {
    // Through the host's storage interface: an init on a 0.14.0 database
    // with an instance writes no record, and one on a later form fails before any write.
    stub.install(":memory:");
    for (const t of WORKFLOW.tables)
        stub.exec(t.ddl, []);
    stub.exec("INSERT INTO wasmkeep_wf (id, status, run_id, input, created_at, updated_at) VALUES (1, 'running', 'r', x'', 1, 1)", []);
    workflowInit();
    assert.deepEqual(stub.query("SELECT count(*) FROM sqlite_master WHERE name = 'wasmkeep_schema'", []).values, [[{ tag: "integer", val: 0n }]]);
    stub.exec(RECORD, []);
    stub.exec("INSERT INTO wasmkeep_schema (pattern, version) VALUES ('workflow', 2)", []);
    assert.throws(() => workflowInit(), e => e instanceof SchemaError);
    stub.close();
    stub.install(":memory:");
    workflowInit();
    assert.deepEqual(stub.query("SELECT pattern, version FROM wasmkeep_schema ORDER BY pattern", []).values, [
        [{ tag: "text", val: "workflow" }, { tag: "integer", val: 1n }],
        [{ tag: "text", val: "workflow.values.typescript" }, { tag: "integer", val: 1n }],
    ]);
    stub.close();
});
