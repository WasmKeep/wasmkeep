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
import { ensure, RECORD, SchemaError, type Pattern, type Sql } from "../src/schema";
import * as forms from "../src/forms";
import { AGGREGATE, DB, DIRECTORY, ROOM, ROOM_EDGE as EDGE, ROOM_SCALE as SCALE, SHARD, SHARD_KEEPER as KEEPER, SHARD_KV, LIFE, WORKFLOW } from "../src/forms";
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

const PATTERNS: Pattern[] = [AGGREGATE, DB, DIRECTORY, ROOM, EDGE, SCALE, SHARD, KEEPER, SHARD_KV, LIFE, WORKFLOW];

type Columns = [string, string][];
interface Form { pattern: string; version: number; sdks: string[]; tables: { table: string; columns: Columns }[] }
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
    db.db.exec("INSERT INTO wasmkeep_edge (id, config) VALUES (1, '{}')");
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
        ensure(db, DIRECTORY);
    }
});

test("an unreadable form is refused", () => {
    // ('2' would be stored as the integer 2: the column's affinity.)
    for (const v of ["0", "-1", "'one'", "1.5", "x'01'"]) {
        const db = new Db();
        db.db.exec(RECORD);
        db.db.exec(`INSERT INTO wasmkeep_schema (pattern, version) VALUES ('directory', ${v})`);
        assert.throws(() => ensure(db, DIRECTORY), e => e instanceof SchemaError && /not one this SDK knows/.test(e.message), v);
    }
});

test("the Rust form of a pusher's tables is refused", () => {
    // A pusher class first deployed with the Rust SDK, then with this one:
    // its state is bytes, which this SDK would read as no state and
    // overwrite.
    const rust = listed("rust").find(p => p.pattern === "room.scale")!;
    for (const [recorded, written] of [[false, true], [true, true], [false, false]]) {
        const db = new Db();
        for (const t of rust.tables)
            db.db.exec(`CREATE TABLE ${t.table} (${t.columns.map(([c, ty]) => `${c} ${ty}`).join(",")})`);
        if (written)
            db.db.exec("INSERT INTO wasmkeep_room_scale (id, data) VALUES (1, x'00')");
        if (recorded) {
            db.db.exec(RECORD);
            db.db.exec("INSERT INTO wasmkeep_schema (pattern, version) VALUES ('room.scale', 1)");
        }
        assert.throws(() => ensure(db, SCALE), e => e instanceof SchemaError && /written by another SDK/.test(e.message) && /wasmkeep_room_scale\.data is declared BLOB/.test(e.message));
    }
});

test("a table of the same form with more or fewer columns opens", () => {
    const db = new Db();
    db.db.exec("CREATE TABLE wasmkeep_directory_map (id INTEGER PRIMARY KEY, owner TEXT NOT NULL)");
    db.db.exec("CREATE TABLE wasmkeep_directory_entries (lo BLOB PRIMARY KEY, target TEXT NOT NULL, version INTEGER NOT NULL, meta BLOB NOT NULL, extra TEXT)");
    const before = db.changes();
    ensure(db, DIRECTORY);
    assert.equal(db.changes(), before);
});

test("a pattern's init checks the form first", () => {
    // Through the host's storage interface: an init on a 0.14.0 database
    // writes no record, and one on a later form fails before any write.
    stub.install(":memory:");
    for (const t of WORKFLOW.tables)
        stub.exec(t.ddl, []);
    workflowInit();
    assert.deepEqual(stub.query("SELECT count(*) FROM sqlite_master WHERE name = 'wasmkeep_schema'", []).values, [[{ tag: "integer", val: 0n }]]);
    stub.exec(RECORD, []);
    stub.exec("INSERT INTO wasmkeep_schema (pattern, version) VALUES ('workflow', 2)", []);
    assert.throws(() => workflowInit(), e => e instanceof SchemaError);
    stub.close();
    stub.install(":memory:");
    workflowInit();
    assert.deepEqual(stub.query("SELECT pattern, version FROM wasmkeep_schema", []).values, [[{ tag: "text", val: "workflow" }, { tag: "integer", val: 1n }]]);
    stub.close();
});
