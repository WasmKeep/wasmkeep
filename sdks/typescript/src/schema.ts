/** The form of the SDK's own tables in the actor's database (#480).
 *
 * Each pattern (a workflow, a room, the directory, ...) keeps its rows in
 * tables of its own. The table `wasmkeep_schema` holds one row per
 * pattern, `(pattern, version)`: the version of the form those tables are
 * in. A pattern's `init` calls `ensure` first, which:
 *
 * - refuses a row naming a version this SDK does not know (a later one,
 *   below 1, or not an integer): a later SDK release wrote the tables, and
 *   this one would misread them;
 * - refuses existing tables that declare a column of this SDK's form with
 *   another type: another SDK wrote them (a class moved between SDK
 *   languages, `conformance/schema/patterns.json`), and this one would
 *   load nothing and overwrite them;
 * - writes the row only when none of the pattern's tables exists yet,
 *   before they are created. An existing database is only read: no row is
 *   version 1, the form the 0.14.0 SDKs wrote, so a database written by
 *   0.14.0 opens unchanged and with no write.
 *
 * Every form is version 1 so far. A release that changes a pattern's
 * tables raises its version, and reads (or migrates) the older forms. The
 * Rust SDK's `schema` module is this one's counterpart. */
import type { Value, Rows } from "wasmkeep:actor/types@0.2.0";

/** The record's table. */
export const RECORD = "CREATE TABLE IF NOT EXISTS wasmkeep_schema (pattern TEXT PRIMARY KEY, version INTEGER NOT NULL)";

/** One of a pattern's tables: its statement and the columns it declares,
 * with their declared types (`PRAGMA table_info`). */
export interface Table {
    readonly name: string;
    readonly ddl: string;
    readonly columns: readonly (readonly [string, string])[];
}
/** A pattern's tables in the form this SDK writes. */
export interface Pattern {
    readonly name: string;
    readonly version: number;
    readonly tables: readonly Table[];
}
/** What `ensure` reads and writes through. */
export interface Sql {
    exec(sql: string, params: Value[]): unknown;
    query(sql: string, params: Value[]): Value[][];
}
/** The actor's own database (`wasmkeep:actor/storage`), or a seam of its
 * shape. */
export function fromStorage(db: { exec(sql: string, params: Value[]): unknown; query(sql: string, params: Value[]): Rows }): Sql {
    return { exec: (sql, params) => db.exec(sql, params), query: (sql, params) => db.query(sql, params).values };
}
/** A value as the shard module's seams carry it. */
export type Plain = null | bigint | number | string | Uint8Array;
const plain = (v: Value): Plain => (v.tag === "null" ? null : v.val);
const value = (v: Plain): Value =>
    v === null ? { tag: "null" } :
        typeof v === "bigint" ? { tag: "integer", val: v } :
            typeof v === "number" ? { tag: "real", val: v } :
                typeof v === "string" ? { tag: "text", val: v } : { tag: "blob", val: v };
/** A seam that carries plain values (the shard module's). */
export function fromPlain(db: { exec(sql: string, params?: Plain[]): unknown; query(sql: string, params?: Plain[]): Plain[][] }): Sql {
    return {
        exec: (sql, params) => db.exec(sql, params.map(plain)),
        query: (sql, params) => db.query(sql, params.map(plain)).map(r => r.map(value)),
    };
}
/** A pattern's tables are in a form this SDK does not read. */
export class SchemaError extends Error {
    constructor(message: string) {
        super(message);
        this.name = "SchemaError";
    }
}
const text = (val: string): Value => ({ tag: "text", val });
const str = (v: Value | undefined) => (v?.tag === "text" ? v.val : "");
const show = (v: Value) => (v.tag === "null" ? "null" : `${v.tag} ${v.tag === "blob" ? `${v.val.length} bytes` : String(v.val)}`);

/** Checks `pattern`'s record and existing tables against the form this SDK
 * writes, and records the form when the tables are about to be created
 * (see above). Call it before creating the tables. */
export function ensure(db: Sql, pattern: Pattern): void {
    const names = ["wasmkeep_schema", ...pattern.tables.map(t => t.name)];
    const marks = names.map((_, i) => `?${i + 1}`).join(",");
    const columns = db.query(
        "SELECT m.name AS tbl, c.name AS col, c.type AS type FROM sqlite_master AS m, pragma_table_info(m.name) AS c " +
            `WHERE m.type = 'table' AND m.name IN (${marks})`,
        names.map(text),
    );
    const found = (table: string, column: string) => columns.find(r => str(r[0]) === table && str(r[1]) === column);
    const recorded = columns.some(r => str(r[0]) === "wasmkeep_schema");
    const existing = columns.some(r => str(r[0]) !== "wasmkeep_schema");
    // The first column, in the form's order, declared with another type.
    let mismatch: string | undefined;
    for (const t of pattern.tables) {
        for (const [column, want] of t.columns) {
            const row = found(t.name, column);
            const declared = row ? str(row[2]) : undefined;
            if (mismatch === undefined && declared !== undefined && declared.toUpperCase() !== want.toUpperCase())
                mismatch =
                    `the ${pattern.name} pattern's tables were written by another SDK: ${t.name}.${column} is declared ${declared}, ` +
                    `this SDK's form declares it ${want}, and this SDK cannot read that form ` +
                    `(a class's pattern data does not move between SDK languages)`;
        }
    }
    if (recorded) {
        const v = db.query("SELECT version FROM wasmkeep_schema WHERE pattern = ?1", [text(pattern.name)])[0]?.[0];
        if (v !== undefined) {
            if (v.tag === "integer" && v.val > BigInt(pattern.version))
                throw new SchemaError(
                    `the ${pattern.name} pattern's tables are in form ${v.val} (wasmkeep_schema), and this SDK reads form ${pattern.version} at most: ` +
                        "deploy the SDK release that wrote them, or a later one",
                );
            if (v.tag !== "integer" || v.val < 1n)
                throw new SchemaError(`the ${pattern.name} pattern's form in wasmkeep_schema is not one this SDK knows (${show(v)})`);
        }
    }
    if (mismatch !== undefined)
        throw new SchemaError(mismatch);
    if (!existing) {
        db.exec(RECORD, []);
        db.exec("INSERT OR IGNORE INTO wasmkeep_schema (pattern, version) VALUES (?1, ?2)", [text(pattern.name), { tag: "integer", val: BigInt(pattern.version) }]);
    }
}
