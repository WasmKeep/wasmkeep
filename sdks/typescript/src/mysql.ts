/**
 * MySQL and MariaDB through a binding the app declares (ADR 0032): one
 * statement (`query`, `exec`) or several in one transaction (`batch`) on a
 * connection the node keeps in a pool. The guest names the binding
 * (`[connections.main]` in `wasmkeep.toml`, `kind = "mysql"`); the node
 * holds the URL and its password, and never hands them to the guest.
 *
 * ```ts
 * import * as mysql from "@wasmkeep/sdk/mysql";
 *
 * const rows = mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", [customer]);
 * for (const o of mysql.objects(rows)) console.log(o.id, o.total); // BIGINT as bigint, DECIMAL as text
 *
 * // A write keyed by the caller's request: run again after an unknown
 * // outcome, it lands once.
 * const { rows, lastInsertId } = mysql.exec("main",
 *   "INSERT IGNORE INTO orders (`key`, customer, total) VALUES (?, ?, ?)",
 *   [key, customer, mysql.decimal("12.50")]);
 * ```
 *
 * **What an error means** ({@link MysqlError}): `safeToRetry` when nothing
 * of the call reached the server (`unavailable`); `unknownOutcome` when
 * what it changes may have been kept (`timeout`, `unknown-outcome`, and
 * `too-large` on a single statement). The host never sends a statement
 * twice: a retry is the caller's, and a write retried after an unknown
 * outcome must be keyed (a unique key and `INSERT IGNORE` or `ON DUPLICATE
 * KEY UPDATE`), with a key that comes from the caller's request, never
 * from a counter in the actor's database.
 *
 * A module of its own, never re-exported by `@wasmkeep/sdk` or
 * `@wasmkeep/sdk/front`: a component that does not import it imports no
 * `wasmkeep:connect/mysql`. One that does is deployed only once every node
 * of the app carries the MySQL connector.
 *
 * @module
 */

import * as wk from "wasmkeep:connect/mysql@0.1.0";
import { own } from "./bytes";

/** A value as the host carries it (`{ tag: "decimal", val: "12.50" }`):
 * a parameter with its type spelled out, or a value of a row. */
export type Value = wk.Value;

/** A value read from a row: `null`; a `bigint` for every integer (signed
 * or `UNSIGNED`, `YEAR`); a `number` for `FLOAT` and `DOUBLE`; a
 * `Uint8Array` for binary strings, `BIT` and spatial values; and a string
 * for the rest (`DECIMAL` as exact text, text, `JSON`, `DATE`, `TIME`,
 * `DATETIME` and `TIMESTAMP` in ISO 8601, UTC). */
export type MysqlValue = null | number | bigint | string | Uint8Array;

/** A parameter: `null` or `undefined` (NULL), a boolean (1 or 0), a whole
 * number up to 2^53 - 1 (`BIGINT`), any other number (`DOUBLE`), a
 * `bigint` (signed `BIGINT`, or unsigned above 2^63 - 1), a string, bytes,
 * a `Date` (`DATETIME`, UTC), or a typed value from the constructors below
 * (`decimal("12.50")`). */
export type Param = null | undefined | boolean | number | bigint | string | Uint8Array | Date | Value;

/** A column: its name, and its type and flags as MySQL sent them. */
export interface Column {
  name: string;
  typeCode: number;
  flags: number;
}

/** The rows of a query: the columns, then one array of values per row,
 * in column order. */
export interface Rows {
  columns: Column[];
  rows: MysqlValue[][];
}

/** What a statement of a `batch` that returns no rows did: the rows it
 * matched, and the `AUTO_INCREMENT` value it generated, if any (a `bigint`). */
export interface Changed {
  changed: number;
  lastInsertId?: bigint;
}

/** What `exec` did: the rows it matched, and the `AUTO_INCREMENT` value it
 * generated, if any. */
export interface Executed extends Changed {
  rows: number;
  /** @deprecated It is `rows`, as in every SDK; this name goes in 0.21. */
  changed: number;
}

/** One statement of a `batch`: its SQL, its parameters, and whether it
 * answers its rows (`rows: true`) or what it changed. */
export interface Statement {
  sql: string;
  params?: Param[];
  rows?: boolean;
}

/** What one statement of a `batch` answered: its rows, or how many it
 * changed. `"rows" in outcome` tells them apart, so the number is `changed`
 * here, as in `@wasmkeep/sdk/pg`. */
export type Outcome = Rows | Changed;

/** What a call takes. */
export interface Options {
  /** Milliseconds; default 5,000, never past the event's deadline. */
  timeoutMs?: number;
}

/** The kinds of {@link MysqlError}. */
export const MYSQL_ERROR_KINDS = ["sql", "not-allowed", "unavailable", "timeout", "unknown-outcome", "too-large"] as const;

/** One of {@link MYSQL_ERROR_KINDS}. */
export type MysqlErrorKind = (typeof MYSQL_ERROR_KINDS)[number];

type Call = "query" | "exec" | "batch";

/** Why a call failed (ADR 0032, section 10).
 * - `sql`: the server answered an error (`code`: `1062` for a duplicate
 *   key; `sqlstate`: `23000`); in a `batch`, nothing of it was kept. Its
 *   text is the node's name for the codes, never the server's message,
 *   which goes to the node's log;
 * - `not-allowed`: the binding does not exist, this class is not listed,
 *   it has no URL, or the statement was refused before anything was sent;
 * - `unavailable`: no byte of the call can have reached the server
 *   (`pool busy`, `node busy`, `not held`, the connect failed): safe to retry;
 * - `timeout`: the deadline passed after the call was sent: an unknown
 *   outcome;
 * - `unknown-outcome`: the connection broke once a byte may have left;
 * - `too-large`: the request or the answer passed a limit. In a `batch`,
 *   nothing is kept; after `query` or `exec`, what the statement changed
 *   may have been kept (`unknownOutcome`).
 *
 * `kind` is a `string`, so that a kind from a newer host passes through;
 * `known` narrows it. */
export class MysqlError extends Error {
  /** For `sql`: the MySQL error number, the SQLSTATE, and the failed
   * statement's index in a batch. */
  readonly code?: number;
  readonly sqlstate?: string;
  readonly statement?: number;

  constructor(
    readonly kind: string,
    /** The host's text (for `sql`, the server's message). */
    readonly detail: string,
    /** What the call changes may have been kept: run it again only if it
     * is keyed. */
    readonly unknownOutcome: boolean,
    extra: { code?: number; sqlstate?: string; statement?: number } = {},
  ) {
    super(describe(kind, detail, unknownOutcome, extra));
    this.name = "MysqlError";
    if (extra.code !== undefined) this.code = extra.code;
    if (extra.sqlstate !== undefined) this.sqlstate = extra.sqlstate;
    if (extra.statement !== undefined) this.statement = extra.statement;
  }

  /** Nothing of the call reached the server (`unavailable`): running it
   * again cannot run it twice. */
  get safeToRetry(): boolean {
    return this.kind === "unavailable";
  }

  /** `kind` when it is one of {@link MYSQL_ERROR_KINDS}, else `undefined`. */
  get known(): MysqlErrorKind | undefined {
    return (MYSQL_ERROR_KINDS as readonly string[]).includes(this.kind) ? (this.kind as MysqlErrorKind) : undefined;
  }
}

function describe(
  kind: string,
  detail: string,
  kept: boolean,
  extra: { code?: number; sqlstate?: string; statement?: number },
): string {
  switch (kind) {
    case "sql":
      return extra.statement === undefined
        ? `sql ${extra.code} (${extra.sqlstate}): ${detail}`
        : `sql ${extra.code} (${extra.sqlstate}) at statement ${extra.statement}: ${detail}`;
    case "not-allowed":
      return `not allowed: ${detail}`;
    case "unavailable":
      return `unavailable: ${detail}`;
    case "timeout":
      return "timeout: the call may have run";
    case "unknown-outcome":
      return `unknown outcome: ${detail}`;
    case "too-large":
      return kept ? "too large: the statement may have run" : "too large: nothing of the batch was kept";
    default:
      return detail ? `${kind}: ${detail}` : kind;
  }
}

/** `none` is `undefined` on one engine and `null` on the other. */
function some<T>(v: T | null | undefined): T | undefined {
  return v ?? undefined;
}

/** A host error (`payload`: the WIT `error`) as a {@link MysqlError};
 * anything else as it is. Exported for the tests. */
export function lifted(e: unknown, call: Call): unknown {
  const p = (e as { payload?: { tag?: unknown; val?: unknown } }).payload;
  if (!p || typeof p.tag !== "string") return e;
  if (p.tag === "sql") {
    const s = p.val as wk.SqlError;
    const statement = some(s.statement);
    return new MysqlError("sql", s.message, false, {
      code: Number(s.code),
      sqlstate: s.sqlstate,
      statement: statement === undefined ? undefined : Number(statement),
    });
  }
  const c = (p.tag === "connect" ? p.val : p) as { tag?: unknown; val?: unknown } | undefined;
  if (!c || typeof c.tag !== "string") return e;
  const text = typeof c.val === "string" ? c.val : "";
  const unknown =
    c.tag === "timeout" || c.tag === "unknown-outcome" || (c.tag === "too-large" && call !== "batch");
  return new MysqlError(c.tag, text, unknown);
}

function host<T>(call: Call, f: () => T): T {
  try {
    return f();
  } catch (e) {
    throw lifted(e, call);
  }
}

const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;
const U64_MAX = 2n ** 64n - 1n;

function isTagged(v: unknown): v is Value {
  return typeof v === "object" && v !== null && !ArrayBuffer.isView(v) && !(v instanceof Date) && typeof (v as { tag?: unknown }).tag === "string";
}

/** `YYYY-MM-DDTHH:MM:SS.ffffff`, UTC: a `Date` as a `DATETIME`. */
function isoUtc(d: Date): string {
  return d.toISOString().replace(/Z$/, "");
}

/** A parameter as the host's value. Exported for the tests. */
export function toValue(v: Param): Value {
  if (v === null || v === undefined) return { tag: "null" };
  if (typeof v === "boolean") return { tag: "int64", val: v ? 1n : 0n };
  if (typeof v === "bigint") {
    if (v >= I64_MIN && v <= I64_MAX) return { tag: "int64", val: v };
    if (v > I64_MAX && v <= U64_MAX) return { tag: "uint64", val: v };
    throw new RangeError(`not a BIGINT: ${v}`);
  }
  if (typeof v === "number") return Number.isSafeInteger(v) ? { tag: "int64", val: BigInt(v) } : { tag: "float64", val: v };
  if (typeof v === "string") return { tag: "text", val: v };
  // Any realm's bytes, as `blobs` and `db` accept them.
  if (ArrayBuffer.isView(v)) return { tag: "bytes", val: new Uint8Array(v.buffer, v.byteOffset, v.byteLength) };
  if (v instanceof Date) return { tag: "datetime", val: isoUtc(v) };
  if (isTagged(v)) return v;
  throw new TypeError(`not a parameter: ${typeof v}`);
}

/** A value of a row as a {@link MysqlValue}. Exported for the tests. */
export function fromValue(v: Value): MysqlValue {
  if (v.tag === "null") return null;
  return v.tag === "bytes" ? own(v.val) : v.val;
}

function rowsOf(r: wk.Rows): Rows {
  return {
    columns: r.columns.map((c) => ({ name: c.name, typeCode: c.typeCode, flags: c.flags })),
    rows: r.values.map((row) => row.map(fromValue)),
  };
}

function changedOf(c: wk.Changed): Changed {
  const id = some(c.lastInsertId);
  return id === undefined ? { changed: Number(c.rows) } : { changed: Number(c.rows), lastInsertId: id };
}

function wireOptions(o: Options): wk.Options {
  return o.timeoutMs === undefined ? {} : { timeoutMs: o.timeoutMs };
}

/** One statement that returns rows (a `SELECT`). Throws a
 * {@link MysqlError}. */
export function query(binding: string, sql: string, params: readonly Param[] = [], options: Options = {}): Rows {
  const values = params.map(toValue);
  return rowsOf(host("query", () => wk.query(binding, sql, values, wireOptions(options))));
}

/** One statement that returns no rows: the rows it matched, and the
 * `AUTO_INCREMENT` value it generated, if any. Throws a
 * {@link MysqlError}. */
export function exec(binding: string, sql: string, params: readonly Param[] = [], options: Options = {}): Executed {
  const values = params.map(toValue);
  const did = changedOf(host("exec", () => wk.exec(binding, sql, values, wireOptions(options))));
  return { rows: did.changed, ...did };
}

/** Several statements in one transaction, in order, with no code between
 * them: all kept, or none (on InnoDB; a statement MySQL commits on its own
 * is refused). One outcome per statement. At most 100 statements. Throws
 * a {@link MysqlError}. */
export function batch(binding: string, statements: readonly Statement[], options: Options = {}): Outcome[] {
  const wire: wk.Statement[] = statements.map((s) => ({ sql: s.sql, params: (s.params ?? []).map(toValue), rows: s.rows ?? false }));
  return host("batch", () => wk.batch(binding, wire, wireOptions(options))).map((o) =>
    o.tag === "rows" ? rowsOf(o.val) : changedOf(o.val),
  );
}

/** A statement of a `batch` answering its rows. */
export function queryStmt(sql: string, params: Param[] = []): Statement {
  return { sql, params, rows: true };
}

/** A statement of a `batch` answering what it changed. */
export function execStmt(sql: string, params: Param[] = []): Statement {
  return { sql, params, rows: false };
}

/** The index of the first column named `name`, or -1. */
export function column(rows: Rows, name: string): number {
  return rows.columns.findIndex((c) => c.name === name);
}

/** The value at `row` in the first column named `name`, or `undefined`
 * when there is no such row or column. */
export function get(rows: Rows, row: number, name: string): MysqlValue | undefined {
  const i = column(rows, name);
  const r = rows.rows[row];
  return i < 0 || r === undefined ? undefined : r[i];
}

/** Rows as objects keyed by column name (a repeated column name keeps its
 * first value, as `get` does: read `rows` for the others). */
export function objects(rows: Rows): Record<string, MysqlValue>[] {
  return rows.rows.map((row) => {
    const o: Record<string, MysqlValue> = {};
    rows.columns.forEach((c, i) => {
      // Defined, not assigned: a column named `__proto__` is a column.
      if (!Object.prototype.hasOwnProperty.call(o, c.name)) {
        Object.defineProperty(o, c.name, { value: row[i], enumerable: true, writable: true, configurable: true });
      }
    });
    return o;
  });
}

// Typed values: a parameter whose type a plain JavaScript value does not say.

/** An unsigned `BIGINT`. */
export function uint64(v: bigint | number): Value {
  const n = BigInt(v);
  if (n < 0n || n > U64_MAX) throw new RangeError(`not an unsigned BIGINT: ${v}`);
  return { tag: "uint64", val: n };
}
/** `FLOAT`. */
export function float32(v: number): Value {
  return { tag: "float32", val: v };
}
/** `DOUBLE`, even for a whole number. */
export function float64(v: number): Value {
  return { tag: "float64", val: v };
}
/** `DECIMAL`, as exact decimal text (`"-12.50"`). */
export function decimal(v: string): Value {
  return { tag: "decimal", val: v };
}
/** `JSON`: a string as it is, anything else through `JSON.stringify`. */
export function json(v: unknown): Value {
  return { tag: "json", val: typeof v === "string" ? v : JSON.stringify(v) };
}
/** `DATE` (`2026-11-14`). */
export function date(v: string): Value {
  return { tag: "date", val: v };
}
/** `TIME`, a duration (`13:05:00.25`, `-838:59:59`). */
export function time(v: string): Value {
  return { tag: "time", val: v };
}
/** `DATETIME` or `TIMESTAMP`: ISO 8601 text without a zone, read as UTC,
 * or a `Date`. */
export function datetime(v: string | Date): Value {
  return { tag: "datetime", val: typeof v === "string" ? v : isoUtc(v) };
}
