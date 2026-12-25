/**
 * PostgreSQL through a binding the app declares (ADR 0032): one statement
 * (`query`, `exec`) or several in one transaction (`batch`) on a
 * connection the node keeps in a pool. The guest names the binding
 * (`[connections.main]` in `wasmkeep.toml`); the node holds the URL and its
 * password, and never hands them to the guest.
 *
 * ```ts
 * import * as pg from "@wasmkeep/sdk/pg";
 *
 * const rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer]);
 * for (const o of pg.objects(rows)) console.log(o.id, o.total); // int8 as bigint, numeric as text
 *
 * // A write keyed by the caller's request: run again after an unknown
 * // outcome, it lands once.
 * pg.exec("main",
 *   "INSERT INTO orders (key, customer, total) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING",
 *   [key, customer, pg.numeric("12.50")]);
 * ```
 *
 * **What an error means** ({@link PgError}): `safeToRetry` when nothing of
 * the call reached the server (`unavailable`); `unknownOutcome` when what
 * it changes may have been kept (`timeout`, `unknown-outcome`, and
 * `too-large` on a single statement). The host never sends a statement
 * twice: a retry is the caller's, and a write retried after an unknown
 * outcome must be keyed (a unique column and `ON CONFLICT DO NOTHING`), with
 * a key that comes from the caller's request, never from a counter in the
 * actor's database. Every statement of a retried `batch` must be keyed: an
 * unconditional `UPDATE ... SET n = n + 1` beside a keyed insert counts
 * twice.
 *
 * Transactions across calls (`begin`, then statements with code between
 * them, then `commit`) are `@wasmkeep/sdk/pg-transactions`, a module of
 * their own so that a component that does not use them does not import
 * them.
 *
 * A module of its own, never re-exported by `@wasmkeep/sdk` or
 * `@wasmkeep/sdk/front`: a component that does not import it imports no
 * `wasmkeep:connect`, and links on a node of any release. One that does is
 * deployed only once every node of the app carries connectors.
 *
 * @module
 */

import * as wk from "wasmkeep:connect/postgres@0.1.0";
import { own } from "./bytes";

/** A value as the host carries it (`{ tag: "numeric", val: "12.50" }`):
 * a parameter with its type spelled out, or a value of a row. */
export type Value = wk.Value;

/** A value read from a row: `null`; a boolean; a `number` for `int2`,
 * `int4`, `float4` and `float8`; a `bigint` for `int8` and for
 * `timestamptz` (microseconds since the Unix epoch, UTC); a `Uint8Array`
 * for `bytea`; and a string for every other type (`numeric` as exact
 * text, `uuid`, `json`, `date`, `time`, `timestamp`, and a type with no case
 * of its own, as Postgres writes it). */
export type PgValue = null | boolean | number | bigint | string | Uint8Array;

/** A parameter: `null` or `undefined` (NULL), a boolean, a whole number
 * up to 2^53 - 1 (`int8`), any other number (`float8`), a `bigint`
 * (`int8`), a string (`text`: Postgres casts it where the statement says,
 * `$1::inet`), bytes (`bytea`), a `Date` (`timestamptz`), or a typed value
 * from the constructors below (`numeric("12.50")`). */
export type Param = null | undefined | boolean | number | bigint | string | Uint8Array | Date | Value;

/** A column: its name and the type OID Postgres sent. */
export interface Column {
  name: string;
  typeOid: number;
}

/** The rows of a query: the columns, then one array of values per row,
 * in column order. */
export interface Rows {
  columns: Column[];
  rows: PgValue[][];
}

/** One statement of a `batch`: its SQL, its parameters, and whether it
 * answers its rows (`rows: true`) or the number of rows it changed. */
export interface Statement {
  sql: string;
  params?: Param[];
  rows?: boolean;
}

/** What one statement of a `batch` answered. */
export type Outcome = Rows | { changed: number };

/** What a call takes. */
export interface Options {
  /** Milliseconds; default 5,000, never past the event's deadline. */
  timeoutMs?: number;
}

/** The kinds of {@link PgError}. */
export const PG_ERROR_KINDS = ["sql", "not-allowed", "unavailable", "timeout", "unknown-outcome", "too-large"] as const;

/** One of {@link PG_ERROR_KINDS}. */
export type PgErrorKind = (typeof PG_ERROR_KINDS)[number];

type Call = "query" | "exec" | "batch";

/** Why a call failed (ADR 0032, section 10).
 * - `sql`: the server answered an error (`sqlstate`: `23505` for a unique
 *   violation); the transaction was rolled back, nothing of the statement
 *   or the batch was kept;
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
export class PgError extends Error {
  /** For `sql`: the SQLSTATE, and the failed statement's index in a batch. */
  readonly sqlstate?: string;
  readonly statement?: number;
  /** For `sql`: the detail the host passed. A host after 0.16.1 passes
   * none: the server's detail goes to the node's log, since it could carry
   * the binding's credentials. */
  readonly sqlDetail?: string;

  constructor(
    readonly kind: string,
    /** The host's text. For `sql`, the node's name for the SQLSTATE, never
     * the server's message, which goes to the node's log: match on
     * `sqlstate`. */
    readonly detail: string,
    /** What the call changes may have been kept: run it again only if it
     * is keyed. */
    readonly unknownOutcome: boolean,
    extra: { sqlstate?: string; statement?: number; sqlDetail?: string } = {},
  ) {
    super(describe(kind, detail, unknownOutcome, extra));
    this.name = "PgError";
    if (extra.sqlstate !== undefined) this.sqlstate = extra.sqlstate;
    if (extra.statement !== undefined) this.statement = extra.statement;
    if (extra.sqlDetail !== undefined) this.sqlDetail = extra.sqlDetail;
  }

  /** Nothing of the call reached the server (`unavailable`): running it
   * again cannot run it twice. */
  get safeToRetry(): boolean {
    return this.kind === "unavailable";
  }

  /** `kind` when it is one of {@link PG_ERROR_KINDS}, else `undefined`. */
  get known(): PgErrorKind | undefined {
    return (PG_ERROR_KINDS as readonly string[]).includes(this.kind) ? (this.kind as PgErrorKind) : undefined;
  }
}

function describe(kind: string, detail: string, kept: boolean, extra: { sqlstate?: string; statement?: number }): string {
  switch (kind) {
    case "sql":
      return extra.statement === undefined
        ? `sql ${extra.sqlstate}: ${detail}`
        : `sql ${extra.sqlstate} at statement ${extra.statement}: ${detail}`;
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

/** A host error (`payload`: the WIT `error`) as a {@link PgError};
 * anything else as it is. Exported for the tests. */
export function lifted(e: unknown, call: Call): unknown {
  const p = (e as { payload?: { tag?: unknown; val?: unknown } }).payload;
  if (!p || typeof p.tag !== "string") return e;
  if (p.tag === "sql") {
    const s = p.val as wk.SqlError;
    const statement = some(s.statement);
    return new PgError("sql", s.message, false, {
      sqlstate: s.sqlstate,
      statement: statement === undefined ? undefined : Number(statement),
      sqlDetail: some(s.detail),
    });
  }
  const c = (p.tag === "connect" ? p.val : p) as { tag?: unknown; val?: unknown } | undefined;
  if (!c || typeof c.tag !== "string") return e;
  const text = typeof c.val === "string" ? c.val : "";
  const unknown =
    c.tag === "timeout" || c.tag === "unknown-outcome" || (c.tag === "too-large" && call !== "batch");
  return new PgError(c.tag, text, unknown);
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

function isTagged(v: unknown): v is Value {
  return typeof v === "object" && v !== null && !ArrayBuffer.isView(v) && !(v instanceof Date) && typeof (v as { tag?: unknown }).tag === "string";
}

/** A parameter as the host's value. Exported for the tests. */
export function toValue(v: Param): Value {
  if (v === null || v === undefined) return { tag: "null" };
  if (typeof v === "boolean") return { tag: "boolean", val: v };
  if (typeof v === "bigint") {
    if (v < I64_MIN || v > I64_MAX) throw new RangeError(`not an int8: ${v}`);
    return { tag: "int64", val: v };
  }
  if (typeof v === "number") return Number.isSafeInteger(v) ? { tag: "int64", val: BigInt(v) } : { tag: "float64", val: v };
  if (typeof v === "string") return { tag: "text", val: v };
  // Any realm's bytes, as `blobs` and `db` accept them.
  if (ArrayBuffer.isView(v)) return { tag: "bytea", val: new Uint8Array(v.buffer, v.byteOffset, v.byteLength) };
  if (v instanceof Date) return timestamptz(v);
  if (isTagged(v)) return v;
  throw new TypeError(`not a parameter: ${typeof v}`);
}

/** A value of a row as a {@link PgValue}. Exported for the tests. */
export function fromValue(v: Value): PgValue {
  switch (v.tag) {
    case "null":
      return null;
    case "other":
      return v.val[1];
    case "bytea":
      return own(v.val);
    default:
      return v.val;
  }
}

/** The host's rows as {@link Rows}. Exported for `@wasmkeep/sdk/pg-transactions`. */
export function rowsOf(r: wk.Rows): Rows {
  return {
    columns: r.columns.map((c) => ({ name: c.name, typeOid: c.typeOid })),
    rows: r.values.map((row) => row.map(fromValue)),
  };
}

/** Options as the host takes them. Exported for `@wasmkeep/sdk/pg-transactions`. */
export function wireOptions(o: Options): wk.Options {
  return o.timeoutMs === undefined ? {} : { timeoutMs: o.timeoutMs };
}

/** One statement that returns rows (a `SELECT`, or a write with
 * `RETURNING`). Throws a {@link PgError}. */
export function query(binding: string, sql: string, params: readonly Param[] = [], options: Options = {}): Rows {
  const values = params.map(toValue);
  return rowsOf(host("query", () => wk.query(binding, sql, values, wireOptions(options))));
}

/** One statement that returns no rows; returns the number of rows it
 * changed. Throws a {@link PgError}. */
export function exec(binding: string, sql: string, params: readonly Param[] = [], options: Options = {}): number {
  const values = params.map(toValue);
  return Number(host("exec", () => wk.exec(binding, sql, values, wireOptions(options))));
}

/** Several statements in one transaction, in order, with no code between
 * them: all kept, or none. One outcome per statement. At most 100
 * statements. Throws a {@link PgError}. */
export function batch(binding: string, statements: readonly Statement[], options: Options = {}): Outcome[] {
  const wire: wk.Statement[] = statements.map((s) => ({ sql: s.sql, params: (s.params ?? []).map(toValue), rows: s.rows ?? false }));
  return host("batch", () => wk.batch(binding, wire, wireOptions(options))).map((o) =>
    o.tag === "rows" ? rowsOf(o.val) : { changed: Number(o.val) },
  );
}

/** A statement of a `batch` answering its rows. */
export function queryStmt(sql: string, params: Param[] = []): Statement {
  return { sql, params, rows: true };
}

/** A statement of a `batch` answering the number of rows it changed. */
export function execStmt(sql: string, params: Param[] = []): Statement {
  return { sql, params, rows: false };
}

/** The index of the first column named `name`, or -1. */
export function column(rows: Rows, name: string): number {
  return rows.columns.findIndex((c) => c.name === name);
}

/** The value at `row` in the first column named `name`, or `undefined`
 * when there is no such row or column. */
export function get(rows: Rows, row: number, name: string): PgValue | undefined {
  const i = column(rows, name);
  const r = rows.rows[row];
  return i < 0 || r === undefined ? undefined : r[i];
}

/** Rows as objects keyed by column name (a repeated column name keeps its
 * first value, as `get` does: read `rows` for the others). */
export function objects(rows: Rows): Record<string, PgValue>[] {
  return rows.rows.map((row) => {
    const o: Record<string, PgValue> = {};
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

/** `int2`. */
export function int16(v: number): Value {
  return { tag: "int16", val: v };
}
/** `int4`. */
export function int32(v: number): Value {
  return { tag: "int32", val: v };
}
/** `float4`. */
export function float32(v: number): Value {
  return { tag: "float32", val: v };
}
/** `float8`, even for a whole number. */
export function float64(v: number): Value {
  return { tag: "float64", val: v };
}
/** `numeric`, as exact decimal text (`"-12.50"`, `"NaN"`). */
export function numeric(v: string): Value {
  return { tag: "numeric", val: v };
}
/** `uuid`, as text. */
export function uuid(v: string): Value {
  return { tag: "uuid", val: v };
}
/** `json` or `jsonb`: a string as it is, anything else through
 * `JSON.stringify`. */
export function json(v: unknown): Value {
  return { tag: "json", val: typeof v === "string" ? v : JSON.stringify(v) };
}
/** `date`, ISO 8601 (`2026-11-14`). */
export function date(v: string): Value {
  return { tag: "date", val: v };
}
/** `time`, ISO 8601 (`13:05:00.25`). */
export function time(v: string): Value {
  return { tag: "time", val: v };
}
/** `timestamp` (without time zone), ISO 8601. */
export function timestamp(v: string): Value {
  return { tag: "timestamp", val: v };
}
/** `timestamptz`: a `Date`, or microseconds since the Unix epoch. */
export function timestamptz(v: Date | bigint): Value {
  return { tag: "timestamptz", val: typeof v === "bigint" ? v : BigInt(v.getTime()) * 1000n };
}
