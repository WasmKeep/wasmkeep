// The database pattern's protocol (ADR 0029): the JSON a client sends to
// a database actor and the JSON it answers, byte for byte the Rust SDK's
// `db.rs`, plus the transaction-control check and the limits. Pure: no
// host imports, so the unit tests run it under node.

import type { Value } from "wasmkeep:actor/types@0.2.0";

import { lossy } from "./wire";
import { point } from "./directory-state";
export const READ = "/wasmkeep-db/v1/read";
export const WRITE = "/wasmkeep-db/v1/write";

import { fromSql, sqlValue, type SqlValue } from "./sql-value";

export type { SqlValue };

/** A parameter: a `SqlValue`, or a value with its SQL type spelled out
 * (`{ tag: "real", val: 2 }` binds a real even though 2 is whole). */
export type Param = SqlValue | Value;

/** One statement: its SQL, the values bound to its placeholders, and
 * whether it answers its rows (`rows: true`: a `SELECT`, or a write with
 * `RETURNING`) or the number of rows it changed. */
export interface Statement {
  sql: string;
  params?: Param[];
  rows?: boolean;
}

/** The rows of a query: column names, then one array of values per row,
 * in column order. */
export interface Rows {
  columns: string[];
  rows: SqlValue[][];
}

/** What one statement answered. */
export type Outcome = Rows | { changes: number };

export type SqlErrorKind =
  | "syntax"
  | "constraint"
  | "bind"
  | "multiple-statements"
  | "quota-exceeded"
  | "not-allowed"
  | "internal";

const KINDS: readonly string[] = [
  "syntax",
  "constraint",
  "bind",
  "multiple-statements",
  "quota-exceeded",
  "not-allowed",
  "internal",
];

/** Why a database request failed, as `kind`:
 *
 * - `sql`: a statement failed in the database (`statement`, from 0;
 *   undefined when the transaction failed to begin or commit), with the
 *   host's `sqlKind`. Nothing of the request was kept;
 * - `not-allowed`: statement `statement` controls the transaction
 *   (`BEGIN`, `COMMIT`, ...), refused before anything ran;
 * - `too-large`: the request or its answer is over a limit;
 * - `call`: the call failed, the commit was kept locally but could not be
 *   made durable, or the database answered 200 with something that cannot be
 *   read. A write may then have been committed;
 * - `refused`: any other answer (`status`: 403 for a refused caller). */
export class DbError extends Error {
  readonly kind: "sql" | "not-allowed" | "too-large" | "call" | "refused";
  readonly sqlKind?: SqlErrorKind;
  readonly statement?: number;
  readonly status?: number;
  readonly detail: string;

  constructor(
    kind: DbError["kind"],
    detail: string,
    extra: { sqlKind?: SqlErrorKind; statement?: number; status?: number } = {},
  ) {
    super(
      kind === "sql"
        ? extra.statement === undefined
          ? `transaction: ${extra.sqlKind} error: ${detail}`
          : `statement ${extra.statement}: ${extra.sqlKind} error: ${detail}`
        : kind === "not-allowed"
          ? `statement ${extra.statement}: ${detail}`
          : kind === "too-large"
            ? `too large: ${detail}`
            : kind === "call"
              ? detail
              : `database answered ${extra.status}: ${detail}`,
    );
    this.name = "DbError";
    this.kind = kind;
    this.detail = detail;
    if (extra.sqlKind !== undefined) this.sqlKind = extra.sqlKind;
    if (extra.statement !== undefined) this.statement = extra.statement;
    if (extra.status !== undefined) this.status = extra.status;
  }
}

// ---------------------------------------------------------------- values

const MAX_SAFE = Number.MAX_SAFE_INTEGER;
const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;
const DIGITS = "0123456789abcdef";

/** The engine's own check (ES2024), where it has one: a loop in JavaScript
 * costs an interpreter about fifty times as much per character. */
const isWellFormed = (String.prototype as { isWellFormed?: () => boolean }).isWellFormed;

/** Whether `s` holds no lone surrogate (it is valid Unicode, as every
 * Rust string is). */
export function wellFormed(s: string): boolean {
  return isWellFormed !== undefined ? isWellFormed.call(s) : wellFormedLoop(s);
}

/** {@link wellFormed}, one character at a time. */
export function wellFormedLoop(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdbff) {
      const d = s.charCodeAt(i + 1);
      if (!(d >= 0xdc00 && d <= 0xdfff)) return false;
      i++;
    } else if (c >= 0xdc00 && c <= 0xdfff) {
      return false;
    }
  }
  return true;
}

function isTagged(v: unknown): v is Value {
  return typeof v === "object" && v !== null && !ArrayBuffer.isView(v) && typeof (v as Value).tag === "string";
}

/** A parameter as a SQL value: a tagged value as it is, anything else
 * as the actor's own `storage` binds it (a safe integer is an integer, any
 * other number a real). */
export function toValue(v: Param | undefined): Value {
  return isTagged(v) ? v : sqlValue(v);
}

/** A SQL value as a `SqlValue`: integers past 2^53 stay `bigint`. */
export const fromValue = fromSql;

/** A real as the wire spells it: JavaScript's `String`, with `-0`. */
function realString(v: number): string {
  return Object.is(v, -0) ? "-0" : String(v);
}

// Two digits per byte, looked up: blobs are encoded in a handler's CPU
// budget, and string concatenation per digit is slow on interpreters.
const BYTE_HEX: string[] = Array.from({ length: 256 }, (_, b) => DIGITS[b >> 4] + DIGITS[b & 0x0f]);

// The engine's own hex (ES2026), where it has it, for the same reason.
const toHex = (Uint8Array.prototype as { toHex?: () => string }).toHex;
const fromHex = (Uint8Array as { fromHex?: (s: string) => Uint8Array }).fromHex;

function hex(bytes: Uint8Array): string {
  // A `Uint8Array` of this realm only: another view, or another realm's, takes the loop.
  if (toHex !== undefined && bytes instanceof Uint8Array) return toHex.call(bytes);
  const parts = new Array<string>(bytes.length);
  for (let i = 0; i < bytes.length; i++) parts[i] = BYTE_HEX[bytes[i]];
  return parts.join("");
}

function unhex(s: string): Uint8Array | undefined {
  if (s.length % 2 !== 0 || !/^[0-9a-fA-F]*$/.test(s)) return undefined;
  if (fromHex !== undefined) return fromHex(s);
  const out = new Uint8Array(s.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(s.slice(2 * i, 2 * i + 2), 16);
  return out;
}

/** A value as it goes in JSON: `null`, a string for text, and
 * `{"integer": "<decimal>"}`, `{"real": "<number>"}` or
 * `{"blob": "<lowercase hex>"}`. Throws a RangeError for what the Rust
 * SDK cannot hold (an integer past 64 bits, text with a lone surrogate). */
export function wireValue(v: Value): unknown {
  switch (v.tag) {
    case "null":
      return null;
    case "text":
      if (!wellFormed(v.val)) throw new RangeError("text holds a lone surrogate");
      return v.val;
    case "integer":
      if (v.val < I64_MIN || v.val > I64_MAX) throw new RangeError(`${v.val} does not fit 64 bits`);
      return { integer: v.val.toString() };
    case "real":
      return { real: realString(v.val) };
    case "blob":
      return { blob: hex(v.val) };
  }
}

/** Rust's reading of a real: JavaScript's spellings only. */
function realFrom(s: string): number | undefined {
  if (s === "NaN") return NaN;
  if (s === "Infinity") return Infinity;
  if (s === "-Infinity") return -Infinity;
  if (!/^-?[0-9.eE+-]+$/.test(s) || !/[0-9]/.test(s) || s.startsWith("+")) return undefined;
  // Rust's f64 grammar, which `Number` would loosen (hex, spaces, "").
  if (!/^-?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?$/.test(s)) return undefined;
  return Number(s);
}

/** A value read from JSON, or `undefined` if it is not one. */
export function valueFrom(j: unknown): Value | undefined {
  if (j === null) return { tag: "null" };
  if (typeof j === "string") return wellFormed(j) ? { tag: "text", val: j } : undefined;
  if (typeof j !== "object" || Array.isArray(j)) return undefined;
  const keys = Object.keys(j as object);
  if (keys.length !== 1) return undefined;
  const s = (j as Record<string, unknown>)[keys[0]];
  if (typeof s !== "string") return undefined;
  switch (keys[0]) {
    case "integer": {
      if (!/^-?(0|[1-9][0-9]*)$/.test(s) || s === "-0") return undefined;
      const v = BigInt(s);
      return v < I64_MIN || v > I64_MAX ? undefined : { tag: "integer", val: v };
    }
    case "real": {
      const v = realFrom(s);
      return v === undefined ? undefined : { tag: "real", val: v };
    }
    case "blob": {
      const v = unhex(s);
      return v === undefined ? undefined : { tag: "blob", val: v };
    }
    default:
      return undefined;
  }
}

// -------------------------------------------------------------- requests

/** The request body for `statements`, as the Rust client writes it. */
export function encodeRequest(statements: readonly Statement[]): string {
  return JSON.stringify({
    statements: statements.map((s) => {
      if (typeof s.sql !== "string") throw new TypeError("sql must be a string");
      if (!wellFormed(s.sql)) throw new RangeError("sql holds a lone surrogate");
      return { sql: s.sql, params: (s.params ?? []).map((p) => wireValue(toValue(p))), rows: s.rows === true };
    }),
  });
}

function only(j: unknown, allowed: string[]): j is Record<string, unknown> {
  return (
    typeof j === "object" && j !== null && !Array.isArray(j) && Object.keys(j).every((k) => allowed.includes(k))
  );
}

// A byte order mark stays, so the body is not JSON, as in the Rust SDK.
const strict = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** A client's list of migrations: how long it is, and its digest. */
export interface Named {
  count: number;
  digest: string;
}

/** The digest of each beginning of `list`: a chain, as in every SDK. */
export function digests(list: readonly string[]): string[] {
  let last = "";
  return list.map((sql) => (last = point(`${last}:${sql}`).toString(16).padStart(16, "0")));
}

/** `undefined` for an empty list. */
export function named(list: readonly string[]): Named | undefined {
  return list.length === 0 ? undefined : { count: list.length, digest: digests(list)[list.length - 1] };
}

// --------------------------------------------------------------- answers

function count(j: unknown): number | undefined {
  return typeof j === "number" && Number.isSafeInteger(j) && j >= 0 ? j : undefined;
}

/** The number of `{"integer": "<decimal>"}` when it is one that a number
 * holds exactly, as {@link valueFrom} then {@link fromValue} give it, without
 * a `bigint` on the way; `undefined` for anything else, which they decide.
 * A number that is whole, in the safe range and spelled back as the very
 * same text is that decimal: no sign of `-0`, no leading zero, no exponent. */
function safeInteger(cell: unknown): number | undefined {
  const s = (cell as { integer?: unknown }).integer;
  if (typeof s !== "string") return undefined;
  const n = +s;
  if (!(n >= -MAX_SAFE && n <= MAX_SAFE) || n % 1 !== 0 || `${n}` !== s) return undefined;
  // Its own field and its only one: what every object inherits is no value.
  return Object.hasOwn(cell as object, "integer") && Object.keys(cell as object).length === 1 ? n : undefined;
}

function decodeOutcome(j: unknown, rows: boolean): Outcome | undefined {
  if (!rows) {
    if (!only(j, ["changes"])) return undefined;
    const n = count(j.changes);
    return n === undefined ? undefined : { changes: n };
  }
  if (!only(j, ["columns", "rows"])) return undefined;
  const { columns, rows: list } = j;
  if (!Array.isArray(columns) || !columns.every((c) => typeof c === "string" && wellFormed(c))) return undefined;
  if (!Array.isArray(list)) return undefined;
  const out: SqlValue[][] = [];
  for (const row of list) {
    if (!Array.isArray(row) || row.length !== columns.length) return undefined;
    const values = new Array<SqlValue>(row.length);
    for (let i = 0; i < row.length; i++) {
      const cell: unknown = row[i];
      // Text and null are themselves; any other value goes the long way.
      if (cell === null) {
        values[i] = null;
      } else if (typeof cell === "string") {
        if (!wellFormed(cell)) return undefined;
        values[i] = cell;
      } else {
        const n = safeInteger(cell);
        if (n !== undefined) {
          values[i] = n;
          continue;
        }
        const v = valueFrom(cell);
        if (v === undefined) return undefined;
        values[i] = fromValue(v);
      }
    }
    out.push(values);
  }
  return { columns: columns as string[], rows: out };
}

function decodeError(status: number, j: unknown): DbError | undefined {
  if (!only(j, ["error", "kind", "statement", "message"])) return undefined;
  const { error, kind, message } = j;
  if (typeof message !== "string" || typeof error !== "string") return undefined;
  if (![message, error, kind].every((t) => typeof t !== "string" || wellFormed(t))) return undefined;
  let statement: number | undefined;
  if (j.statement !== undefined) {
    statement = count(j.statement);
    if (statement === undefined) return undefined;
  }
  switch (error) {
    case "sql":
      if (typeof kind !== "string" || !KINDS.includes(kind)) return undefined;
      return new DbError("sql", message, { sqlKind: kind as SqlErrorKind, statement });
    case "not-allowed":
      if (statement === undefined) return undefined;
      return new DbError("not-allowed", message, { statement });
    case "too-large":
      return new DbError("too-large", message);
    case "unknown-outcome":
      return new DbError("call", message);
    default:
      return new DbError("refused", message, { status });
  }
}

/** A 200 that cannot be read. It says that the statements ran, so it is no refusal. */
export function badReply(): DbError {
  return new DbError("call", "database answered 200: malformed reply from database");
}

/** Reads a database's answer to `statements`; throws `DbError`. */
export function decodeReply(status: number, body: Uint8Array, statements: readonly Statement[]): Outcome[] {
  let j: unknown;
  try {
    j = JSON.parse(strict.decode(body));
  } catch {
    j = undefined;
  }
  if (status !== 200) {
    throw (j !== undefined && decodeError(status, j)) || new DbError("refused", lossy(body), { status });
  }
  if (!only(j, ["results"]) || !Array.isArray(j.results) || j.results.length !== statements.length) throw badReply();
  return j.results.map((r: unknown, i: number) => {
    const o = decodeOutcome(r, statements[i].rows === true);
    if (o === undefined) throw badReply();
    return o;
  });
}

// ------------------------------------------------------------- migrations

export const MIGRATE = "/wasmkeep-db/v1/migrate";

/** {@link encodeRequest}, by a client with these migrations. */
export function encodeNamed(statements: readonly Statement[], n: Named | undefined): string {
  const body = encodeRequest(statements);
  return n === undefined ? body : `${body.slice(0, -1)},"migrations":{"count":${n.count},"digest":"${n.digest}"}}`;
}

function parsed(body: Uint8Array): unknown {
  try {
    return JSON.parse(strict.decode(body));
  } catch {
    return undefined;
  }
}

/** The `error` of an answer that is one. */
export function codeOf(body: Uint8Array): unknown {
  const j = parsed(body);
  return typeof j === "object" && j !== null ? (j as { error?: unknown }).error : undefined;
}

/** `f`, whose error says so if the answer `body` is that of a class from before
 * a client could have migrations. */
export function explaining<T>(body: Uint8Array, f: () => T): T {
  try {
    return f();
  } catch (e) {
    const code = codeOf(body);
    if (!(e instanceof DbError) || e.kind !== "refused" || (code !== "bad-request" && code !== "not-found")) throw e;
    throw new DbError(
      "refused",
      `${e.detail} (a database class that is older than this client takes no migrations from it: ` +
        "deploy db.wasm of 0.21 or later, or leave them out of the client)",
      { status: e.status },
    );
  }
}

/** How many migrations an answer of {@link MIGRATE} says were applied. */
export function decodeMigrated(status: number, body: Uint8Array): number {
  return explaining(body, () => {
    if (status !== 200) decodeReply(status, body, []);
    const j = parsed(body);
    const count = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
    if (!only(j, ["applied", "count"]) || !count(j.count) || !count(j.applied)) throw migrateCallFailed(badReply().message);
    return j.applied;
  });
}

/** The error of a call to {@link MIGRATE} that failed, or whose outcome is not known. */
export function migrateCallFailed(e: string): DbError {
  return new DbError(
    "call",
    `migrations: ${e}. Nothing else of this request ran, and each migration is applied once: it is safe to send again`,
  );
}
