// SQL values, as both the actor's own `storage` and the database client
// (`db.Client`) bind and read them: one rule for numbers, so a value binds
// as the same SQL type either way. Pure: no host imports and nothing run at
// load time, so it costs an actor bundle nothing it does not use.

import type { Value } from "wasmkeep:actor/types@0.2.0";
import { own } from "./bytes";

/** A value bound to or read from SQL. Integers that do not fit a JS number
 * exactly are `bigint`; a boolean binds as 1 or 0. */
export type SqlValue = null | number | bigint | string | Uint8Array | boolean;

/** A value as SQL: a safe integer (at most 2^53 - 1 either way) is an
 * integer, any other number a real (a whole number past 2^53 may already
 * have been rounded: pass a `bigint` for an exact integer); a `bigint` is
 * an integer, a boolean 1 or 0, any byte view a blob. */
export function sqlValue(v: SqlValue | undefined): Value {
  if (v === null || v === undefined) return { tag: "null" };
  if (typeof v === "boolean") return { tag: "integer", val: v ? 1n : 0n };
  if (typeof v === "bigint") return { tag: "integer", val: v };
  if (typeof v === "number") return Number.isSafeInteger(v) ? { tag: "integer", val: BigInt(v) } : { tag: "real", val: v };
  if (typeof v === "string") return { tag: "text", val: v };
  // Any view, of any realm.
  if (ArrayBuffer.isView(v)) return { tag: "blob", val: new Uint8Array(v.buffer, v.byteOffset, v.byteLength) };
  throw new TypeError(`not a SQL value: ${typeof v}`);
}

const MAX_SAFE = Number.MAX_SAFE_INTEGER;

/** A SQL value as a `SqlValue`: integers past 2^53 stay `bigint`. */
export function fromSql(v: Value): SqlValue {
  switch (v.tag) {
    case "integer": {
      // As a number when that is exact. Compared as numbers, which costs the
      // interpreter no `bigint` per value: an integer past the safe range
      // rounds to 2^53 or beyond, never back into it.
      const n = Number(v.val);
      return n >= -MAX_SAFE && n <= MAX_SAFE ? n : v.val;
    }
    case "text":
    case "real":
      return v.val;
    case "null":
      return null;
    case "blob":
      return own(v.val);
  }
}

/** Sets `row[name]` as an own field, `__proto__` too, rather than reaching
 * the prototype's setter. */
function setField<T>(row: Record<string, T>, name: string, value: T): void {
  if (name === "__proto__") {
    Object.defineProperty(row, name, { value, writable: true, enumerable: true, configurable: true });
  } else {
    row[name] = value;
  }
}

/** One row as an object keyed by column name, in column order (a repeated
 * name keeps its last value). Every name becomes an own field, `__proto__`
 * too, rather than reaching the prototype's setter. */
export function rowObject<T>(columns: readonly string[], values: readonly T[]): Record<string, T> {
  const row: Record<string, T> = {};
  for (let i = 0; i < columns.length; i++) setField(row, columns[i], values[i]);
  return row;
}

/** The rows of a result as {@link rowObject} makes them, each value through
 * {@link fromSql}: one pass, with no array or closure per row. */
export function sqlRows(columns: readonly string[], rows: readonly (readonly Value[])[]): Record<string, SqlValue>[] {
  const width = columns.length;
  const plain = !columns.includes("__proto__");
  const out = new Array<Record<string, SqlValue>>(rows.length);
  for (let r = 0; r < rows.length; r++) {
    const values = rows[r];
    const row: Record<string, SqlValue> = {};
    if (plain) for (let i = 0; i < width; i++) row[columns[i]] = fromSql(values[i]);
    else for (let i = 0; i < width; i++) setField(row, columns[i], fromSql(values[i]));
    out[r] = row;
  }
  return out;
}
