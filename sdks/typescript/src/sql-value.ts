// SQL values, as both the actor's own `storage` and the database client
// (`db.Client`) bind and read them: one rule for numbers, so a value binds
// as the same SQL type either way. Pure: no host imports and nothing run at
// load time, so it costs an actor bundle nothing it does not use.

import type { Value } from "wasmkeep:actor/types@0.2.0";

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
  // Any realm's bytes: on StarlingMonkey, blobs read from `storage` are
  // Uint8Arrays of another realm, which `instanceof` does not recognize.
  if (ArrayBuffer.isView(v)) return { tag: "blob", val: new Uint8Array(v.buffer, v.byteOffset, v.byteLength) };
  throw new TypeError(`not a SQL value: ${typeof v}`);
}

/** A SQL value as a `SqlValue`: integers past 2^53 stay `bigint`. */
export function fromSql(v: Value): SqlValue {
  switch (v.tag) {
    case "null":
      return null;
    case "integer":
      return v.val >= BigInt(Number.MIN_SAFE_INTEGER) && v.val <= BigInt(Number.MAX_SAFE_INTEGER)
        ? Number(v.val)
        : v.val;
    case "real":
    case "text":
    case "blob":
      return v.val;
  }
}

/** One row as an object keyed by column name, in column order (a repeated
 * name keeps its last value). Every name becomes an own field, `__proto__`
 * too, rather than reaching the prototype's setter. */
export function rowObject<T>(columns: readonly string[], values: readonly T[]): Record<string, T> {
  const row: Record<string, T> = {};
  columns.forEach((c, i) => {
    if (c === "__proto__") {
      Object.defineProperty(row, c, { value: values[i], writable: true, enumerable: true, configurable: true });
    } else {
      row[c] = values[i];
    }
  });
  return row;
}
