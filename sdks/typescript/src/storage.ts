// The actor's private SQLite database (`storage`), over the host's
// `wasmkeep:actor/storage`. Re-exported by the package's main entry.

import * as wkStorage from "wasmkeep:actor/storage@0.2.0";
import type { Value } from "wasmkeep:actor/types@0.2.0";
import { fromSql, rowObject, sqlValue, type SqlValue } from "./sql-value";

/** A value bound to or read from SQL. Integers that do not fit a JS number
 * exactly are `bigint`. */
export type { SqlValue };

/** One row, by column name. */
export type Row = Record<string, SqlValue>;

/** A failed SQL statement. `kind` is one of: syntax, constraint, bind,
 * multiple-statements, quota-exceeded, not-allowed, internal. */
export class SqlError extends Error {
  constructor(
    readonly kind: string,
    message: string,
  ) {
    super(message);
    this.name = "SqlError";
  }
}

const toValue = (v: SqlValue): Value => sqlValue(v);

function sql<T>(f: () => T): T {
  try {
    return f();
  } catch (e) {
    // jco throws WIT errors as an object whose `payload` is the error value.
    const p = (e as { payload?: { kind?: string; message?: string } }).payload;
    if (p && typeof p.message === "string") throw new SqlError(p.kind ?? "internal", p.message);
    throw e;
  }
}

/** The actor's private SQLite database. */
export const storage = {
  /** Runs a statement that returns no rows; returns the rows changed. */
  exec(statement: string, ...params: SqlValue[]): number {
    return Number(sql(() => wkStorage.exec(statement, params.map(toValue))));
  },
  /** Like `exec`, but returns only once the write is durable (replicated to
   * the cluster's bucket, or fsynced on a single node). Inside a transaction
   * it takes only `COMMIT` (or `END`), which makes the whole transaction
   * durable.
   * In a class with gated writes it returns once the write is committed on this
   * node: the host holds back what leaves the actor until the bucket has the
   * write, and flush is the call that waits for the bucket. */
  execDurable(statement: string, ...params: SqlValue[]): number {
    return Number(sql(() => wkStorage.execDurable(statement, params.map(toValue))));
  },
  /** Runs a statement and returns its rows as objects. */
  query(statement: string, ...params: SqlValue[]): Row[] {
    const rows = sql(() => wkStorage.query(statement, params.map(toValue)));
    return rows.values.map((values) => rowObject(rows.columns, values.map(fromSql)));
  },
  /** Deletes this actor once the current event ends. */
  deleteSelf(): void {
    wkStorage.deleteSelf();
  },
  /** Deletes this actor now, and returns only once the delete is durable
   * (recorded in the cluster's bucket, or the files removed and fsynced on
   * a single node). Later storage calls in the same event throw
   * `not-allowed`. Throws a `SqlError`: `not-allowed` inside a transaction
   * (nothing changed), `internal` when the delete is not known to be
   * durable (calling it again is safe). */
  deleteSelfDurable(): void {
    sql(() => wkStorage.deleteSelfDurable());
  },
  /** Returns once every write this actor committed before the call is
   * durable (in the cluster's bucket, or fsynced on a single node), without
   * running a statement. Throws a `SqlError`: `not-allowed` inside a
   * transaction, `internal` when those writes are not known to be durable
   * (fail the request; a message starting `not durable: still uploading`
   * means the writes stay committed and usually become durable soon after).
   * Needs a node of the same release: a component built with this SDK
   * imports it even when it never calls it. */
  flush(): void {
    sql(() => wkStorage.flush());
  },
};
