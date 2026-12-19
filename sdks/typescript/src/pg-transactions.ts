/**
 * PostgreSQL transactions across calls (ADR 0032, section 6): `begin` lends
 * one pooled connection of a binding to this event, the statements run on
 * it with code between them, and `commit` or `rollback` ends it.
 *
 * ```ts
 * import * as pgTransactions from "@wasmkeep/sdk/pg-transactions";
 *
 * const tx = pgTransactions.begin("main");
 * try {
 *   const [row] = pg.objects(tx.query("SELECT balance FROM accounts WHERE id = $1 FOR UPDATE", [id]));
 *   if (BigInt(row.balance as string) < amount) throw new Error("insufficient funds");
 *   tx.exec("UPDATE accounts SET balance = balance - $1 WHERE id = $2", [amount, id]);
 *   tx.commit();
 * } finally {
 *   tx.close(); // rolls back if not committed
 * }
 * ```
 *
 * What holds:
 * - one open transaction per event, across bindings; and while it is open,
 *   `pg.query`, `pg.exec` and `pg.batch` on its binding are refused
 *   (`not-allowed`): run the statement in the transaction;
 * - it lives at most the binding's `transaction-timeout-ms` from `begin`
 *   (default 5 s, at most 10 s), never past the event: the node then rolls
 *   it back, and every later call answers `timeout`;
 * - closed (`close`, `using`) or left open when the event ends or throws,
 *   it is rolled back;
 * - `commit` answers `unknown-outcome` when its answer is lost: the
 *   transaction may have been kept, so a retried transaction must be keyed;
 * - refused on a `read-only` binding, before anything is sent.
 *
 * A module of its own: a component that imports it imports
 * `wasmkeep:connect/postgres-transactions`, and is deployed only once every
 * node of the app carries transactions across calls.
 *
 * @module
 */

import * as wk from "wasmkeep:connect/postgres-transactions@0.1.0";
import { type Options, type Param, type Rows, lifted, rowsOf, toValue, wireOptions } from "./pg";

/** The symbol a host resource is let go by: `Symbol.dispose`, or, on an
 * engine without it, the one the bindings fall back on. Exported for the
 * tests, which cannot take `Symbol.dispose` away from node. */
export function disposeSymbol(symbols: { dispose?: symbol } = Symbol as { dispose?: symbol }): symbol {
  return symbols.dispose ?? Symbol.for("dispose");
}

const disposeHandle: symbol = disposeSymbol();

function host<T>(f: () => T): T {
  try {
    return f();
  } catch (e) {
    // An answer over a cap closes the transaction's connection: nothing
    // of it is kept, as for a batch.
    throw lifted(e, "batch");
  }
}

/** An open transaction, on a connection lent to this event alone. Every
 * method throws a `PgError`. After `commit`, `rollback`, its timeout or the
 * end of its event, every call on it throws (`timeout` after its timeout,
 * `not-allowed` otherwise). */
export class Transaction implements Disposable {
  #tx: wk.Transaction | undefined;
  #handle: symbol;

  /** @internal `handle`: the symbol host resources are let go by (the
   * tests give the fallback's). */
  constructor(tx: wk.Transaction, handle: symbol = disposeHandle) {
    this.#tx = tx;
    this.#handle = handle;
    // On an engine without `Symbol.dispose`, the symbol the bindings use
    // instead lets go of this one too.
    if (handle !== (Symbol as { dispose?: symbol }).dispose) {
      Object.defineProperty(this, handle, { value: () => this.close() });
    }
  }

  #open(): wk.Transaction {
    if (this.#tx === undefined) {
      throw lifted({ payload: { tag: "connect", val: { tag: "not-allowed", val: "the transaction is closed" } } }, "batch");
    }
    return this.#tx;
  }

  /** One statement that returns rows, inside the transaction. A `sql`
   * error aborts the transaction on the server: its later statements are
   * refused there, and `commit` keeps nothing. */
  query(sql: string, params: readonly Param[] = [], options: Options = {}): Rows {
    const values = params.map(toValue);
    const tx = this.#open();
    return rowsOf(host(() => tx.query(sql, values, wireOptions(options))));
  }

  /** One statement that returns no rows, inside the transaction; returns
   * the number of rows it changed. */
  exec(sql: string, params: readonly Param[] = [], options: Options = {}): number {
    const values = params.map(toValue);
    const tx = this.#open();
    return Number(host(() => tx.exec(sql, values, wireOptions(options))));
  }

  /** Commits, and gives the connection back. A `sql` error (a deferred
   * constraint, or a transaction an earlier error aborted) means nothing
   * was kept; `unknown-outcome`, that it may have been. */
  commit(): void {
    const tx = this.#open();
    try {
      host(() => tx.commit());
    } finally {
      this.close();
    }
  }

  /** Rolls back, and gives the connection back. */
  rollback(): void {
    const tx = this.#open();
    try {
      host(() => tx.rollback());
    } finally {
      this.close();
    }
  }

  /** Lets go of the transaction: rolled back if still open. Safe to call
   * more than once, and after `commit` or `rollback`. */
  close(): void {
    const tx = this.#tx;
    this.#tx = undefined;
    (tx as unknown as Record<symbol, (() => void) | undefined> | undefined)?.[this.#handle]?.();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

/** Begins a transaction on a connection of `binding`; `options` bound the
 * wait for a connection and the `BEGIN`. Throws a `PgError`. */
export function begin(binding: string, options: Options = {}): Transaction {
  return new Transaction(host(() => wk.begin(binding, wireOptions(options))));
}
