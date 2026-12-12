/// <reference path="./wasmkeep-connect-postgres.d.ts" />
/// <reference path="./wasmkeep-connect-types.d.ts" />
declare module 'wasmkeep:connect/postgres-transactions@0.1.0' {
  /**
   * Begins a transaction on a connection of `binding`; `options` bound
   * the wait for a connection and the `BEGIN`.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function begin(binding: string, options: Options): Transaction;
  export type ConnectError = import('wasmkeep:connect/types@0.1.0').ConnectError;
  export type Value = import('wasmkeep:connect/postgres@0.1.0').Value;
  export type Rows = import('wasmkeep:connect/postgres@0.1.0').Rows;
  export type Error = import('wasmkeep:connect/postgres@0.1.0').Error;
  export type Options = import('wasmkeep:connect/postgres@0.1.0').Options;
  
  /**
  * An open transaction, on a connection lent to this event alone.
  * After `commit`, `rollback`, its timeout or the end of its event,
  * every call on it answers an error (`timeout` after its timeout,
  * `not-allowed` otherwise).
  */
  export class Transaction implements Disposable {
    /**
     * This type does not have a public constructor.
     */
    private constructor();
    /**
    * One statement that returns rows, inside the transaction.
    *
    * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
    */
    query(sql: string, params: Array<Value>, options: Options): Rows;
    /**
    * One statement that returns no rows, inside the transaction;
    * returns the rows changed.
    *
    * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
    */
    exec(sql: string, params: Array<Value>, options: Options): bigint;
    /**
    * Commits, and returns the connection to the pool. A `sql` error
    * (a deferred constraint, or a transaction an earlier statement's
    * error aborted) means nothing was kept.
    *
    * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
    */
    commit(): void;
    /**
    * Rolls back, and returns the connection to the pool.
    *
    * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
    */
    rollback(): void;
    [Symbol.dispose](): void;
  }
}
