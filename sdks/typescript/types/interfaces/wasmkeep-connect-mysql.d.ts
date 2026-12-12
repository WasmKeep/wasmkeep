/// <reference path="./wasmkeep-connect-types.d.ts" />
declare module 'wasmkeep:connect/mysql@0.1.0' {
  /**
   * One statement that returns rows, on a pooled connection.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function query(binding: string, sql: string, params: Array<Value>, options: Options): Rows;
  /**
   * One statement that returns no rows.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function exec(binding: string, sql: string, params: Array<Value>, options: Options): Changed;
  /**
   * Several statements in one transaction, in order, with no code
   * between them: all kept, or none. One outcome per statement.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function batch(binding: string, statements: Array<Statement>, options: Options): Array<Outcome>;
  export type ConnectError = import('wasmkeep:connect/types@0.1.0').ConnectError;
  /**
   * A value, as a parameter or in a row.
   */
  export type Value = ValueNull | ValueInt64 | ValueUint64 | ValueFloat32 | ValueFloat64 | ValueDecimal | ValueText | ValueBytes | ValueJson | ValueDate | ValueTime | ValueDatetime;
  export interface ValueNull {
    tag: 'null',
  }
  /**
   * `TINYINT` to `BIGINT`.
   */
  export interface ValueInt64 {
    tag: 'int64',
    val: bigint,
  }
  /**
   * The same, `UNSIGNED`, and `YEAR`.
   */
  export interface ValueUint64 {
    tag: 'uint64',
    val: bigint,
  }
  export interface ValueFloat32 {
    tag: 'float32',
    val: number,
  }
  export interface ValueFloat64 {
    tag: 'float64',
    val: number,
  }
  /**
   * `DECIMAL`, as exact decimal text: `-12.50`.
   */
  export interface ValueDecimal {
    tag: 'decimal',
    val: string,
  }
  /**
   * `CHAR`, `VARCHAR`, `TEXT`, `ENUM` and `SET`, in any character
   * set but `binary`.
   */
  export interface ValueText {
    tag: 'text',
    val: string,
  }
  /**
   * `BINARY`, `VARBINARY`, `BLOB`, `BIT`, and the spatial types (as
   * MySQL stores them).
   */
  export interface ValueBytes {
    tag: 'bytes',
    val: Uint8Array,
  }
  /**
   * `JSON`, as text.
   */
  export interface ValueJson {
    tag: 'json',
    val: string,
  }
  /**
   * `2026-11-14`. MySQL's zero date is `0000-00-00`.
   */
  export interface ValueDate {
    tag: 'date',
    val: string,
  }
  /**
   * `13:05:00.25`. A `TIME` is a duration: it may be negative and
   * pass 24 hours (`-838:59:59`).
   */
  export interface ValueTime {
    tag: 'time',
    val: string,
  }
  /**
   * `DATETIME` and `TIMESTAMP`, ISO 8601 without a zone, to the
   * microsecond: `2026-11-14T13:05:00.25`. The node sets the
   * session's time zone to UTC, so a `TIMESTAMP` reads in UTC.
   */
  export interface ValueDatetime {
    tag: 'datetime',
    val: string,
  }
  export interface Column {
    name: string,
    /**
     * The column type, as MySQL sends it (`3` for `INT`, `253` for
     * `VARCHAR`).
     */
    typeCode: number,
    /**
     * The column flags, as MySQL sends them (`32` is `UNSIGNED`).
     */
    flags: number,
  }
  export interface Rows {
    columns: Array<Column>,
    values: Array<Array<Value>>,
  }
  export interface Statement {
    sql: string,
    params: Array<Value>,
    /**
     * Answer rows (a `SELECT`), else the count.
     */
    rows: boolean,
  }
  /**
   * What a statement that returns no rows did.
   */
  export interface Changed {
    /**
     * The rows the statement matched, as PostgreSQL counts them: an
     * `UPDATE` that sets a row to the value it had counts it.
     */
    rows: bigint,
    /**
     * The `AUTO_INCREMENT` value the statement generated (the first
     * one, for several rows), if it generated one.
     */
    lastInsertId?: bigint,
  }
  export type Outcome = OutcomeRows | OutcomeChanged;
  export interface OutcomeRows {
    tag: 'rows',
    val: Rows,
  }
  export interface OutcomeChanged {
    tag: 'changed',
    val: Changed,
  }
  export interface SqlError {
    /**
     * The MySQL error number: `1062` for a duplicate key.
     */
    code: number,
    /**
     * The SQLSTATE: `23000` for a duplicate key.
     */
    sqlstate: string,
    message: string,
    /**
     * The failed statement's index, in a batch.
     */
    statement?: number,
  }
  export type Error = ErrorSql | ErrorConnect;
  export interface ErrorSql {
    tag: 'sql',
    val: SqlError,
  }
  export interface ErrorConnect {
    tag: 'connect',
    val: ConnectError,
  }
  export interface Options {
    /**
     * Milliseconds; default 5,000, never past the event's deadline.
     */
    timeoutMs?: number,
  }
}
