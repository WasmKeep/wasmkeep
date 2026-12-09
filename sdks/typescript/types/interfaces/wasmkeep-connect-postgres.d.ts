/// <reference path="./wasmkeep-connect-types.d.ts" />
declare module 'wasmkeep:connect/postgres@0.1.0' {
  /**
   * One statement that returns rows, on a pooled connection.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function query(binding: string, sql: string, params: Array<Value>, options: Options): Rows;
  /**
   * One statement that returns no rows; returns the rows changed.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function exec(binding: string, sql: string, params: Array<Value>, options: Options): bigint;
  /**
   * Several statements in one transaction, in order, with no code
   * between them: all kept, or none. One outcome per statement.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function batch(binding: string, statements: Array<Statement>, options: Options): Array<Outcome>;
  export type ConnectError = import('wasmkeep:connect/types@0.1.0').ConnectError;
  /**
   * A value, as a parameter or in a row. Types without a case travel
   * as their text form (`text`), and Postgres casts a text parameter
   * where the statement says so (`$1::inet`).
   */
  export type Value = ValueNull | ValueBoolean | ValueInt16 | ValueInt32 | ValueInt64 | ValueFloat32 | ValueFloat64 | ValueText | ValueBytea | ValueNumeric | ValueUuid | ValueJson | ValueDate | ValueTime | ValueTimestamp | ValueTimestamptz | ValueOther;
  export interface ValueNull {
    tag: 'null',
  }
  export interface ValueBoolean {
    tag: 'boolean',
    val: boolean,
  }
  export interface ValueInt16 {
    tag: 'int16',
    val: number,
  }
  export interface ValueInt32 {
    tag: 'int32',
    val: number,
  }
  export interface ValueInt64 {
    tag: 'int64',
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
  export interface ValueText {
    tag: 'text',
    val: string,
  }
  export interface ValueBytea {
    tag: 'bytea',
    val: Uint8Array,
  }
  /**
   * Exact decimal text: `-12.50`, `NaN`.
   */
  export interface ValueNumeric {
    tag: 'numeric',
    val: string,
  }
  /**
   * `xxxxxxxx-xxxx-...`, lowercase.
   */
  export interface ValueUuid {
    tag: 'uuid',
    val: string,
  }
  /**
   * `json` and `jsonb`, as text.
   */
  export interface ValueJson {
    tag: 'json',
    val: string,
  }
  /**
   * ISO 8601: `2026-11-14`, `13:05:00.25`.
   */
  export interface ValueDate {
    tag: 'date',
    val: string,
  }
  export interface ValueTime {
    tag: 'time',
    val: string,
  }
  /**
   * Without time zone, ISO 8601, microseconds.
   */
  export interface ValueTimestamp {
    tag: 'timestamp',
    val: string,
  }
  /**
   * Microseconds since the Unix epoch, UTC.
   */
  export interface ValueTimestamptz {
    tag: 'timestamptz',
    val: bigint,
  }
  /**
   * A column of a type with no case above: its type OID and text.
   */
  export interface ValueOther {
    tag: 'other',
    val: [number, string],
  }
  export interface Column {
    name: string,
    /**
     * The type OID, as Postgres sends it.
     */
    typeOid: number,
  }
  export interface Rows {
    columns: Array<Column>,
    values: Array<Array<Value>>,
  }
  export interface Statement {
    sql: string,
    params: Array<Value>,
    /**
     * Answer rows (a `SELECT`, or `RETURNING`), else the count.
     */
    rows: boolean,
  }
  export type Outcome = OutcomeRows | OutcomeChanged;
  export interface OutcomeRows {
    tag: 'rows',
    val: Rows,
  }
  export interface OutcomeChanged {
    tag: 'changed',
    val: bigint,
  }
  export interface SqlError {
    /**
     * The SQLSTATE code: `23505` for a unique violation.
     */
    sqlstate: string,
    message: string,
    detail?: string,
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
