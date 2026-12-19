/// <reference path="./wasmkeep-connect-types.d.ts" />
declare module 'wasmkeep:connect/redis@0.1.0' {
  /**
   * One command: `["SET", "k", "v", "NX"]`.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function command(binding: string, args: Array<Uint8Array>, options: Options): Reply;
  /**
   * Several commands in one round trip, in order, not atomic: another
   * client's command can run between two of them. One result each: its
   * reply, or the server's error. A refused command refuses the whole
   * call before anything is sent.
   *
   * @throws {globalThis.Error & { payload: ConnectError }} The error of the result, as the `payload` of the thrown error.
   */
  export function pipeline(binding: string, commands: Array<Array<Uint8Array>>, options: Options): Array<Result<Reply, string>>;
  /**
   * Several commands as `MULTI` ... `EXEC` on one connection: run
   * together, with no other client's command between them. One result
   * each. As in Redis, a command that fails at run time does not undo
   * the others. None runs, and the call returns an error with the
   * server's first word, when the server refuses `MULTI` (`unavailable` for
   * a server loading or busy, else `not-allowed`) or a command while
   * queueing (`not-allowed`: a wrong number of arguments, no
   * permission, out of memory). `unknown-outcome` and `timeout` mean
   * the whole block ran or none of it did, never a part.
   *
   * @throws {globalThis.Error & { payload: ConnectError }} The error of the result, as the `payload` of the thrown error.
   */
  export function atomic(binding: string, commands: Array<Array<Uint8Array>>, options: Options): Array<Result<Reply, string>>;
  export type ConnectError = import('wasmkeep:connect/types@0.1.0').ConnectError;
  /**
   * One node of a reply. A reply nests (an `EXEC`'s answer, a stream
   * entry, a script's table) and WIT cannot, so a reply is its nodes in
   * order: an `array(n)` or `map(n)` is followed by its n children (2n
   * for a map, key then value), each of which may itself be an array or
   * a map. The SDKs rebuild the tree.
   * 
   * The node speaks RESP2, where a reply is nil, a status, an integer,
   * a bulk string, an array or, inside an array, an error. `double`,
   * `boolean` and `map` are RESP3's, for a later release; a client
   * reads them already.
   */
  export type Node = NodeNil | NodeStatus | NodeInteger | NodeDouble | NodeBoolean | NodeBulk | NodeArray | NodeMap | NodeError;
  export interface NodeNil {
    tag: 'nil',
  }
  /**
   * A simple string: `OK`, `PONG`, `QUEUED`.
   */
  export interface NodeStatus {
    tag: 'status',
    val: string,
  }
  export interface NodeInteger {
    tag: 'integer',
    val: bigint,
  }
  export interface NodeDouble {
    tag: 'double',
    val: number,
  }
  export interface NodeBoolean {
    tag: 'boolean',
    val: boolean,
  }
  /**
   * A bulk string, as the server stored it (not always UTF-8).
   */
  export interface NodeBulk {
    tag: 'bulk',
    val: Uint8Array,
  }
  export interface NodeArray {
    tag: 'array',
    val: number,
  }
  export interface NodeMap {
    tag: 'map',
    val: number,
  }
  /**
   * An error inside an array, as a script's table can hold. An
   * error as the whole reply is the call's `server` error instead.
   */
  export interface NodeError {
    tag: 'error',
    val: string,
  }
  export interface Reply {
    nodes: Array<Node>,
  }
  export type Error = ErrorServer | ErrorConnect;
  /**
   * The server answered an error: `WRONGTYPE ...`.
   */
  export interface ErrorServer {
    tag: 'server',
    val: string,
  }
  export interface ErrorConnect {
    tag: 'connect',
    val: ConnectError,
  }
  export interface Options {
    /**
     * Milliseconds; default 2,000, never past the event's deadline.
     */
    timeoutMs?: number,
  }
  export type Result<T, E> = { tag: 'ok', val: T } | { tag: 'err', val: E };
}
