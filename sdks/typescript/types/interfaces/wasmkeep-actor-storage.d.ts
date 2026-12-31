/// <reference path="./wasmkeep-actor-types.d.ts" />
declare module 'wasmkeep:actor/storage@0.2.0' {
  /**
   * Runs a statement that returns no rows; returns the number of rows
   * changed. Returns once the write is committed to the local database.
   * Its upload follows: when the event ends in a class with strict writes
   * (the default) or `peer-held` ones, behind later events in one with
   * batched or `gated` writes. In a class with `gated` writes nothing
   * that leaves the actor is sent before that upload is in the bucket.
   *
   * @throws {Error & { payload: SqlError }} The error of the result, as the `payload` of the thrown error.
   */
  export function exec(sql: string, params: Array<Value>): bigint;
  /**
   * Like `exec`, but returns only once the write is durable: replicated to
   * the bucket when the node has one, fsynced locally when it does not.
   * Not so in a class with `gated` writes: there it returns once the
   * write is committed on this node, as `exec` does, and the bucket may
   * not have it yet. The host instead holds back everything that leaves
   * the actor (its answer, a call, a request, a message, a file) until
   * the bucket has the write. Code that must know that the bucket has it
   * calls `flush`.
   * Inside a transaction it takes only `COMMIT` (or `END`), and makes the
   * whole transaction durable; any other statement there is refused with
   * `not-allowed` before it runs. Outside one it does not take a
   * statement that opens or controls a transaction (`BEGIN`, `SAVEPOINT`):
   * run those with `exec`. `internal` means the write is committed here
   * but not known to be durable: fail the request. In a class with strict
   * writes replication then stopped, and the actor is restored from the
   * bucket by its next event. In one with batched writes it is `exec`
   * then `flush`, and its `internal` means what `flush`'s does. In one
   * with `peer-held` writes it returns once another node of the cluster
   * (the tenure's witness) holds the write fsynced, the bucket's upload
   * following; a tenure without a witness, or whose witness stopped
   * answering, waits for the bucket as a strict class does. Such a write
   * is lost only if this node and the witness are both lost before its
   * upload lands. In one with `gated` writes an upload that fails is not
   * reported here, since the call returned before it: whoever waits for
   * the event's answer is told that its outcome is unknown.
   *
   * @throws {Error & { payload: SqlError }} The error of the result, as the `payload` of the thrown error.
   */
  export function execDurable(sql: string, params: Array<Value>): bigint;
  /**
   * Runs a statement and returns its rows.
   *
   * @throws {Error & { payload: SqlError }} The error of the result, as the `payload` of the thrown error.
   */
  export function query(sql: string, params: Array<Value>): Rows;
  /**
   * Deletes this actor: its database is removed once the current event
   * ends, and its pending alarm is cleared. The next event to this address
   * starts a fresh actor.
   */
  export function deleteSelf(): void;
  /**
   * Deletes this actor now, and returns only once the delete is
   * durable: recorded in the bucket when the node has one (the next
   * event, wherever it runs, starts a fresh actor), the files removed
   * and fsynced when it does not. Its pending alarm is cleared. Later
   * storage calls in the same event are refused with `not-allowed`;
   * `get-alarm` then returns none, and `set-alarm` and `clear-alarm` do
   * nothing. Refused with `not-allowed` inside an open transaction,
   * changing nothing. `internal` means the delete is not known to be
   * durable (it may still land): the actor is restored from the bucket
   * by its next event, and calling this again is safe.
   *
   * @throws {Error & { payload: SqlError }} The error of the result, as the `payload` of the thrown error.
   */
  export function deleteSelfDurable(): void;
  /**
   * Returns once every write this actor committed before the call is
   * durable: in the bucket, uploaded while this node held the actor, when
   * the node has one; fsynced locally when it does not. Refused with
   * `not-allowed` inside an open transaction. `internal` means what was
   * committed since the last durable point is not known to be durable:
   * fail the request. A message starting `not durable: still uploading`
   * means the wait ran out while the upload went on: the writes stay
   * committed here, later events see them, and they usually become
   * durable soon after. Any other `internal` means replication stopped:
   * the actor's state is then whatever the bucket holds. Its meaning does
   * not change in a class with `peer-held` writes: it waits for the
   * bucket, which is how such a class asks for the bucket by name. Nor
   * does it change in one with `gated` writes, where it is the call
   * that waits for the bucket.
   *
   * @throws {Error & { payload: SqlError }} The error of the result, as the `payload` of the thrown error.
   */
  export function flush(): void;
  export type Value = import('wasmkeep:actor/types@0.2.0').Value;
  export type Rows = import('wasmkeep:actor/types@0.2.0').Rows;
  export type SqlError = import('wasmkeep:actor/types@0.2.0').SqlError;
}
