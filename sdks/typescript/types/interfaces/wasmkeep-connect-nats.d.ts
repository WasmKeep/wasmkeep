/// <reference path="./wasmkeep-connect-types.d.ts" />
declare module 'wasmkeep:connect/nats@0.1.0' {
  /**
   * Publishes one message: `none` without `jetstream`, the stream's
   * acknowledgement with it. A message over the server's largest
   * payload is `too-large`, and not sent.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function publish(binding: string, subject: string, headers: Array<Header>, payload: Uint8Array, options: PublishOptions): Ack | undefined;
  /**
   * Publishes one message with a reply subject the node owns, and waits
   * for the first reply under the timeout (`timeout` if none came).
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function request(binding: string, subject: string, headers: Array<Header>, payload: Uint8Array, options: RequestOptions): Reply;
  export type ConnectError = import('wasmkeep:connect/types@0.1.0').ConnectError;
  /**
   * A message header. A name may come more than once.
   */
  export interface Header {
    name: string,
    value: string,
  }
  export interface PublishOptions {
    /**
     * Milliseconds; default 2,000, never past the event's deadline.
     */
    timeoutMs?: number,
    /**
     * Wait for the acknowledgement of the JetStream stream that holds
     * the subject, and return it. Without it, `publish` returns once
     * the server has the message (it answered a flush), which says
     * nothing of a stream: the node does not ask whether the subject
     * belongs to one.
     */
    jetstream: boolean,
  }
  /**
   * A JetStream stream's acknowledgement of a published message.
   */
  export interface Ack {
    stream: string,
    sequence: bigint,
    /**
     * The stream already held a message with this `Nats-Msg-Id`
     * within its duplicate window, and kept the earlier one.
     */
    duplicate: boolean,
  }
  export interface RequestOptions {
    /**
     * Milliseconds; default 2,000, never past the event's deadline.
     */
    timeoutMs?: number,
  }
  export interface Reply {
    headers: Array<Header>,
    payload: Uint8Array,
  }
  export interface JetstreamError {
    /**
     * The status code: `503`, `400`.
     */
    code: number,
    /**
     * JetStream's own error code: `10071` for a wrong last sequence.
     */
    errCode: number,
    description: string,
  }
  export type Error = ErrorServer | ErrorNoResponders | ErrorJetstream | ErrorConnect;
  /**
   * The server refused the message: `Permissions Violation for
   * Publish to "orders"`.
   */
  export interface ErrorServer {
    tag: 'server',
    val: string,
  }
  /**
   * Nobody listens: no subscriber for a request, or no stream for a
   * publish that asked for its acknowledgement. Nothing was kept.
   */
  export interface ErrorNoResponders {
    tag: 'no-responders',
  }
  /**
   * The stream refused the message, and did not keep it.
   */
  export interface ErrorJetstream {
    tag: 'jetstream',
    val: JetstreamError,
  }
  export interface ErrorConnect {
    tag: 'connect',
    val: ConnectError,
  }
}
