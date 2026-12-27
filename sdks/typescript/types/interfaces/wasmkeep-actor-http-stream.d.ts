declare module 'wasmkeep:actor/http-stream@0.2.0' {
  /**
   * Zero selects 10 seconds per wait and 16 MiB total. The limit can only be lowered.
   *
   * @throws {Error & { payload: Failure }} The error of the result, as the `payload` of the thrown error.
   */
  export function open(method: string, url: string, headers: Array<[string, string]>, body: Uint8Array, timeoutMs: number, limit: number): Head;
  /**
   * Collect up to 200 ms or 64 KiB. An empty list is idle. None ends the stream.
   *
   * @throws {Error & { payload: Failure }} The error of the result, as the `payload` of the thrown error.
   */
  export function read(handle: bigint): Uint8Array | undefined;
  /**
   * Same wait. Return whole events. A block over 64 KiB fails with too-large.
   *
   * @throws {Error & { payload: Failure }} The error of the result, as the `payload` of the thrown error.
   */
  export function events(handle: bigint): Array<ServerEvent> | undefined;
  /**
   * Release the connection and discard any unread data. Safe to repeat.
   */
  export function close(handle: bigint): void;
  /**
   * # Variants
   * 
   * ## `"not-allowed"`
   * 
   * ## `"unavailable"`
   * 
   * ## `"timeout"`
   * 
   * ## `"unknown-outcome"`
   * 
   * ## `"invalid-request"`
   * 
   * ## `"too-large"`
   */
  export type Kind = "not-allowed" | "unavailable" | "timeout" | "unknown-outcome" | "invalid-request" | "too-large";
  /**
   * # Variants
   * 
   * ## `"no"`
   * 
   * ## `"maybe"`
   */
  export type Sent = "no" | "maybe";
  export interface Failure {
    kind: Kind,
    sent: Sent,
    /**
     * Body bytes consumed, including partial events.
     */
    bytesRead: number,
  }
  export interface Head {
    handle: bigint,
    status: number,
    headers: Array<[string, string]>,
  }
  export interface ServerEvent {
    event: string,
    data: string,
    id: string,
    retry?: number,
  }
}
