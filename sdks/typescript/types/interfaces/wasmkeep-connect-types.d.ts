declare module 'wasmkeep:connect/types@0.1.0' {
  export type ConnectError = ConnectErrorNotAllowed | ConnectErrorUnavailable | ConnectErrorTimeout | ConnectErrorUnknownOutcome | ConnectErrorTooLarge;
  /**
   * The binding does not exist, the caller's class is not listed,
   * it has no URL, or the call is refused as asked (a statement
   * that controls the transaction).
   */
  export interface ConnectErrorNotAllowed {
    tag: 'not-allowed',
    val: string,
  }
  /**
   * No byte of this call can have reached the server: no
   * connection in time, the connect refused (unreachable, TLS,
   * authentication), the node too busy, or the node no longer
   * holds this actor. Safe to retry.
   */
  export interface ConnectErrorUnavailable {
    tag: 'unavailable',
    val: string,
  }
  /**
   * The deadline passed after the call was sent. Whatever the
   * statement does may have happened, and may still happen.
   */
  export interface ConnectErrorTimeout {
    tag: 'timeout',
  }
  /**
   * The connection broke when a byte of the call may already
   * have left. Whatever the statement does may have happened.
   */
  export interface ConnectErrorUnknownOutcome {
    tag: 'unknown-outcome',
    val: string,
  }
  /**
   * The request or the answer passed a limit. A request over a
   * limit is not sent. An answer over a limit: in `batch`, nothing
   * is kept; in `query`, the statement ran and what it changed may
   * have been kept, only its rows are lost.
   */
  export interface ConnectErrorTooLarge {
    tag: 'too-large',
  }
}
