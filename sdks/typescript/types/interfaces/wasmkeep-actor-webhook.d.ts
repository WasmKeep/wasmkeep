declare module 'wasmkeep:actor/webhook@0.2.0' {
  /**
   * Check the raw body and all occurrences of the required headers.
   * Supply one to eight secrets. Any may match any of up to 16 tags.
   * The host checks signed Unix seconds against its clock. The default
   * tolerance is 300 seconds in either direction.
   *
   * @throws {Error & { payload: Reason }} The error of the result, as the `payload` of the thrown error.
   */
  export function verify(body: Uint8Array, headers: Array<[string, Uint8Array]>, secrets: Array<string>, scheme: Format, tolerance: number | undefined): Verified;
  /**
   * The first two forms name the signature header.
   */
  export type Format = FormatHex | FormatTimestamped | FormatStandard;
  /**
   * sha256= and 64 hex digits. Sign the raw body.
   */
  export interface FormatHex {
    tag: 'hex',
    val: string,
  }
  /**
   * t=seconds,v1=hex. Sign the timestamp, a dot and the body.
   */
  export interface FormatTimestamped {
    tag: 'timestamped',
    val: string,
  }
  /**
   * Standard Webhooks. Sign id.timestamp.body with the decoded base64 key.
   */
  export interface FormatStandard {
    tag: 'standard',
  }
  export interface Verified {
    /**
     * The signed webhook-id for Standard Webhooks.
     */
    id?: string,
    /**
     * Signed Unix seconds for timestamped and standard.
     */
    timestamp?: bigint,
  }
  /**
   * For the log only. Return 401 without the reason.
   * # Variants
   * 
   * ## `"no-signature"`
   * 
   * ## `"malformed"`
   * 
   * ## `"no-match"`
   * 
   * ## `"too-old"`
   * 
   * ## `"too-far-in-the-future"`
   * 
   * ## `"bad-secret"`
   */
  export type Reason = "no-signature" | "malformed" | "no-match" | "too-old" | "too-far-in-the-future" | "bad-secret";
}
