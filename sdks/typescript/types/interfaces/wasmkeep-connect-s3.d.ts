/// <reference path="./wasmkeep-connect-types.d.ts" />
declare module 'wasmkeep:connect/s3@0.1.0' {
  /**
   * Metadata, or none for a missing key.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function head(binding: string, key: string, options: Options): Info | undefined;
  /**
   * At most 16 MiB. Size is always the size of the whole object.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function get(binding: string, key: string, options: GetOptions): Object | undefined;
  /**
   * Store up to 16 MiB. Returns the ETag if the bucket gave one.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function put(binding: string, key: string, body: Uint8Array, options: PutOptions): string | undefined;
  export { _delete as delete };
  /**
   * Delete one key. A missing key is a success.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  function _delete(binding: string, key: string, options: Options): void;
  /**
   * Up to 1,000 entries. Pass next as after for the next page.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function list(binding: string, prefix: string, options: ListOptions): Page;
  /**
   * Sign a GET for 300 seconds by default, at most 3,600.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function linkDownload(binding: string, key: string, options: DownloadOptions): string;
  /**
   * Sign a PUT of this size and type for 900 seconds by default, at most 3,600.
   *
   * @throws {globalThis.Error & { payload: Error }} The error of the result, as the `payload` of the thrown error.
   */
  export function linkUpload(binding: string, key: string, options: UploadOptions): string;
  export type ConnectError = import('wasmkeep:connect/types@0.1.0').ConnectError;
  export interface BucketError {
    status: number,
    code: string,
  }
  /**
   * A conflict means the condition did not hold. A lost write has
   * unknown outcome. An unanswered read is unavailable and safe to repeat.
   */
  export type Error = ErrorConflict | ErrorBucket | ErrorConnect;
  export interface ErrorConflict {
    tag: 'conflict',
  }
  export interface ErrorBucket {
    tag: 'bucket',
    val: BucketError,
  }
  export interface ErrorConnect {
    tag: 'connect',
    val: ConnectError,
  }
  export interface Info {
    size: bigint,
    contentType?: string,
    etag?: string,
    modifiedMs?: bigint,
  }
  export interface Object {
    info: Info,
    body: Uint8Array,
  }
  export interface Entry {
    key: string,
    size: bigint,
    etag?: string,
    modifiedMs?: bigint,
  }
  export interface Page {
    entries: Array<Entry>,
    next?: string,
  }
  export interface Options {
    timeoutMs?: number,
  }
  export interface ByteRange {
    offset: bigint,
    length: bigint,
  }
  export interface GetOptions {
    range?: ByteRange,
    timeoutMs?: number,
  }
  export interface PutOptions {
    contentType?: string,
    ifAbsent: boolean,
    ifMatch?: string,
    timeoutMs?: number,
  }
  export interface ListOptions {
    after?: string,
    limit?: number,
    timeoutMs?: number,
  }
  export interface DownloadOptions {
    contentType?: string,
    contentDisposition?: string,
    seconds?: number,
    timeoutMs?: number,
  }
  export interface UploadOptions {
    size: bigint,
    contentType: string,
    seconds?: number,
    timeoutMs?: number,
  }
}
