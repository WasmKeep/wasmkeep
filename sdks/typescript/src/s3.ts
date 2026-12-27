/** Objects in an app's own bucket. Import this module from @wasmkeep/sdk/s3. */
import * as wk from "wasmkeep:connect/s3@0.1.0";
import { own } from "./bytes";

export type { Options, Info, Object, Entry, Page, ByteRange, GetOptions, ListOptions, DownloadOptions } from "wasmkeep:connect/s3@0.1.0";
export type PutOptions = Partial<wk.PutOptions>;
export type UploadOptions = Omit<wk.UploadOptions, "size"> & { size: number | bigint };

export class S3Error extends Error {
  constructor(
    readonly kind: string,
    readonly detail = "",
    readonly status?: number,
    readonly code?: string,
  ) {
    super(detail ? `${kind}: ${detail}` : kind);
    this.name = "S3Error";
  }

  get safeToRetry(): boolean { return this.kind === "unavailable"; }
  get unknownOutcome(): boolean { return this.kind === "unknown-outcome" || this.kind === "timeout"; }
}

function host<T>(f: () => T): T {
  try {
    return f();
  } catch (e) {
    const p = (e as { payload?: wk.Error })?.payload;
    if (p?.tag === "conflict") throw new S3Error("conflict");
    if (p?.tag === "bucket") throw new S3Error("bucket", p.val.code, p.val.status, p.val.code);
    if (p?.tag === "connect") throw new S3Error(p.val.tag, "val" in p.val ? p.val.val : "");
    throw e;
  }
}

export function head(binding: string, key: string, options: wk.Options = {}): wk.Info | undefined {
  return host(() => wk.head(binding, key, options));
}

export function get(binding: string, key: string, options: wk.GetOptions = {}): wk.Object | undefined {
  const object = host(() => wk.get(binding, key, options));
  return object && { info: object.info, body: own(object.body) };
}

export function put(binding: string, key: string, body: Uint8Array, options: PutOptions = {}): string | undefined {
  return host(() => wk.put(binding, key, own(body), { ...options, ifAbsent: options.ifAbsent ?? false }));
}

function remove(binding: string, key: string, options: wk.Options = {}): void {
  host(() => wk.delete(binding, key, options));
}
export { remove as delete };

export function list(binding: string, prefix = "", options: wk.ListOptions = {}): wk.Page {
  return host(() => wk.list(binding, prefix, options));
}

export function linkDownload(binding: string, key: string, options: wk.DownloadOptions = {}): string {
  return host(() => wk.linkDownload(binding, key, options));
}

export function linkUpload(binding: string, key: string, options: UploadOptions): string {
  if (typeof options.size === "number" && !Number.isSafeInteger(options.size)) throw new RangeError("invalid size");
  const size = BigInt(options.size);
  if (size < 0n || size > 0xffffffffffffffffn) throw new RangeError("invalid size");
  return host(() => wk.linkUpload(binding, key, { ...options, size }));
}
