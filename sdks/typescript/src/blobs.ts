/**
 * Files (ADR 0030): kept in the app's part of the bucket, or on the node's
 * disk without one, in the caller's own namespace, an actor's or the
 * front's. No call names another namespace.
 *
 * ```ts
 * import * as blobs from "@wasmkeep/sdk/blobs";
 *
 * blobs.put("photos/1.jpg", bytes, { contentType: "image/jpeg", ifAbsent: true });
 * const file = blobs.get("photos/1.jpg"); // undefined if there is none
 * for (const info of blobs.listAll("photos/")) console.log(info.key, info.size);
 * ```
 *
 * A module of its own, never re-exported by `@wasmkeep/sdk` or
 * `@wasmkeep/sdk/front`: a component that does not import it imports no
 * `wasmkeep:actor/blobs`, and links on a node of any release. `get` and
 * `put` take a whole file, up to 16 MiB; {@link openRead} and
 * {@link openWrite} take a larger one in parts. A key is 1 to 512 bytes of
 * `[A-Za-z0-9._~-]` and `/`, in segments that are not empty, `.` or `..`.
 *
 * Every call throws a {@link BlobError} when the host refuses or fails it.
 *
 * @module
 */

import * as wk from "wasmkeep:actor/blobs@0.2.0";
import { own } from "./bytes";
import { describeStreamError, dispose, streamErrorTag } from "./stream-error";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

/** A file's information. */
export interface BlobInfo {
  key: string;
  size: number;
  /** As given when written; `application/octet-stream` if none was. */
  contentType: string;
  /** Opaque: compare, never parse. */
  etag: string;
  /** Milliseconds since the epoch, by the bucket's clock. */
  modifiedMs: number;
}

/** A whole file: its information and its bytes. */
export interface BlobFile {
  info: BlobInfo;
  body: Uint8Array;
  /** The body as UTF-8 text. */
  text(): string;
}

/** The kinds of {@link BlobError} (the WIT `blob-error` cases). */
export const BLOB_ERROR_KINDS = [
  "invalid-key",
  "too-large",
  "quota-exceeded",
  "conflict",
  "not-allowed",
  "unavailable",
] as const;

/** One of {@link BLOB_ERROR_KINDS}. */
export type BlobErrorKind = (typeof BLOB_ERROR_KINDS)[number];

/** A call the host refused or failed. `conflict`: a write's condition did
 * not hold. `unavailable`: the bucket or disk failed, not known to have
 * happened, safe to retry. `kind` is a `string`, so that a kind from a
 * newer host passes through; `known` narrows it. */
export class BlobError extends Error {
  constructor(
    readonly kind: string,
    readonly detail: string,
  ) {
    super(detail ? `${kind}: ${detail}` : kind);
    this.name = "BlobError";
  }

  /** `kind` when it is one of {@link BLOB_ERROR_KINDS}, else `undefined`. */
  get known(): BlobErrorKind | undefined {
    return (BLOB_ERROR_KINDS as readonly string[]).includes(this.kind)
      ? (this.kind as BlobErrorKind)
      : undefined;
  }
}

/** A host error as a {@link BlobError}; anything else as it is. */
function lifted(e: unknown): unknown {
  const p = (e as { payload?: { tag?: unknown; val?: unknown } }).payload;
  if (p && typeof p.tag === "string") {
    return new BlobError(p.tag, typeof p.val === "string" ? p.val : "");
  }
  return e;
}

function host<T>(f: () => T): T {
  try {
    return f();
  } catch (e) {
    throw lifted(e);
  }
}

/** `none` is `undefined` on one engine and `null` on the other. */
function some<T>(v: T | null | undefined): T | undefined {
  return v ?? undefined;
}

function info(i: wk.BlobInfo): BlobInfo {
  return {
    key: i.key,
    size: Number(i.size),
    contentType: i.contentType,
    etag: i.etag,
    modifiedMs: Number(i.modifiedMs),
  };
}

function bytes(body: string | Uint8Array): Uint8Array {
  return typeof body === "string" ? encoder.encode(body) : body;
}

/** What a write takes. */
export interface PutOptions {
  /** `type/subtype` with optional parameters; `application/octet-stream`
   * by default. */
  contentType?: string;
  /** Write only if no file has this key (`conflict` otherwise). */
  ifAbsent?: boolean;
  /** Write only if the file's ETag is this one (`conflict` otherwise). */
  ifMatch?: string;
}

/** The file's information, or `undefined` if there is none. */
export function head(key: string): BlobInfo | undefined {
  const i = some(host(() => wk.head(key)));
  return i === undefined ? undefined : info(i);
}

/** The whole file, up to 16 MiB (`too-large` past it), or `undefined`. */
export function get(key: string): BlobFile | undefined {
  const found = some(host(() => wk.get(key)));
  if (found === undefined) return undefined;
  const body = own(found[1]);
  return { info: info(found[0]), body, text: () => decoder.decode(body) };
}

/** Writes the whole file, up to 16 MiB; returns once it is durable. */
export function put(key: string, body: string | Uint8Array, options: PutOptions = {}): BlobInfo {
  return info(host(() => wk.put(key, bytes(body), writeOptions(options))));
}

function writeOptions(options: PutOptions): wk.WriteOptions {
  if (options.ifAbsent && options.ifMatch !== undefined) {
    throw new TypeError("put: ifAbsent and ifMatch are exclusive");
  }
  const condition: wk.Condition =
    options.ifMatch !== undefined
      ? { tag: "etag", val: options.ifMatch }
      : options.ifAbsent
        ? { tag: "absent" }
        : { tag: "any" };
  return { contentType: options.contentType, condition };
}

/** The part of a file {@link openRead} reads. */
export interface ReadOptions {
  /** The first byte, 0 by default; past the file's end is `not-allowed`. */
  start?: number;
  /** At most this many bytes; to the file's end by default. */
  length?: number;
}

const U64_MAX = 2n ** 64n - 1n;
/** What a read gives at most without a size, as the host hands it over. */
const PART = 65_536;

/** A file being read in parts, by {@link openRead}. */
export class Reader {
  #stream: wk.InputStream | undefined;
  #left: number;

  /** @internal */
  constructor(
    readonly info: BlobInfo,
    stream: wk.InputStream,
    left: number,
  ) {
    this.#stream = stream;
    this.#left = left;
  }

  /** The next bytes, at least one and at most `max` (64 KiB by default; the
   * host gives no more at once); `undefined` at the end. Throws a
   * {@link BlobError} `unavailable` when the file breaks off before its end:
   * what was read then is not the file. */
  read(max = PART): Uint8Array | undefined {
    if (!(Number.isInteger(max) && max > 0)) throw new RangeError(`read: ${max} is not a number of bytes`);
    try {
      while (this.#left > 0) {
        if (this.#stream === undefined) throw new BlobError("unavailable", ENDED);
        const part = own(this.#stream.blockingRead(BigInt(Math.min(max, this.#left))));
        if (part.length === 0) continue; // nothing yet
        this.#left -= part.length;
        if (this.#left === 0) this.close();
        return part;
      }
      return undefined;
    } catch (e) {
      const said = streamErrorTag(e) === "last-operation-failed" ? describeStreamError(e) : ENDED;
      this.close();
      throw e instanceof BlobError || streamErrorTag(e) === undefined ? e : new BlobError("unavailable", said);
    }
  }

  /** Ends the read, before the file's end too. At most 16 are open at once:
   * one counts until it is read to its end or closed. */
  close(): void {
    dispose(this.#stream);
    this.#stream = undefined;
  }

  /** Every part to the end; a loop left before it closes the reader. */
  *[Symbol.iterator](): Generator<Uint8Array, void, undefined> {
    try {
      for (let part = this.read(); part !== undefined; part = this.read()) yield part;
    } finally {
      this.close();
    }
  }
}

const ENDED = "the file ended early: a reader works only within the event that opened it";

/** Opens a file of any size, or a part of it, to read in parts:
 *
 * ```ts
 * const file = blobs.openRead("videos/1.mp4"); // undefined if there is none
 * for (const part of file ?? []) hash.update(part);
 * ```
 *
 * The reader works only within the event that opened it. At most 16 are open
 * at once (`not-allowed` past it). */
export function openRead(key: string, options: ReadOptions = {}): Reader | undefined {
  const { start = 0, length } = options;
  const range: [bigint, bigint] | undefined =
    start === 0 && length === undefined
      ? undefined
      : [BigInt(start), length === undefined ? U64_MAX - BigInt(start) : BigInt(length)];
  const found = some(host(() => wk.openRead(key, range)));
  if (found === undefined) return undefined;
  const file = info(found[0]);
  return new Reader(file, found[1], Math.max(0, Math.min(file.size - start, length ?? Infinity)));
}

/** A file being written in parts, by {@link openWrite}. */
export class Writer {
  #upload: wk.Upload | undefined;
  #stream: wk.OutputStream | undefined;
  /** Why the write failed: every later call says it again. */
  #failed = new BlobError("not-allowed", "the upload is closed");

  /** @internal */
  constructor(upload: wk.Upload) {
    this.#stream = host(() => upload.body());
    this.#upload = upload;
  }

  /** Adds `part` to the file (a string as UTF-8). Throws a {@link BlobError}:
   * `too-large` past the node's limit for one file, `unavailable` when it has
   * no room to keep the parts; the write is over then, and nothing is
   * written. */
  write(part: string | Uint8Array): void {
    const all = bytes(part);
    if (this.#stream === undefined) throw this.#failed;
    try {
      for (let at = 0; at < all.length; ) {
        const room = Number(this.#stream.checkWrite());
        if (room === 0) {
          this.#stream.blockingFlush();
          continue;
        }
        this.#stream.write(all.subarray(at, at + room));
        at += room;
      }
    } catch (e) {
      if (streamErrorTag(e) === undefined) {
        this.abandon();
        throw e;
      }
      const said = streamErrorTag(e) === "closed" ? "the write is closed" : describeStreamError(e);
      // The host keeps a failed write from becoming the file, and says why.
      try {
        this.#end();
        this.#failed = new BlobError("unavailable", said);
      } catch (why) {
        if (!(why instanceof BlobError)) throw why;
        this.#failed = why;
      }
      throw this.#failed;
    }
  }

  /** Makes what was written the file, with the condition; returns once it is
   * durable. Until then nothing of it can be read. Throws a
   * {@link BlobError}: `conflict` when the condition does not hold. */
  finish(): BlobInfo {
    if (this.#upload === undefined) throw this.#failed;
    return info(this.#end());
  }

  #end(): wk.BlobInfo {
    const upload = this.#upload!;
    this.#upload = undefined;
    // The stream is the upload's child: dropped first.
    dispose(this.#stream);
    this.#stream = undefined;
    return host(() => wk.Upload.finish(upload));
  }

  /** Gives the write up: nothing is written. After `finish` it does nothing. A
   * write neither finished nor given up is given up when its event ends. */
  abandon(): void {
    dispose(this.#stream);
    dispose(this.#upload);
    this.#stream = this.#upload = undefined;
  }
}

/** Starts writing a file in parts, up to the node's limit for one file
 * (`--max-blob-bytes`, 1 GiB by default; with a condition, 16 MiB):
 *
 * ```ts
 * const file = blobs.openWrite("exports/1.csv", { contentType: "text/csv" });
 * for (const row of rows) file.write(line(row));
 * file.finish(); // now it is the file
 * ```
 *
 * The writer works only within the event that opened it. At most 16 are open
 * at once (`not-allowed` past it). */
export function openWrite(key: string, options: PutOptions = {}): Writer {
  return new Writer(host(() => wk.openWrite(key, writeOptions(options))));
}

/** Removes the file if it exists; durable when it returns. */
function remove(key: string): void {
  host(() => wk.delete(key));
}
export { remove as delete };

/** What a listing takes. */
export interface ListOptions {
  /** Keys starting with this, as a string (`up` finds `uploads/a`). */
  prefix?: string;
  /** Keys after this one: a page's `next`. */
  after?: string;
  /** At most this many entries, 1 to 1,000 (default 1,000). */
  limit?: number;
}

/** One page of a listing, in key order. */
export interface Listing {
  entries: BlobInfo[];
  /** Pass as `after` for the next page; `undefined` at the end. */
  next?: string;
}

/** One page of the files whose key starts with `prefix`. */
export function list(options: ListOptions = {}): Listing {
  const l = host(() => wk.list(options.prefix ?? "", options.after, options.limit ?? 1_000));
  return { entries: l.entries.map(info), next: some(l.next) };
}

/** Every file whose key starts with `prefix`, page after page. A page may
 * be short, or empty, with more after it: this follows `next`, not the
 * page's length. */
export function* listAll(prefix = "", pageSize = 1_000): Generator<BlobInfo, void, undefined> {
  let after: string | undefined;
  for (;;) {
    const page = list({ prefix, after, limit: pageSize });
    yield* page.entries;
    if (page.next === undefined) return;
    after = page.next;
  }
}

/** How a download link is served. */
export interface DownloadOptions {
  /** Seconds the link works: 300 by default, at most 3,600. */
  expiresInSecs?: number;
  /** Shown by the browser instead of downloaded: only for images, audio,
   * video and plain text (`not-allowed` otherwise). */
  inline?: boolean;
  /** The download's file name (an attachment's; by default the key's last
   * segment). */
  filename?: string;
}

/** A link a browser downloads the file from, without this code. */
export function linkDownload(key: string, options: DownloadOptions = {}): string {
  const disposition: wk.Disposition = options.inline
    ? { tag: "inline" }
    : { tag: "attachment", val: options.filename };
  return host(() => wk.linkDownload(key, { expiresInSecs: options.expiresInSecs, disposition }));
}

/** What an upload link allows. */
export interface UploadOptions {
  /** The exact size the browser will send. */
  size: number;
  contentType: string;
  /** Seconds the link works: 900 by default, at most 3,600. */
  expiresInSecs?: number;
}

/** What the browser must send: `method` to `url`, with exactly these
 * headers, and a body of exactly the size given. */
export interface UploadLink {
  url: string;
  method: string;
  headers: [string, string][];
  expiresAtMs: number;
}

/** A link a browser uploads one new file to, without this code. */
export function linkUpload(key: string, options: UploadOptions): UploadLink {
  const l = host(() =>
    wk.linkUpload(key, {
      size: BigInt(options.size),
      contentType: options.contentType,
      expiresInSecs: options.expiresInSecs,
    }),
  );
  return { url: l.url, method: l.method, headers: l.headers, expiresAtMs: Number(l.expiresAtMs) };
}
