// `@wasmkeep/sdk/blobs` over a stand-in host (test/blobs-stub.ts).

import { test } from "node:test";
import assert from "node:assert/strict";
import * as blobs from "../src/blobs";
import { pages, reset, seen, streams } from "./blobs-stub";

test("put, get, head and delete, with sizes as numbers", () => {
  reset();
  assert.equal(blobs.head("a.txt"), undefined);
  assert.equal(blobs.get("a.txt"), undefined);
  const info = blobs.put("a.txt", "héllo", { contentType: "text/plain" });
  assert.deepEqual([info.key, info.size, info.contentType, typeof info.modifiedMs], ["a.txt", 6, "text/plain", "number"]);
  const file = blobs.get("a.txt")!;
  assert.equal(file.text(), "héllo");
  assert.deepEqual(file.info, info);
  assert.deepEqual(blobs.head("a.txt"), info);
  assert.equal(blobs.put("b", new Uint8Array([1, 2])).contentType, "application/octet-stream");
  blobs.delete("a.txt");
  assert.equal(blobs.head("a.txt"), undefined);
});

test("conditions, and host errors as BlobError", () => {
  reset();
  const first = blobs.put("k", "1", { ifAbsent: true });
  const conflict = (f: () => unknown) =>
    assert.throws(f, (e: unknown) => e instanceof blobs.BlobError && e.kind === "conflict" && e.known === "conflict");
  conflict(() => blobs.put("k", "2", { ifAbsent: true }));
  conflict(() => blobs.put("k", "2", { ifMatch: '"nope"' }));
  blobs.put("k", "2", { ifMatch: first.etag });
  assert.throws(() => blobs.put("k", "3", { ifAbsent: true, ifMatch: first.etag }), TypeError);
  assert.throws(
    () => blobs.head("a b"),
    (e: unknown) => e instanceof blobs.BlobError && e.kind === "invalid-key" && e.detail === "bad key a b",
  );
  assert.throws(() => blobs.list({ limit: 0 }), (e: unknown) => e instanceof blobs.BlobError && e.kind === "not-allowed");
});

test("listAll follows next across short and empty pages", () => {
  reset();
  const keys = ["a", "up", "upload", "uploads/a", "uploads/b", "z"];
  for (const k of keys) blobs.put(k, k);
  pages.max = 2;
  const page = blobs.list({ prefix: "up", limit: 10 });
  assert.deepEqual(page.entries.map((e) => e.key), ["up", "upload"]);
  assert.equal(page.next, "upload");
  assert.deepEqual([...blobs.listAll("up")].map((e) => e.key), ["up", "upload", "uploads/a", "uploads/b"]);
  pages.emptyPageOnce = true;
  assert.deepEqual([...blobs.listAll("", 3)].map((e) => e.key), keys);
  assert.deepEqual([...blobs.listAll("nothing")], []);
});

test("links pass their options to the host and its refusal back", () => {
  const refused = (e: unknown) => e instanceof blobs.BlobError && e.kind === "not-allowed";
  assert.throws(() => blobs.linkUpload("u/1", { size: 10, contentType: "image/png" }), refused);
  assert.deepEqual(seen.upload, { size: 10n, contentType: "image/png", expiresInSecs: undefined });
  assert.throws(() => blobs.linkDownload("u/1", { filename: "photo.png" }), refused);
  assert.deepEqual(seen.download, { expiresInSecs: undefined, disposition: { tag: "attachment", val: "photo.png" } });
  assert.throws(() => blobs.linkDownload("u/1", { inline: true, expiresInSecs: 60 }), refused);
  assert.deepEqual(seen.download, { expiresInSecs: 60, disposition: { tag: "inline" } });
});

const said = (kind: string, detail = "") => (e: unknown) => e instanceof blobs.BlobError && e.kind === kind && e.detail === detail;
const ENDED = "the file ended early: a reader works only within the event that opened it";

test("a file read in parts, whole or from a place, and closed at its end", () => {
  reset();
  assert.equal(blobs.openRead("a"), undefined);
  blobs.put("a", "0123456789");
  const read = (options?: blobs.ReadOptions) => [...blobs.openRead("a", options)!].map((p) => new TextDecoder().decode(p));
  assert.deepEqual(read(), ["01234", "56789"]);
  assert.deepEqual(read({ start: 3 }), ["34567", "89"]);
  assert.deepEqual(read({ start: 3, length: 2 }), ["34"]);
  assert.deepEqual(read({ length: 0 }), []);
  const r = blobs.openRead("a")!;
  assert.equal(r.info.size, 10);
  assert.deepEqual([...r.read(2)!], [48, 49]);
  assert.throws(() => r.read(0), RangeError);
  r.close();
  // Closed before its end: an error, not the end.
  assert.throws(() => r.read(), said("unavailable", ENDED));
  for (const _ of blobs.openRead("a")!) break;
  assert.equal(streams.open, 0);
});

test("a file that breaks off is an error, never a shorter file", () => {
  reset();
  blobs.put("a", "0123456789");
  streams.failAfter = 5;
  assert.throws(() => [...blobs.openRead("a")!], said("unavailable", "the disk went away"));
  streams.failAfter = Infinity;
  streams.closeAfter = 5;
  assert.throws(() => [...blobs.openRead("a")!], said("unavailable", ENDED));
  assert.equal(streams.open, 0);
});

test("a file written in parts is there once finished, or never", () => {
  reset();
  const w = blobs.openWrite("a", { contentType: "text/plain", ifAbsent: true });
  w.write("hello, ");
  w.write(new TextEncoder().encode("world"));
  assert.equal(blobs.head("a"), undefined);
  assert.equal(w.finish().size, 12);
  assert.equal(blobs.get("a")!.text(), "hello, world");
  assert.throws(() => w.write("x"), said("not-allowed", "the upload is closed"));
  assert.throws(() => w.finish(), said("not-allowed", "the upload is closed"));
  w.abandon();
  const second = blobs.openWrite("a", { ifAbsent: true });
  second.write("x");
  assert.throws(() => second.finish(), said("conflict"));
  const gone = blobs.openWrite("b");
  gone.write("x");
  gone.abandon();
  gone.abandon();
  assert.throws(() => gone.finish(), said("not-allowed", "the upload is closed"));
  assert.equal(blobs.head("b"), undefined);
  assert.throws(() => blobs.openWrite("a b"), said("invalid-key", "bad key a b"));
  assert.equal(streams.open, 0);
});

test("a write that fails says why, then and later, and writes nothing", () => {
  reset();
  streams.failAfter = 10;
  const w = blobs.openWrite("a");
  assert.throws(() => w.write("0123456789ab"), said("too-large"));
  assert.throws(() => w.write("x"), said("too-large"));
  assert.throws(() => w.finish(), said("too-large"));
  assert.equal(blobs.head("a"), undefined);
  assert.equal(streams.open, 0);
});
