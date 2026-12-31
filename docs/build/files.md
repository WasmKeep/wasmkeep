# Files

Keep photos, documents and exports: anything too large or too binary for a row.
Files live in the app's part of the bucket, or on the node's disk without a
bucket. Each actor sees only its own files, and the front only its own. For the
files of your site, see [static assets](static-assets.md).

**Files are not encrypted by default.** Encrypting an app's actors alone leaves
its files readable to anyone who can read the bucket. Turn on file encryption
for [a new app](../deploy/encrypting-an-app.md#encrypt-a-new-app) or [an
existing
one](../deploy/encrypting-an-app.md#encrypt-the-files-of-an-app-that-runs). File
names and sizes are never hidden.

## Write, read and list

A write is durable when it returns. `if_absent` writes only if there is no such
file, and answers `conflict` otherwise.

```rust
use wasmkeep_sdk::blobs::{self, PutOptions};

blobs::put("photos/1.jpg", &bytes, &PutOptions::new().content_type("image/jpeg").if_absent())?;
if let Some((info, body)) = blobs::get("photos/1.jpg")? {
    // up to 16 MiB in one call
}
for info in blobs::list_all("photos/") {
    let info = info?;
}
```

```ts
import * as blobs from "@wasmkeep/sdk/blobs";

blobs.put("photos/1.jpg", bytes, { contentType: "image/jpeg", ifAbsent: true });
const file = blobs.get("photos/1.jpg"); // undefined if there is none
for (const info of blobs.listAll("photos/")) console.log(info.key, info.size);
```

```python
from wasmkeep import blobs

blobs.put("photos/1.jpg", data, content_type="image/jpeg", if_absent=True)
file = blobs.get("photos/1.jpg")  # None if there is none
for info in blobs.list_all("photos/"):
    print(info.key, info.size)
```

```go
// the package sdks/go/blobs
info, err := blobs.Put("photos/1.jpg", body, blobs.PutOptions{ContentType: "image/jpeg", IfAbsent: true})
if errors.Is(err, blobs.ErrConflict) { /* there is one already */ }
file, err := blobs.Get("photos/1.jpg") // nil if there is none
for info, err := range blobs.ListAll("photos/", 0) { /* pages of 1,000 */ }
```

```c
wk_blobs_put_options once = {.content_type = wk_str("image/jpeg"), .if_absent = true};
if (!wk_blobs_put(wk_str("photos/1.jpg"), data, len, &once, NULL)) {
  /* wk_error_kind() is "conflict" when there is one already */
}
wk_blobs_file file;
if (wk_blobs_get(wk_str("photos/1.jpg"), &file) == 1) wk_blobs_file_free(&file);
```

```zig
var info = try wk.blobs.put("photos/1.jpg", bytes, .{ .content_type = "image/jpeg", .condition = .absent });
defer info.deinit(); // error.Conflict if there is one already
var file = try wk.blobs.get("photos/1.jpg") orelse return error.Missing;
defer file.deinit();
```

- **Key:** 1 to 512 bytes of `A-Z a-z 0-9 . _ ~ -` and `/`. No empty part, `.`
  or `..`.
- **Each file has** a size, a content type (`application/octet-stream` by
  default), an `etag` and a modified time. A list is in the order of the keys.
- **`if_match(etag)`** replaces the file only if it still has that `etag`.
- **An `etag` is not a hash.** The same bytes, written twice, can have the same
  one or another. To know if two files are the same, keep a hash of your own.

The experimental languages have no files.

## Files over 16 MiB

`get` and `put` hold the whole file in memory. Write and read a larger one in
parts:

```rust
let mut w = blobs::open_write("exports/1.csv", &PutOptions::new())?;
std::io::Write::write_all(&mut w, &part)?; // as often as you like
w.finish()?; // now it is the file
let Some((info, mut r)) = blobs::open_read("exports/1.csv", None)? else { return };
std::io::copy(&mut r, &mut hash)?;
```

```ts
const w = blobs.openWrite("exports/1.csv", { contentType: "text/csv" });
w.write(part);
w.finish();
for (const part of blobs.openRead("exports/1.csv") ?? []) hash.update(part);
```

```python
with blobs.open_write("exports/1.csv", content_type="text/csv") as w:
    w.write(part)
    w.finish()  # left without it, nothing is written
for part in blobs.open_read("exports/1.csv") or ():
    digest.update(part)
```

```go
w, err := blobs.OpenWrite("exports/1.csv", blobs.PutOptions{ContentType: "text/csv"}) // an io.Writer
if err != nil {
	return err // w is nil
}
defer w.Abandon()
_, err = w.Write(part)
info, err := w.Finish()
r, err := blobs.OpenRead("exports/1.csv", blobs.ReadOptions{}) // an io.ReadCloser, nil if there is none
```

```c
wk_blobs_writer w;
bool ok = wk_blobs_open_write(wk_str("exports/1.csv"), NULL, &w) && wk_blobs_write(&w, part, len) &&
          wk_blobs_writer_finish(&w, NULL);
wk_blobs_writer_abandon(&w); /* always, and last: nothing, once finished */
wk_blobs_reader r;
if (wk_blobs_open_read(wk_str("exports/1.csv"), 0, 0, &r) == 1) {
  while ((n = wk_blobs_read(&r, buf, sizeof buf)) > 0) hash(buf, n); /* n < 0: it broke off */
  wk_blobs_reader_close(&r);
}
```

```zig
var w = try wk.blobs.openWrite("exports/1.csv", .{ .content_type = "text/csv" });
defer w.abandon();
try w.write(part);
var info = try w.finish();
defer info.deinit();
```

- **Nothing is written before `finish`.** If you abandon the write, or the event
  or the node stops before it, the old file is untouched. If it stops during
  `finish`, [read the file](#writing-over-a-file) before you write again.
- **A read that breaks off is an error (`unavailable`), never a shorter file.**
  To go on, open it again from where you stopped, and check that the `etag` is
  the same.
- A reader and a writer work only in the event that opened them.
- With a condition, a write in parts takes 16 MiB at most.

## Links for a browser

A link lets a browser download or upload one file, without your code in between.

```rust
let url = blobs::link_download("photos/1.jpg", &blobs::DownloadOptions::default())?;
let up = blobs::link_upload("uploads/7f3a9c", size, "image/jpeg", None)?;
// up.url, up.method ("PUT"), up.headers to send, up.expires_at_ms
```

```ts
const url = blobs.linkDownload("photos/1.jpg");
const up = blobs.linkUpload("uploads/7f3a9c", { size, contentType: "image/jpeg" });
```

- **Whoever has a link can use it until it expires.** You can only stop a
  download link by deleting the file. A download lasts 300 seconds by default,
  an upload 900, and both 3,600 at most.
- **Give every upload a key never used before,** such as `uploads/<random>`. An
  upload link never replaces a file, but it can write it again if you delete it.
- Send `Referrer-Policy: no-referrer` with pages that show links. They leak
  through history, logs and screenshots.

### Uploads

An upload goes to the app's own hostname, so a page there needs no CORS rule. A
page on another origin cannot upload. The size and the content type must be
those you gave to the link. On a bucket the limit is 16 MiB, as for every
request to an actor. For more, upload pieces under keys of their own, then join
them in one event with [a write in parts](#files-over-16-mib).

| Answer | Meaning |
| --- | --- |
| `400` | Another size or content type, or a chunked body |
| `408` | Nothing came for 60 s, or less than 16 KiB/s after the first 30 s |
| `409` | This node is already receiving a file for the same key |
| `412` | The file exists |
| `503` | The node's space for incoming files is in use: try later |
| `507` | The app is over its [storage limit](#limits) |

### Downloads

A download is saved as a file. Ask for `inline` to show it in the page. That is
allowed for PNG, JPEG, GIF, WebP and AVIF images, `audio/*`, `video/*` and
`text/plain` only: HTML, SVG, PDF and XML can run scripts.

By default (`--blob-links auto`), a download comes straight from the bucket,
with a presigned URL. It comes through the node when the bucket did not pass the
check at start, when there is no bucket, or when the files are encrypted. Force
one with `--blob-links node` or `presigned`. `presigned` refuses to start if the
check fails.

- **A presigned link shows** the bucket's endpoint and name, the app's prefix
  and the access key id, never the secret. If the node's credentials are
  temporary, the link dies with them.
- **If browsers reach the bucket at another address,** set
  `--blob-link-endpoint`. **Never use a host of the app's own site**: a file
  that runs a script there would receive the site's cookies.
- A page that uses `fetch` on a presigned URL needs a CORS rule on the bucket
  for `GET` from the app's origin. Links and `<img>` do not.
- A node link uses the app's first hostname, or `blob-link-base` in the [node
  file](../reference/node-file.md). It costs the node's bandwidth.
- A node has 512 downloads open at most (`--max-open-downloads`). The next one
  gets `503` with `Retry-After: 1`. A client that stops reading is cut after one
  to two minutes.

### Parts of a file

Download links take `Range`, so a player can seek and a client can resume. On a
node link:

| Request | Answer |
| --- | --- |
| One range (`bytes=0-99`, `bytes=100-`, `bytes=-100`) | `206` with those bytes |
| A range that starts past the end | `416` with the file's size |
| Several ranges, or one that is not valid | `200` with the whole file |
| `If-Range` with the file's `ETag` | The range if the file is the same, else the whole file |
| `If-Range` with a date | The whole file |

A node link also takes `HEAD`. A presigned one takes `GET` only.

## A row and its file

A file and a database row are not saved together. Do it in this order, so that a
crash leaves an extra file and never a row without its file.

- **To add a file:** write it, then write the row that names it with
  `exec-durable` ([what saved means](what-saved-means.md)).
- **To delete a file:** delete the row durably, then the file.
- **For an upload from a browser:** save a durable row for the pending upload
  with its key and expiry, then give the link. When the browser says it is done,
  check with `head` and confirm the row. From an alarm, delete uploads that
  expired, and any file that comes back at a deleted key.

## Writing over a file

**The simplest rule: never write a key twice.** Use a new key for each version,
such as `report/<random>`, and keep the current key in a row.

If you do write over a file:

- A late copy of an older write never undoes a newer one that was answered. A
  server that lost its actor cannot write over a file of the new one.
- `conflict` means that your condition did not hold. **`unavailable` means that
  the write may have landed, or not.** Read the file before you write again.
- A write in parts becomes the file when it finishes, not when it opens.
- After an event that was cut, the next write or delete of the same file can be
  `unavailable`, for up to 70 seconds. Try again.

These cases are not covered. They need a request without an answer that arrives
late, usually within 40 seconds:

- A file that was deleted meanwhile can come back, by a late write.
- A late write or delete counts if the file has again the very content that it
  was meant to replace.
- On a bucket that ignores the condition on a delete, or on the end of a write in
  parts, a late delete or a late write over 16 MiB removes a newer file. `wasmkeep cluster diagnose`
  tells you, in the lines `delete-if-match` and `complete-if-match`.
- On a store that gives no `ETag`, no write is protected. A node checks for this
  at start.

[ADR
0030](../adr/0030-files-and-static-assets.md#amendment-of-2026-12-24-a-late-copy-of-a-write)
has the details.

## When the actor is deleted or restored

- **Its files are deleted with it,** within about 25 hours. A new actor with the
  same name starts without files, at once. [Copies can
  remain](../operate/delete-a-persons-data.md) in backups and old versions.
- **Downloads do not keep an actor alive.** With `expire-after-idle`, an actor
  whose files are only read through links expires, and its files go. Set an
  alarm, or do not use expiry.
- **`actor restore` brings back rows, not files.** An old row can name a file
  that is gone: check with `head`. To get old files, restore the whole app [from
  a backup](../operate/backup-and-restore.md#files-and-assets) into another
  prefix and copy them.
- `wasmkeep app delete` deletes every file of the app. With `deploy --recreate`,
  the app starts again without files.

## Limits

| Limit | Value |
| --- | --- |
| Key | 512 bytes |
| `get`, `put` | 16 MiB |
| One file in parts | 1 GiB, or `--max-blob-bytes`, at most 5 GiB |
| One upload link | 16 MiB on a bucket, `--max-blob-bytes` without one |
| Open at once, for each actor or front instance | 16 readers and 16 writers. A reader counts until it is read to its end or closed |
| Incoming files at once | 1 GiB for each app, 4 GiB for the process, or more if `--max-blob-bytes` is large |
| A page of a list | 1,000 files |
| Links in one event | 1,000 |
| All the app's files | No limit, or `--max-app-blob-bytes` (`max-app-blob-bytes` in the node file) |

**The app's limit reacts late.** The files are counted once an hour. Until the
next count, the app can go over by an hour of writes and the uploads under way.
Then writes fail with `quota-exceeded`. Reads and deletes still work, and a
delete frees nothing until the next count. For a limit for each user, keep the
total in the actor.

## Rules to set on the bucket

- **Abort incomplete multipart uploads after one day.** Writes over 16 MiB that
  a crash cut leave parts that WasmKeep does not look for, and that you pay for.
  AWS S3, MinIO, Cloudflare R2 and OVHcloud have this rule.
- **Expire old versions** if the bucket keeps them. Otherwise deleted files
  stay.
- An upload that was still running when its actor was deleted can leave a file
  for good. It costs only storage. A rule that expires
  `<prefix>state/*/*/blobs/` removes it, but also every file older than the
  rule: use one only if no file must live longer. Do not delete these folders by
  hand: a new actor with the same name keeps its files there too.
  `wasmkeep_blob_sweeps_total{outcome="aged_out"}` counts actors whose files
  still wait after 25 hours. The node tries them again.

More in [choosing a bucket](../deploy/buckets.md).

## Count an app's files

```sh
wasmkeep app files --app acme/shop --bucket s3://acme-wasmkeep/prod
```

This gives the number of files and their size, plain and encrypted, those over
16 MiB, and files that need attention: ten names of each kind, or all with
`--json`. It counts files left by an earlier life of the app apart.

- It reads the start of every file, and first says what that costs in requests.
  `--concurrency` sets how many at once (16 by default).
- For an encrypted app, add `--secrets-key secrets.key` to check that the files'
  headers open. In such an app a plain file is named: something else wrote it.
- `--probe` also asks the bucket whether a write in parts takes a condition. It
  writes one small object under `probe/` and deletes it. Without it, nothing is
  changed.
- It does not read files on a server without a bucket.

Metrics: the [`wasmkeep_blob_*` series](../reference/metrics.md).
