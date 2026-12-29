# Files

An actor, or the front, can keep files: photos, documents, exports,
anything too large or too binary for a row. Files live in the app's part
of the cluster's bucket, or on the node's disk on a node without a
bucket. Each caller has its own namespace: an actor sees only its own
files, the front only the front's, and no call can name another's. The
design is [ADR 0030](adr/0030-files-and-static-assets.md); static files
served as they are deployed are [static assets](static-assets.md), a
separate feature.

**Files are encrypted in the bucket only if you turn it on,** app by app: for
[a new app](deploy/encrypting-an-app.md#a-new-app-with-its-files) from 0.26, for
[one that is there already](deploy/encrypting-an-app.md#the-files-of-an-app-that-is-there-already) from 0.27. In every other
one, also one of which only the state is encrypted, whoever can read the bucket can read them. Names and
sizes are never hidden.

## Writing and reading

Rust (`wasmkeep_sdk::blobs`, in actors and in fronts):

```rust
use wasmkeep_sdk::blobs::{self, PutOptions};

blobs::put("photos/1.jpg", &bytes, &PutOptions::new().content_type("image/jpeg").if_absent())?;
if let Some((info, body)) = blobs::get("photos/1.jpg")? {
    // up to 16 MiB in one call
}
for info in blobs::list_all("photos/") {
    let info = info?;
}
// Larger files: a stream each way.
let mut w = blobs::open_write("videos/1.mp4", &PutOptions::new())?;
std::io::Write::write_all(&mut w, &chunk)?;
let info = w.finish()?;
```

TypeScript (`@wasmkeep/sdk/blobs`, a module of its own):

```ts
import * as blobs from "@wasmkeep/sdk/blobs";

blobs.put("photos/1.jpg", bytes, { contentType: "image/jpeg", ifAbsent: true });
const file = blobs.get("photos/1.jpg"); // undefined if there is none
for (const info of blobs.listAll("photos/")) console.log(info.key, info.size);
```

Python (`wasmkeep.blobs`, a module of its own):

```python
from wasmkeep import blobs

blobs.put("photos/1.jpg", data, content_type="image/jpeg", if_absent=True)
file = blobs.get("photos/1.jpg")  # None if there is none
for info in blobs.list_all("photos/"):
    print(info.key, info.size)
```

Go (the package `sdks/go/blobs`):

```go
info, err := blobs.Put("photos/1.jpg", body, blobs.PutOptions{ContentType: "image/jpeg", IfAbsent: true})
if errors.Is(err, blobs.ErrConflict) { /* there is one already */ }
file, err := blobs.Get("photos/1.jpg") // nil if there is none
for info, err := range blobs.ListAll("photos/", 0) { /* pages of 1,000 */ }
```

C (`wasmkeep.h`):

```c
wk_blobs_put_options once = {.content_type = wk_str("image/jpeg"), .if_absent = true};
if (!wk_blobs_put(wk_str("photos/1.jpg"), data, len, &once, NULL)) {
  /* wk_error_kind() is "conflict" when there is one already */
}
wk_blobs_file file;
if (wk_blobs_get(wk_str("photos/1.jpg"), &file) == 1) wk_blobs_file_free(&file);
```

Zig (`wk.blobs`):

```zig
var info = try wk.blobs.put("photos/1.jpg", bytes, .{ .content_type = "image/jpeg", .condition = .absent });
defer info.deinit(); // error.Conflict if there is one already
var file = try wk.blobs.get("photos/1.jpg") orelse return error.Missing;
defer file.deinit();
```

Every SDK gives an error the same kind and the same text (`conflict`,
`unavailable: ...`), and one contract test asks each of them the same
questions. D and MoonBit have no files. A component that uses no files imports none, and links on a
node of any release; in Python and TypeScript, importing the module is using
it.

A **key** is 1 to 512 bytes of `A-Z a-z 0-9 . _ ~ -` and `/`, in
segments that are not empty, `.` or `..`. A write takes a content type
(`application/octet-stream` by default) and a condition: `if_absent`
(create only) or `if_match(etag)` (replace that version only); a
condition that does not hold answers `conflict`. Every file has a size,
a content type, an `etag` and a modified time; `list` returns them in
key order, 1,000 at most per page.

**An `etag` names one write, not the content.** Most buckets give the same content the same
`etag`, so writing it again may not change it. In an app whose files are
[encrypted in the bucket](adr/0063-files-encrypted-in-the-bucket.md) it always changes. To
find out whether two files are the same, keep a hash of your own.

## Larger files, in parts

`get` and `put` hold a whole file in memory, up to 16 MiB. A larger one is read
and written in parts, in every SDK:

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

- **Nothing of a write can be read until `finish` returns,** and then all of it
  can, durably. A write you give up (`abandon`; in Rust, a dropped writer), one
  that failed, and one still open when its event ends leave nothing: the file
  that was there before is untouched. An event that is cut in the middle, or a
  node that stops, is the same.
- **A read that breaks off is an error, never a shorter file:** `unavailable`,
  whatever was read until then. Start again from `start` (`openRead(key,
  { start })`) only if the `etag` is the same.
- **A read of a part is of the file as it is then.** If the file is written again just as the
  read opens, you get that part of the new version, as with a [link](#parts-of-a-file), and
  the `etag` says so. If you put parts together, compare it.
- **A reader and a writer work only within the event that opened them.** Used in
  a later event, they fail (`unavailable`, `not-allowed`).
- A write past `--max-blob-bytes` is `too-large`. With a condition, 16 MiB is
  the most.
- At most 16 readers and 16 writers are open at once (`not-allowed` past it): a
  reader counts until it is read to its end or closed.

## Limits

| Limit | Value |
| --- | --- |
| key | 512 bytes |
| `get`, `put` | 16 MiB, one call's body |
| one file, streamed | `--max-blob-bytes` (the process's), 1 GiB by default, at most 5 GiB |
| one upload link | 16 MiB on a bucket; `--max-blob-bytes` on a node without one |
| streamed writes and upload links being spooled, one app | 1 GiB, or one file of `--max-blob-bytes` if that is more; at most half the process's |
| streamed writes and upload links being spooled, the process | 4 GiB, or two files of the largest `--max-blob-bytes` if that is more |
| an upload link's body | nothing for 60 s, or slower than 16 KiB/s on average after its first 30 s: aborted |
| streamed writes open at once | 16 per actor instance (and per front instance) |
| streamed reads open at once | 16 per actor instance (and per front instance); a read counts until it is dropped or read to its end (one read only partly counts until its handle is dropped), and every read closes when its event ends |
| bodies of one upload link at once | 1 per node |
| a listing page | 1,000 |
| link expiry | 3,600 s at most |
| links per event | 1,000 |
| the app's stored bytes | `--max-app-blob-bytes`, or the node file's `max-app-blob-bytes`: none by default |

**The app's limit lags.** A bucket gives no size for a prefix, and
links bypass the host, so nothing refuses a write by a total known at
that moment. Once an hour one node of the app counts its files and
writes the count to the bucket; every node reads it once a minute. While
the last count is over the limit, writes and upload links answer
`quota-exceeded` (a node link answers `507`); reads and deletes are
never refused, and a delete frees nothing until the next count. So the
app can go over by up to an hour of writes plus every upload link
outstanding. A restored or re-created app has no count until its first,
an hour at most after its nodes start, and is not refused meanwhile. On
a node without a bucket the count walks the directory, and
`/_wasmkeep/ready` (the disk check) stays the hard stop. Keep per-user
totals in the actor's own database: the host keeps only the app's.

## Links

A link is a URL that allows one request on one file until it expires,
for a browser to download or upload without the actor's code in the
path. Whoever holds a link can use it, and it cannot be revoked before
it expires except by deleting the file (a download), so links are short
(downloads 300 s by default, uploads 900 s, 3,600 s at most) and the
host never logs them.

```rust
let url = blobs::link_download("photos/1.jpg", &blobs::DownloadOptions::default())?;
let up = blobs::link_upload("uploads/7f3a9c", size, "image/jpeg", None)?;
// up.url, up.method ("PUT"), up.headers to send, up.expires_at_ms
```

```ts
const url = blobs.linkDownload("photos/1.jpg");
const up = blobs.linkUpload("uploads/7f3a9c", { size, contentType: "image/jpeg" });
```

- **Downloads** are `attachment` unless asked `inline`, which is
  allowed only for `image/png`, `image/jpeg`, `image/gif`, `image/webp`,
  `image/avif`, `audio/*`, `video/*` and `text/plain` (never HTML, SVG,
  PDF or XML, which can run script). On a bucket whose start proof
  passed, a download is a presigned URL of the bucket: the bytes come
  from the bucket, with the type, disposition and caching the link
  signed, whatever headers the object was stored with. Otherwise it is a
  node link (below).
- **Uploads are node links, on every node.** The library that
  signs bucket URLs cannot sign the `Content-Length` header, so a
  presigned upload could not hold the browser to the size the app
  allowed. A node link checks it: the node refuses, before reading the
  body, another `Content-Length`, a chunked body or another
  `Content-Type`, and writes the file only if it does not exist yet. On
  a bucket that write is one conditional `PUT`, which takes at most
  16 MiB, so an upload link allows 16 MiB at most there. For larger
  files, send them to the actor in chunks through a stream
  (`open_write`). Larger presigned uploads may come in a later release.
- **Node links** are `/_wasmkeep/blobs/v1/<token>` on the app's public
  port, under the app's own hostname: the node file's `blob-link-base`
  when set, else `https://` and the app's first hostname, else
  `--advertise`. The token carries an HMAC under a key derived per app,
  so any node of the app checks it and no other app's node accepts it.
  A node link's download carries `X-Content-Type-Options: nosniff` and
  a sandboxing `Content-Security-Policy`. Node links cost the node's
  bandwidth and a request slot each.
- **Upload links are create-only, not single-use.** While the file
  exists the link fails (`412`); if the app deletes the file before the
  link expires, the link can create it again. So give every upload a
  key never used before (`uploads/<random>`), and never reuse it.
- **Uploads are spooled within a budget.** A streamed write and an
  upload link's body are written to the node's disk before they become
  a file. An upload link holds its whole size of the app's and the
  process's spool budgets (the limits above) before it reads a byte,
  and a streamed write holds each byte as it is written; both give it
  back when the write ends, however it ends. Past either budget an
  upload link answers `503` and a streamed write fails with
  `unavailable`: retry later. While one body of an upload link is
  arriving on a node, the same link sent to that node again answers
  `409`; on a cluster each node checks its own. A body that sends
  nothing for 60 s, or arrives slower than 16 KiB/s on average once its
  first 30 s have passed, is aborted (`408`), and every upload, its
  commit included, must end by its link's expiry plus one hour. One
  app's spooled writes never take more than half the process's budget.
  A whole-file `put` (16 MiB at most) is not counted in these budgets.

`--blob-links auto` (the default) presigns downloads on a bucket whose
start proof passed and uses node links otherwise; `node` uses node
links only; `presigned` refuses to start when the proof fails.
`wasmkeep_blob_links_mode` says which a process uses.

<a id="parts-of-a-file"></a>
**Parts of a file.** A download link takes `Range`, so a player can seek
and a client can resume. A node link answers as S3 does on a presigned one:

| Request | Answer |
|---|---|
| One range (`bytes=0-99`, `bytes=100-`, `bytes=-100`) | `206` with `Content-Range`; only those bytes are read from the bucket |
| A range that starts past the end | `416` with the file's size in `Content-Range` |
| Several ranges, or one that is not valid | `200` with the whole file |
| `If-Range` with the file's `ETag` | The range if the file is still that one, else the whole file |
| `If-Range` with a date | The whole file |

A node link also takes `HEAD`, and says of the whole file what `GET`
would. A presigned link takes `GET` alone: that is what it was signed for.

**Open downloads.** A node has at most 512 downloads through its links open
at once, all apps together (`--max-open-downloads`). The next one is
answered `503` with `Retry-After: 1`. A client that reads slowly keeps its
download open, and some of the node's memory with it; one that stops reading
is cut after one to two minutes. Presigned downloads do not count: the bucket
serves them.

**Links in the wild.** A URL leaks through history, logs, `Referer`
headers and screenshots: serve pages that show download links with
`Referrer-Policy: no-referrer`. A presigned link shows the bucket's
endpoint and name, the app's prefix layout and the access key id that
signed it (never the secret). With temporary credentials a presigned
link dies when they do: give nodes credentials that outlive the longest
link. Set `--blob-link-endpoint` to the bucket endpoint as browsers
reach it (a node on a private address must), and **never to a host
under the app's own site**: a file that runs script there must not
receive the site's cookies.

## Writing over a file

A write that the network delivers late never undoes a later one that was acknowledged:
each says which version it replaces, and the bucket refuses it once that is gone. And a
server that lost its actor while it was writing gives the write up: it never writes over
a file of the server that has the actor now.

A delete, and the last request of a file over 16 MiB, name their version too, on a bucket
that honours it: `wasmkeep cluster diagnose` says so in the lines `delete-if-match` and
`complete-if-match`, and a node asks at its start. If an event is cut while one of the two
is on its way, the next write or delete of that file on the same server waits until it has
ended. It waits five seconds at most and is `unavailable` then: try again. The file is free again
once the bucket has answered. If it does not, that takes up to 40 seconds after a cut, and up to
70 seconds while the event still waits.

A write of more than 16 MiB is `unavailable` if another write of the file came first at its very end.
Nothing of it is left then: write it again.

These cases are not covered. All but the last only while a request that got no answer may
still arrive, usually within 40 s, longer behind a proxy that holds requests:

- a file deleted meanwhile can come back, by a late write;
- a late request is taken after all if the file is back to the very content it was to
  replace or delete. After a delete, that is a file written again with the same content;
- on a bucket that does not honour the condition, a late delete takes any file written since,
  and a late write of more than 16 MiB replaces it;
- on a store that gives a file no `ETag`, no write has the condition. Every bucket that
  passes the check a node makes at its start gives one.

The wait on the same server closes the second and the third for an actor's delete and large
write. It does not help once the actor moved to another server, after the server was restarted
or lost its lease, after a request that ended without any answer
(`wasmkeep_blob_unanswered_total` counts them), for an upload link that another server takes,
or for the files of the front, which any server writes.

**In what order your own writes count:** a streamed write (`open_write`) becomes the file
when it is finished, not when it is opened. One that is finished after a later `put` of
the same key replaces it.

**When you give a condition yourself,** `conflict` means that the bucket refused the
write: the file is there already, or is another version. `unavailable` means that it is
not known whether the write landed, also when the bucket first answered with an error
and then refused it. Read the file before you write it again.

**If a file must never change behind the app, write each version under a key of its own**
(`report/<random>`), and keep the key in a row: then nothing is ever written twice.

## A row and its file

A file call is durable when it returns; a plain database write is not
durable until its event's changes reach the bucket, and later still in
a class with [batched writes](adr/0034-batched-plain-writes.md). So a
row and its file can part. The host knows owners, not references, and
repairs neither case: the app does, in this order.

- **Recording a file**: write the file first, then the row that names
  it, and make the row durable at once: `storage.flush` after it, or
  `exec-durable` for the row itself ([what saved means](what-saved-means.md)). A node that dies in between leaves
  a file no row names, never a row that names no file.
- **Uploads from a browser**: give each link a fresh key
  (`uploads/<random>`); record the pending upload with its expiry and
  flush; when the browser says it is done, check it with `head` and
  record it as confirmed; from an alarm, delete pending uploads past
  their expiry, and any file that reappears at a key already deleted.
- **Deleting a file**: remove the row, make it durable, then delete
  the file; treat a `head` that finds nothing as a row to drop.

## When an actor ends

An actor's files end with it: `delete-self`, `delete-self-durable`,
`wasmkeep actor delete` and idle expiry all remove them. A new actor at
the same address starts with no file, even before the old ones are
gone, and even if one is never removed: each life of an
address has its own namespace (its *incarnation*), and a sweep removes
the old one's files within about 25 hours, checking first that the actor
really moved on. `wasmkeep app delete` removes every file of the app, and
`deploy --recreate` starts the app's files afresh at once.

**Idle expiry counts events only.** A file downloaded through a link
every day does not keep its actor alive: no code runs. An actor whose
files must outlive a quiet period needs an alarm, or no
`expire-after-idle`.

**`actor restore` restores rows, not files.** It rewinds one actor's
database; its files are as they are now. A restore to a point before a
delete gives the actor its old rows but keeps the current life's file
namespace, including any files written since the delete. A row
may name a file deleted since: check with `head` before trusting a
restored row. To get the files of a past moment, restore the whole app
from a backup into a prefix of its own and copy them out
([backups](deploy/backup-and-restore.md#files-and-assets)).

## The bucket's own rules

Some files are left behind on purpose, and a lifecycle rule on the
bucket is the backstop:

- **Strays**: an upload still running a day after its actor was
  deleted, or a stream written before a crash, can leave a file in a
  namespace nothing names. Expire objects under `<prefix>state/*/*/blobs/`
  older than the longest a file must live only if the app keeps no file
  that long; otherwise leave them, they cost storage only (and count in the
  app's stored bytes). From 0.6.0 to 0.17.5, in a bucket with a prefix, files
  whose removal at the delete failed or was cut short were left this way too,
  and up to 0.17.6, in any bucket, when the node that checks ran no actor in the
  day after. Up to 0.19.2 it was so in every app without the
  [recorded-head format](cluster-upgrades.md#the-recorded-head-ownership-format)
  (the default) for an actor that was not running, and in any app for an
  upload that landed more than an hour after the delete:
  `wasmkeep_blob_sweeps_total{outcome="aged_out"}` counted the deletes whose
  check was given up, most of which left no file. From 0.19.3 the check is made
  in each of these cases, and given up only when no file is there; the counter
  and one line in the log, with the folder, say when files wait for more than
  25 hours. What an earlier version left is not found again (a folder
  `blobs/<epoch>/<class>/<id>/` of the app is that of the actor whose name has
  the SHA-256 `<id>`): do not delete it by hand, since an actor made again at
  the same name keeps its files there too. The lifecycle rule above is the way
  to remove it. An
  [in-place restore](deploy/backup-and-restore.md#restore-an-online-archive)
  of a fresh backup brings back only the files of actors that exist.
- **Incomplete multipart uploads**: streamed writes larger than 16 MiB
  use multipart uploads. One the node abandons is aborted, and a rule
  that aborts incomplete multipart uploads after a day takes those that a
  crash left, or an event that was cut while it sent the parts. **Set that rule on a
  bucket with such files:** WasmKeep does not look for these parts, and nobody else removes
  them. Every provider below supports the rule:
  AWS S3 and MinIO (`AbortIncompleteMultipartUpload`), Cloudflare R2
  (object lifecycle rules, "abort incomplete multipart uploads"),
  OVHcloud Object Storage (S3 lifecycle configuration).
- **Versioning**: WasmKeep never reads object versions. A bucket that
  keeps old versions keeps deleted files as old versions too, until its
  own rule removes them.

**CORS.** Upload links are node links on the app's own hostname: a page
served from that hostname needs no CORS rule. A page on another origin
cannot upload through them (the node answers no preflight). Presigned
downloads are plain navigations or `<img>`/`<video>` loads, which need
none either; a page that `fetch`es a presigned URL needs a CORS rule on
the bucket allowing `GET` from the app's origin.

## What files an app has

```sh
wasmkeep app files --app acme/shop --bucket s3://acme-wasmkeep/prod
```

The command counts the app's files and their stored bytes. It gives totals
for plain files and for sealed files by data key number. It also counts files
over 16 MiB and the requests to write every file again. Files left by an
earlier life of the app are counted apart.

It names up to ten files of each kind below. Use `--json` for every name.

- Plain files that begin with `WKSEAL` and a zero.
- Plain files that would exceed 5 GiB once sealed, including their content type.
- Files of a later form, or under a number the app does not have.
- Headers that do not open.

In an app whose files are not encrypted every file counts as plain, whatever it
begins with. In one whose files are
[encrypted](deploy/encrypting-an-app.md#a-new-app-with-its-files) the counts go by
the header, and a plain file is named: its nodes refuse it, so something else wrote it.
Give `--secrets-key secrets.key` to check the headers that fit in 1,024 bytes.
The command says how many it opened. It does not check the rest of the file.

The command prints the request cost to stderr before it starts. It reads two
markers and how the app is encrypted, and lists the files. For each file of the current epoch at least seven
bytes long it reads up to the first 1,024 bytes in one request. Checking
headers reads the current key and each earlier key needed. Use
`--concurrency 8` to read up to eight files at once. The default is 16.

With `--probe` the command makes up to nine more requests. It asks the bucket whether the last
request of a write in parts takes a condition
([why that matters](#writing-over-a-file)): this writes one small object
under `probe/` and deletes it. Without `--probe` it changes nothing. A server without a
bucket keeps its files on its own disk, which the command does not read.

## Several apps, backups, metrics

- In a process of several apps, each app's files, links and limit are
  its own; `--max-blob-bytes`, `--blob-links` and
  `--blob-link-endpoint` are the process's, and `max-app-blob-bytes`
  and `blob-link-base` are `[[app]]` fields of the
  [node file](reference/node-file.md).
- `backup create` copies files and assets, `backup restore` writes them
  back: [files and assets in backups](deploy/backup-and-restore.md#files-and-assets).
- The `wasmkeep_blob_*` series are listed in [monitoring](monitoring.md).
