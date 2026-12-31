# 0030. Files and static assets

- Status: accepted and shipped in 0.6.0 (proposed 2026-11-14); revised after an adversarial review
  (asset contents refreshed before reuse, a start proof of every link
  condition, fixed-length namespaces, the sweep judged only after a
  delete's outcome, stored headers overridden on download, indexes
  content-addressed, the fallback index the one served before);
  section 9 amended 2026-11-17 for `0.6.0` (manifest format 7; the
  hostname picks the app's assets; a bucket layout with separate
  contents and indexes; collection guarded by deploy and collection
  markers instead of refreshed ages; slices A1 to A7). Section 9 accepted
  and built (2026-11-17); the files themselves shipped in 0.6.0.
  Sections 1 to 8 amended 2026-11-17 for `0.6.0`, against what shipped
  since they were written (online backup and restore, batched writes,
  the recorded head, several apps per process, operation ids): backups
  copy files and assets; `actor restore` keeps the current incarnation;
  the incarnation stays in the database; the sweep record's order in a
  batched class; slices B1 to B8 (under "Plan"). Each change is marked
  "Amendment (2026-11-17)" where it applies. The questions that
  amendment left are settled the same day ("Decisions on the open
  questions"): an epoch in every file key, a sweep record on every
  delete, and eight smaller rules.
- Date: 2026-11-14
- Milestone: [Next](../../ROADMAP.md#next), `0.6.0`, after data access
  (`0.5.0`) and several apps per process
  ([ADR 0038](0038-several-apps-per-process.md), earlier in `0.6.0`)
- Follows: [ADR 0021](0021-the-app-model.md) (the app is the unit),
  [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md) (the
  app's root, `state/<tenant>/<app>/`), [ADR 0023](0023-the-front.md)
  (the front, routing), [ADR 0026](0026-the-project-file.md) (the project
  file), and [ADR 0028](0028-actors-that-end.md) (actors that end: the
  delete routine, idle expiry and `app delete`). Since the amendment of
  2026-11-17 also [ADR 0033](0033-data-access-export-and-online-backup.md)
  (backup and restore), [ADR 0034](0034-batched-plain-writes.md) (batched
  writes), [ADR 0035](0035-a-recorded-head-on-hand-over.md) (the recorded
  head) and [ADR 0038](0038-several-apps-per-process.md) (the node file,
  app runtimes).
- Amends: [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md)
  (two families under an app's root, `blobs/` and `blob-sweeps/`, and one
  beside its versions, `apps/<t>/<a>/_assets/`),
  [ADR 0023](0023-the-front.md) (routing: assets before the front, and
  `/_wasmkeep/blobs/`; `front-core` imports `blobs`),
  [ADR 0026](0026-the-project-file.md) (an `[assets]` section),
  [ADR 0012](0012-bucket-garbage-collection.md) (collecting unused
  assets), [ADR 0028](0028-actors-that-end.md) (a delete also ends
  the actor's files), and
  [ADR 0033](0033-data-access-export-and-online-backup.md) (a backup
  copies files and assets, a restored app gets them back, and a restore
  of one actor keeps its current files: section 5).

## Context

An actor has one SQLite database, capped at 1 GB, replicated by shipping
its pages to the bucket (ADR 0007). That is the wrong place for a photo,
a PDF or a video: every byte written becomes history to upload, keep and
restore, and a restore downloads it again. Today an app that stores files
does one of two things, both poor: it puts them in the database, or it
calls a storage service of its own with credentials in its configuration.

The front (ADR 0023) serves every path outside `/actor/`. A site's HTML,
scripts and images reach the browser only through it: each request
instantiates the front, and its component carries the files or fetches
them. Nothing a node knows makes a request for `app.js` cheap.

The roadmap ("Next", `0.6.0`, files and static assets) asks for:

- **files** for actors and the front, kept in the app's part of the
  bucket, with links a browser uploads to and downloads from directly;
- **static assets** shipped with `wasmkeep deploy`, served by every node
  without waking any code, with a rule for paths that match no file;
- redirects and routes left to the front's own code.

What the code gives us to build on:

- Every node opens the bucket with the `object_store` crate (0.14.2),
  through `AmazonS3Builder::from_env` and an `Arc<dyn ObjectStore>`
  (`crates/wasmkeep-cli/src/lib.rs`, `crates/wasmkeep-cluster/src/object_store.rs`).
  The concrete `AmazonS3` implements `object_store::signer::Signer`,
  whose `signed_url_opts` presigns one request with SigV4 and binds
  given headers and query parameters to the signature. The trait object
  does not expose it.
- The node's credentials cover the whole bucket prefix: every app's state,
  deploys, the sealed secrets and `cluster/secret`. They must never reach
  a guest, and a guest must never name a full object key.
- `Manifest::parse` (`crates/wasmkeep-server/src/apps.rs`) returns `None`
  on any line it does not know, and a node that cannot read a version
  stays not ready. New lines need a new format and a capability word, as
  the front had (ADR 0023, "Compatibility"). Assets took format 7
  (section 9). Files add no line: a deploy reads each component's
  imports, as it does for `storage.flush` (ADR 0034, section 15), and
  asks for the word `blobs` (section 11).
- Deploy collection (`crates/wasmkeep-server/src/apps/collect.rs`) follows
  only plain version ids (lowercase letters and digits): a key beginning
  with `_` beside the versions is never taken for one.
- `/_wasmkeep/` on the public port is the server's, and no component ever
  sees it (`App::route`).
- ADR 0015, 0019 and 0029 built key-value, queues, workflows and a shared
  database as SDK patterns over actors, with no host function. This
  record does not: see "Why a host interface" under Alternatives.

## Decision

### 1. Who owns a file: one namespace per caller

A file (a **blob** in the interface) belongs to exactly one namespace,
and a caller reaches only its own:

- **An actor's namespace** is the actor's. Only that actor's code reads,
  writes, lists and deletes it, as only it reads its database. It ends
  with the actor (section 5).
- **The front's namespace** is the app's front, `_front/main`. Only the
  front reaches it. It ends only by its own deletes or with the app.

No caller names another namespace: the host derives it from where the
code runs (the actor's own address, or the front), never from an
argument. To share a file, its owner hands out a **link** (section 4), or
answers a call with its bytes. A file many actors read belongs to one
actor that serves it, as a database many actors use is kept by one
actor (ADR 0029).

Why not one app-wide namespace: every class could then read and
overwrite every other class's files, a file would have no owner whose
end ends it (an actor's delete could not remove "its" files without a
reference count the host does not keep), and an `internal` class's data
would be readable by any code of the app without a call that its own
code can refuse. Why not let the front read actors' files: the front can
already ask any actor for a link, and the actor's code decides; a direct
path would bypass that code. See "Not decided here" for a read-only link
the front could sign for an actor's file.

### 2. Keys

Under the app's root `R = <prefix>state/<tenant>/<app>/` (ADR 0022):

| Family | Key |
| --- | --- |
| an actor's files | `R blobs/<epoch>/<class>/<name id>/<incarnation>/<key>` |
| the front's files | `R blobs/<epoch>/_front/main/0/<key>` |
| files to remove after a delete | `R blob-sweeps/<class>/<name id>/<incarnation>` |
| the app's last count (section 7) | `R blob-usage` |

- **`<epoch>`** (decided 2026-11-17, decision 1) is 16 lowercase hex
  digits naming this life of the app's state: the first 16 hex digits
  of the SHA-256 of the body of `apps/<t>/<a>/recreated`, one zero byte,
  and the body of `apps/<t>/<a>/restored`, an absent marker counting as
  empty. `deploy --recreate` writes the first marker and `backup
  restore` the second (ADR 0028, section 5; ADR 0033, section 5), each
  with a body never used before, and nodes already read both at start
  to drop stale local files. So an app re-created, or restored in
  place, builds every file key under a prefix the app before it never
  used, and nothing written through an old link can be read by it. An
  app runtime computes the epoch once, at its start, after its
  tombstone and `restoring` checks; both markers change only while one
  of those two fences keeps every runtime of the app stopped. A node
  without a bucket has no markers and uses the same formula over two
  empty bodies. Wherever this record writes `R blobs/<class>/...` or
  `state/<t>/<a>/blobs/` for a live app's files, the epoch segment
  follows `blobs/`.
- `<name id>` is the SHA-256 of the actor's name, 64 lowercase hex
  digits: a fixed length whatever the name (up to 256 bytes, so up to 512
  hex digits written out, past S3's 1,024-byte key and a file system's
  255-byte name), never `.` or `..`. The name itself is written in the
  sweep record's body, so nothing needs to reverse the hash. `_front` is
  not a class, so the front cannot collide with one.
- **`<incarnation>`** is 16 lowercase hex digits, or `0` for an actor
  never deleted since this release. The delete routine (ADR 0028,
  section 1) draws a new one and writes it in the host meta of the empty
  database the reset segment carries, `blob_incarnation`. It is therefore
  durable exactly when the delete is, and every later holder reads it
  with the restored database. A new actor at a deleted address starts in
  a namespace no file of the old one can be in, whatever is still being
  swept or uploaded there.

  **Amendment (2026-12-22, 0.17.6): a new actor draws its incarnation
  too.** Since 0.15 an ended actor's record and history are removed
  ([ADR 0054](0054-ownership-records-that-are-removed.md)), and with them
  the incarnation its delete drew: an actor created at the address after
  that began at `0` again, and read what an earlier life had left there.
  A node now draws an incarnation for an actor of which the bucket has no
  history, whose database names none and on which `on-init` never finished
  (no `init_version`), whatever its class imports. It is written into the
  database before the actor's first snapshot, which is uploaded before any
  code of the actor runs: no request is added, and no file is ever written
  under an incarnation the bucket does not know. An actor with history and
  no incarnation was made before this rule and stays at `0`, where its
  files are. A drawn incarnation has the form a delete's has, so every node
  from 0.6.0 reads it. A node before 0.17.6 still begins an actor at `0`,
  and that actor stays there.

  **Amendment (2026-11-17): the incarnation stays in the database.**
  `blob_incarnation` is one more host meta value beside `replaced`,
  `operator_delete` and `operator_restore`, written into the empty
  database by the routine that already writes those (`mark_deleted`,
  `crates/wasmkeep-server/src/actor/collection.rs`), so every delete
  carries it in its reset: `delete-self`, `delete-self-durable`, the
  operator delete and idle expiry. It is **not** a field of the
  ownership record (`wasmkeep-owner 2`, ADR 0035), although that record
  now exists and is read at every acquisition. Three reasons. The record
  is not the actor's state: a whole-app restore writes no ownership
  records and `app delete --recreate` removes them, while the database
  is what a backup copies and a restore brings back. A value in the
  record could be acknowledged apart from the reset, and the rule above
  ("durable exactly when the delete is") would need a second proof. And
  the record's parser refuses fields it does not know, so a new field
  would be a new record version and an app format change, for no gain.
  A holder reads the incarnation once per hold, after its restore passed
  the recorded-head gate where the app has it enabled, and before the
  first event; a database without the value (an actor from before this
  release, or never deleted) is at `0`. **Every** delete draws a new
  incarnation, whatever its class imports (decision 2).
- **`<key>`**, the part the guest gives: 1 to 512 bytes of
  `[A-Za-z0-9._~-]` and `/`, made of segments of at most 255 bytes
  separated by single `/`, none empty, none `.` or `..`, not starting or
  ending with `/`. Anything else is `invalid-key`, never `unavailable`.
  With the tenant, app and class at most 64 bytes each, the rest of a key
  is at most 807 bytes with the epoch; a node with an app that imports `blobs` refuses to
  start on a bucket prefix longer than 200 bytes, so no object key passes
  1,024 bytes. The alphabet is the one S3 and `object_store`'s
  `Path` take without escaping, so a key has one spelling in the bucket
  and in a link, and no key can name a parent. A file's display name (with spaces, accents) is the app's data,
  given back in a download link's `filename` (section 4).
- **A node without a bucket** (`serve` with a data directory only, and
  `wasmkeep dev`) does not map keys to paths: a file system cannot hold
  both `a` and `a/b`, and some fold case. Each namespace is a directory
  `<data_dir>/state/<t>/<a>/blobs/<epoch>/<class>/<name id>/<incarnation>/`
  (`<data_dir>` being the app's own when the node file gives it one,
  ADR 0038, section 4) holding
  a small SQLite index (`index.db`: key, file id, size, type, ETag, time)
  and the contents as `f/<random id>`, written to `tmp/` beside them,
  fsynced, renamed into `f/`, then committed in the index; conditions are
  checked in the index's transaction. Files in `f/` or `tmp/` that no row
  names are removed when the node starts. No path is built from a key, so
  nothing below the namespace can be named by one.

The app is still two prefixes, `apps/<t>/<a>/` and `state/<t>/<a>/`, for
deleting, exporting, backups and access policies (ADR 0022). Of the keys
above, `backup create` copies the files only: `blob-sweeps/` and
`blob-usage` are state of the running cluster (section 5, "Backup and
restore").

### 3. The interface: `wasmkeep:actor/blobs`

A new interface in package `wasmkeep:actor@0.2.0`, imported by
`actor-core` and `front-core`. The package version stays: an interface
is added and nothing existing changes, so a component built before links
as it did ([languages](../build/languages.md#upgrading-an-sdk)), as `storage.flush`
was added (ADR 0034, section 15). All five WIT copies carry it:
`crates/wasmkeep-wit/wit/actor.wit`, `crates/wasmkeep-sdk/wit/`, and the
TypeScript, Go and Python SDKs' copies. `actor-core` and `front-core`
import no WASI interface today (the worlds `actor` and `front` add
`wasi:http/proxy`), so both gain `wasi:io/streams@0.2.12` with `blobs`;
and the comment on world `front`, "it has no storage", becomes "no
database": a front has files and nothing else of its own.

```wit
/// Files kept in the app's part of the bucket, in the caller's own
/// namespace: an actor's, or the front's (docs/adr/0030-files-and-static-assets.md).
interface blobs {
    use wasi:io/streams@0.2.12.{input-stream, output-stream};

    record blob-info {
        key: string,
        size: u64,
        /// As given when written; `application/octet-stream` if none was.
        content-type: string,
        /// The bucket's ETag, opaque: compare, never parse.
        etag: string,
        /// Milliseconds since the epoch, by the bucket's clock.
        modified-ms: u64,
    }

    variant condition {
        /// Write whatever is there.
        any,
        /// Write only if no file has this key.
        absent,
        /// Write only if the file's ETag is this one.
        etag(string),
    }

    record write-options {
        /// `type/subtype` with optional parameters, at most 256 bytes.
        content-type: option<string>,
        condition: condition,
    }

    variant disposition {
        /// Downloaded under this name, or the key's last segment.
        attachment(option<string>),
        /// Shown by the browser: only for the types in section 8.
        inline,
    }

    record download-options {
        /// Default 300, at most 3,600.
        expires-in-secs: option<u32>,
        disposition: disposition,
    }

    record upload-options {
        /// The exact size the browser will send.
        size: u64,
        content-type: string,
        /// Default 900, at most 3,600.
        expires-in-secs: option<u32>,
    }

    /// What the browser must send: `method` to `url`, with exactly these
    /// headers, and a body of exactly the size given.
    record upload-link {
        url: string,
        method: string,
        headers: list<tuple<string, string>>,
        expires-at-ms: u64,
    }

    record listing {
        entries: list<blob-info>,
        /// Pass as `after` for the next page; none at the end.
        next: option<string>,
    }

    variant blob-error {
        invalid-key(string),
        /// Past a size limit (section 7).
        too-large,
        /// The app is over its stored-bytes limit (section 7).
        quota-exceeded,
        /// The write's condition did not hold.
        conflict,
        /// Refused as asked (an inline link for an unsafe type, a write
        /// without a valid hold, a closed upload).
        not-allowed(string),
        /// The bucket or disk failed or did not answer in time: not known
        /// to have happened. Safe to retry.
        unavailable(string),
    }

    head: func(key: string) -> result<option<blob-info>, blob-error>;

    /// The whole file, up to 16 MiB (else `too-large`; use `open-read`).
    get: func(key: string) -> result<option<tuple<blob-info, list<u8>>>, blob-error>;

    /// Writes the whole file, up to 16 MiB. Returns once it is durable.
    put: func(key: string, body: list<u8>, options: write-options) -> result<blob-info, blob-error>;

    /// Streams a file, or the bytes `[start, start + length)` of it.
    open-read: func(key: string, range: option<tuple<u64, u64>>)
        -> result<option<tuple<blob-info, input-stream>>, blob-error>;

    /// Starts a streamed write; nothing is visible until `finish`.
    open-write: func(key: string, options: write-options) -> result<upload, blob-error>;

    resource upload {
        /// The stream to write the body to; only once.
        body: func() -> result<output-stream, blob-error>;
        /// Ends the body and makes the file durable, with its condition.
        /// Dropping an upload without `finish` abandons it.
        finish: static func(this: upload) -> result<blob-info, blob-error>;
    }

    /// Removes the file if it exists. Durable when it returns.
    delete: func(key: string) -> result<_, blob-error>;

    /// Files whose key starts with `prefix` as a string (`up` finds
    /// `uploads/a`; `uploads/` finds what is under it), in key order,
    /// after the key `after`, at most `limit` (1 to 1,000). `prefix` is
    /// empty or over the key alphabet and may end with `/`; `after` is a
    /// key.
    list: func(prefix: string, after: option<string>, limit: u32) -> result<listing, blob-error>;

    /// A link a browser downloads the file from, without this code.
    link-download: func(key: string, options: download-options) -> result<string, blob-error>;

    /// A link a browser uploads one new file to, without this code.
    link-upload: func(key: string, options: upload-options) -> result<upload-link, blob-error>;
}
```

- **Durability.** `put`, `finish` and `delete` return once the bucket
  acknowledged the write (on a node without a bucket, once fsynced). A
  conditional write uses the bucket's `If-None-Match: *` and `If-Match`,
  which every node already proves at start (`bucket_check.rs`).
  **Amendment (2026-11-17):** this holds in a class with batched writes
  too (ADR 0034). A file call is never batched and never waits for the
  actor's segment in flight: `put` returns with the file durable while
  the row that names it, written by a plain `exec`, may still be unsent
  for up to `--max-unsent-age` plus its upload. Section 6 says what that
  leaves behind and what the docs tell apps to do.
- **When.** In any event of an actor (`on-init`, requests, calls,
  alarms, socket events) and in any front request. Each call waits on the
  bucket and counts against the event's wall clock, not its CPU budget.
  A streamed read or write is bounded by the event's wall (30 s for the
  front): files larger than an event can move go through links. Streams
  and uploads still open when the event ends are closed and abandoned.
- **Writes need a valid hold.** An actor's `put`, `open-write`, `finish`,
  `delete` and `link-upload` are refused with `not-allowed` unless the
  node holds the actor (ADR 0020), checked when the call starts; a
  `finish` or `delete` whose acknowledgement arrives after the hold
  lapsed returns `unavailable`, as `exec-durable` does. The write may
  still have landed: a plain PUT is not fenced (section 6).
- **Listing** uses the bucket's listing of the prefix's last full
  segment (`object_store` matches whole segments) with an offset, and
  filters the rest of the prefix on the node.
- **Not transactional.** Blob calls are not part of the database's
  transaction, may run inside one, and survive its rollback. They are
  not part of a batched class's segment either, and `storage.flush` does
  not wait for them: they are durable on their own.
- **Streams** use `wasi:io`, which every actor and front already links
  (it comes with `wasi:http`), so a front can splice a file into its
  response body without holding it in memory. A streamed write uses the
  bucket's multipart upload; an abandoned one is aborted, and the
  bucket's own rule for incomplete multipart uploads is the backstop the
  docs ask for.
- **SDKs.** Rust and TypeScript first: `blobs::put`, `get`, `head`,
  `delete`, `list` (with an iterator over pages), `link_download`,
  `link_upload`, and in Rust `open_read` and `open_write` (an `io::Read`
  and `io::Write`). TypeScript gets the buffered functions and the links
  first, and streams once its bindings carry `wasi:io` resources (to be
  checked when built). The other SDKs come later; the API reference
  (`crates/wasmkeep-wit/tests/api_reference.rs`) lists them as missing
  until then.

### 4. Links

A link is a URL that allows one kind of request on one file until it
expires. It is a **capability**: whoever holds it can use it, nothing
ties it to a user, and it cannot be revoked before it expires except by
deleting the file (a download) or rotating the credentials that signed
it. So links are short-lived, narrow, and never logged by the host (logs
name the key and the namespace).

**Amendment (2026-11-17, as built): upload links are node links in
`0.6.0`.** `object_store` refuses to sign `content-length` (the signer
controls it), so a presigned `PUT` could not bind the size the app
allowed, and an upload link is a node link even on a bucket whose proof
passed. A node link's upload is a create-if-absent write; on a bucket
that is one conditional `PUT` (a multipart upload takes no condition
here), so an upload link takes at most 16 MiB there, and at most
`--max-blob-bytes` on a node without a bucket. Downloads are presigned as
below. The start proof and `cluster diagnose` check what a download
relies on (the signed type and disposition, one key only, a changed
parameter refused, the expiry); `presigned-upload` is reported skipped.
To revisit after `0.6.0` if browsers need larger uploads: our own SigV4
presign of `PUT` with `content-length` signed, or presigned multipart
parts.

**Presigned links** (a node with a bucket that passed the start proof
below). `signed_url_opts` builds the URL from the store's own endpoint,
so the node builds a second, signer-only `AmazonS3` for the link
endpoint (below), with the same credential provider, region, bucket and
addressing style (path or virtual-hosted) as its own store, and signs
with it (SigV4 query signing):

- **Download**: `GET` (a browser's `HEAD` is refused by the signature;
  links are for GET), the exact object key, the expiry, and the signed
  query parameters that override whatever headers the object was stored
  with: `response-content-disposition` (section 8),
  `response-content-type` (the stored type for an inline link,
  `application/octet-stream` for an attachment), `response-cache-control`
  (`private, max-age=<seconds left>`) and `response-content-encoding`
  (`identity`). The browser gets the bytes from the bucket, with the host
  out of the path.
- **Upload**: `PUT` to the exact object key, with signed headers
  `content-length` (the exact `size`), `content-type` (exactly as
  given), `if-none-match: *` and `cache-control: private, no-store`. The
  browser sends the body with those headers (`content-length` is set by
  the browser from the body). A different size, a different type, a
  missing header or a key that already exists is refused by the bucket.
  Other headers the uploader adds (`Content-Encoding`, `x-amz-meta-*`)
  may be stored with the object; downloads override every one that
  matters, and the start proof checks that unsigned `x-amz-` headers are
  refused. Upload links are **create-only**: while the file exists the
  link fails. They are not single-use: if the app deletes the file
  before the link expires, the link can create it again. So each upload
  gets a key never used before (`uploads/<random>`), the app records the
  key as used once confirmed, and deletes any file that reappears at a
  key it already deleted. To replace a file, an app uploads to a new key
  and deletes the old one.
- **Expiry**: download 300 s by default, upload 900 s, at most 3,600 s
  for both. SigV4's own ceiling (7 days) is never approached. With
  temporary credentials (a role), a link dies when they do, which may be
  sooner: `object_store` does not say when they expire, so the host
  cannot shorten the link to match, and the docs say to give the node
  credentials that outlive the longest link.
- **The signed host** is the bucket's endpoint as browsers reach it:
  `--blob-link-endpoint URL` on `serve` (default: the endpoint the node
  uses, `AWS_ENDPOINT` or the provider's). A node that reaches its
  bucket on a private address must set it; the signature binds the host,
  so a link to an unreachable address is useless, not unsafe.
  **Amendment (2026-11-17):** with a node file (ADR 0038, section 4)
  this stays a process setting on the command line, like the bucket and
  its credentials, which every app of the process shares:
  `--blob-link-endpoint`, `--blob-links` and `--max-blob-bytes` are the
  process's; only `max-app-blob-bytes` is an `[[app]]` field (section 7).
- **CORS** for uploads from a page is the bucket's configuration, the
  operator's to set (allowed origin the app's, method `PUT`, headers
  `content-type` and `if-none-match`). The docs give it per provider;
  `cluster diagnose --origin` checks it (section 10).

**Node links** (a node without a bucket, a bucket that failed the start
proof, or `--blob-links node`). The URL is the node's own public port,
`/_wasmkeep/blobs/v1/<token>`:

- **Amendment (2026-11-17): the link's host** (decision 7). A process
  that serves several apps routes the public port by hostname first
  (ADR 0038, section 6), `/_wasmkeep/` paths included, so a node link
  must carry a hostname of its app. The URL's scheme and authority come
  from configuration only, never from the request being handled: the
  `[[app]]` field `blob-link-base` (a URL with no path, for example
  `https://shop.example.com`) when set; else `https://` and the first
  hostname the node file lists for the app; else, with one app and no
  hostname table, `public-advertise`. The token is then checked by the
  app runtime the hostname picked, under that app's MAC key: "a node of
  another app" below also means another app's runtime in the same
  process. A stopped runtime's hostnames answer 503 (ADR 0038,
  section 3), node links included.

- `<token>` is the base64url of a record (version, tenant, app, epoch,
  namespace, incarnation, key, method, expiry, and for an upload the
  size and type; for a download the disposition) followed by an
  HMAC-SHA256 over it. The MAC key is derived from `cluster/secret` with
  HKDF and the label `wasmkeep blob links v1 <tenant>/<app>`; a node
  without a bucket keeps a random key in its data directory. Any node of
  the app verifies a token; a node of another app refuses it (`403`)
  before reading a body, as its key and its app differ, and a node that
  has seen the app's tombstone (ADR 0028, section 5) refuses every token.
  A token of another epoch is refused the same way: the MAC key is the
  same after a re-creation, the epoch is not.
- **Amendment (2026-12-29): `cluster/secret` lies in the bucket in the
  clear,** so whoever can read the bucket and reach a node can make a
  node link: a download shows what the bucket shows already, and an
  upload writes a new file where none is. An app whose files are
  encrypted has links of a second form, under a key that the bucket does
  not hold ([ADR 0063](0063-files-encrypted-in-the-bucket.md), section
  5), and its nodes refuse this one.
- A download streams the file from the bucket or disk with the response
  headers of section 8, never the stored ones.
- An upload refuses, before reading, a `Content-Length` other than the
  signed size, a chunked body, or a `Content-Type` other than the signed
  one. It streams exactly the signed number of bytes to the bucket as a
  create-if-absent write and commits only if the body then ends: a short
  body, or one that does not end there, aborts the write and answers
  `400`. An existing key answers `412`. The whole upload must end by the
  link's expiry plus one hour, or it is aborted.
- They cost the node's bandwidth and a request slot each, and are
  counted (section 7). Rotating `cluster/secret` ends every node link.
  In a process with several apps the connection counts in its app's
  share of public connections (ADR 0038, section 8). A node link is a
  plain request, never a socket session (ADR 0037).

`--blob-links auto|presigned|node` (default `auto`): `auto` presigns on a
bucket whose start proof passed, and uses node links otherwise; `presigned`
refuses to start when the proof fails. **The start proof**, beside the
conditional-write check every node runs on `probe/`, sends to the link
endpoint, with links signed for it, every case a link relies on. It runs
once per process, not once per app (amendment of 2026-11-17: the bucket,
its credentials and the link endpoint are the process's, ADR 0038,
section 2), and its result holds for every app runtime, including one
the supervisor restarts in place:

1. an upload of the right size, type and headers lands;
2. the same link again is refused (the key exists);
3. uploads with another size, another type, without `if-none-match`, or
   with an unsigned `x-amz-acl: public-read` header, each to a fresh key,
   are refused;
4. a link signed for one key writes no other;
5. a download link returns the bytes with the signed
   `response-content-type` and `response-content-disposition`.

About ten small requests at start. Any case failing, or the link
endpoint not answering from the node, makes the node use node links,
said once in the log and in `wasmkeep_blob_links_mode`. A store that
ignores any one of these conditions would let a link holder store
another size, type or key than the app allowed, or overwrite a confirmed
file: the proof is what lets a node trust links at all. `cluster
diagnose` runs the same cases (section 10).

Amendment of 2026-12-24: with `auto` the proof no longer holds the start up (about
0.8 s on a real bucket). It runs beside the rest, and a download link asked for before
its result waits for it, so no link is ever signed on trust. With `presigned` the start
still waits, since a failed proof ends it.

### 5. Lifecycle

**An actor's files end with the actor.** ADR 0028's delete routine
(`delete-self`, `delete-self-durable`, `actor delete`, idle expiry)
gains two steps, on every delete carried out by a node that announces
`blobs`, **whether or not the actor's class imports `blobs`**
(decision 2):

1. **Before the reset is uploaded**, the node writes the sweep record
   `R blob-sweeps/<class>/<name id>/<old incarnation>`, whose body is the
   actor's name and the word `pending`.
   If it cannot be written, the delete fails as an upload failure does
   (ADR 0028: given up, or `internal` for the durable delete). The reset
   then carries the new `blob_incarnation`.
2. **Once the reset is acknowledged** while the hold is valid (ADR 0028:
   only then is the delete done), the node rewrites the record's body as
   `swept` (creating the record again if it is missing), then removes
   everything under `R blobs/<class>/<name id>/<old incarnation>/`, in the
   background, at most 1,000 keys per delete request. Download links to
   those files fail from then on. A delete given up (the upload failed)
   leaves the record `pending` for the pass to judge.

**Amendment (2026-11-17): the order in a class with batched writes**
(ADR 0034). A reset is uploaded only at the acknowledged head with
nothing in flight (ADR 0034, section 7), so every delete of a batched
actor flushes first (`delete_recorded`, and the durable delete in its
call). The two steps fit around that as follows:

- the flush runs first. If it does not reach its `Flushed` barrier the
  delete is not recorded, as today, and **no sweep record is written**:
  nothing was decided;
- step 1 runs between the barrier and `ship_reset`: the record is in the
  bucket before any byte of the reset is sent, in a strict class as in a
  batched one;
- step 2 waits for the bucket's acknowledgement of the reset itself,
  under a valid hold. A captured batch, a plain write's answer, or a
  durable delete that answered `internal` while "still uploading"
  (ADR 0034, section 4) is not that acknowledgement: the record stays
  `pending`, and the pass below judges it from the bucket. Nothing is
  ever swept on a delete the bucket has not recorded.

The cost is the one already stated: one object more per delete, written
after the flush and before the reset.

**The sweep pass.** One node per app (the live node with the lowest id,
as idle expiry chooses it, ADR 0028, section 4) lists `R blob-sweeps/`
once a minute and, for each record:

- **Pending**, and last modified more than 10 minutes ago (by the
  bucket's clock; a younger one may belong to a delete still running):
  a judging job is queued as the operator delete's job is (ADR 0028,
  section 3: the owner runs it in the actor's mailbox, so after any
  delete routine already there has its outcome; or any serving node
  acquires the actor if nobody holds it). It restores, **fences** (ADR
  0028, section 3, step 3: what a restore read is the state only once
  this hold's upload is in), and reads `blob_incarnation`. If it differs
  from the record's, the delete happened: step 2. If it is the same, the
  delete did not happen, and no late reset can make it happen after the
  fence: the record is deleted and no file is touched.

  **Amendment (2026-11-17): the judging job is an acquisition like any
  other.** It goes through `ensure_owner_with`, as the operator delete
  and idle expiry do (ADR 0035, section 6), so in an app with the
  recorded head enabled its restore must prove the recorded floor before
  the job reads anything. A refusal (the floor not proven within the
  discovery bound, a missing link, a failed restore) judges nothing: the
  record stays `pending`, the actor enters the shared retry cooldown,
  and the next pass asks again. Only a verified restore followed by the
  fence may answer "not deleted", since that answer removes the only
  record of the old incarnation's files. The job runs no guest code and
  must not count as activity: its hold has to release the record's
  `idle-since` as it found it (ADR 0035 does so for a hold never
  activated), so that judging does not keep an idle actor from
  expiring. In a process with several apps the pass is
  the app runtime's, on the lowest-id live node of that app that
  announces `blobs` (the rule idle expiry uses with `ends`,
  `crates/wasmkeep-server/src/actor/expiry.rs`).
- **Swept**: the prefix is listed again, and what is there removed, when
  the record is one hour old and again at 25 hours (by its last-modified
  time): an upload started before its link expired may land well after,
  and a node link aborts an upload one hour past expiry. Then the record
  is deleted.

  **Amendment (2026-11-17, after the review of B1 to B5): every removal
  is judged.** An incarnation can come back: a node without `blobs`
  (mid-upgrade, or downgraded) deletes the actor with a reset that
  carries no incarnation. So each listing, at one hour and at 25 hours
  too, runs the judging job first; only another incarnation removes
  anything, and the same one drops the record (in the mailbox, only if
  it is still the version listed) and touches no file. And a database
  that carries a delete's mark (`replaced` starting `delete `) but no
  incarnation never runs at `0`: its next instance draws a fresh one,
  written into the database before any file call and uploaded with its
  next change (files written before that upload, if the node dies, are
  under an incarnation nothing names: strays, never another actor's). A
  record nobody can judge for 25 hours (no history to fence, no
  ownership record, its class gone, or, in an app without the recorded
  head, an actor that is not resident: acquiring it would rewrite its
  idle age) is dropped, touching no file, and counted
  (`wasmkeep_blob_sweeps_total{outcome="aged_out"}`). A pass reads a
  record's body only when its listed version changed, and acts on at
  most 1,000 records that are due, after filtering. An upload to a presigned link that is still running a day
  later leaks its file; the docs give a bucket lifecycle rule for
  `state/*/*/blobs/` as the backstop for such strays.

  **Amendment (2026-12-22, 0.17.6): a judgement that finds the delete done
  writes nothing.** The fence is needed only to answer that the delete did
  not happen. An incarnation other than the record's is in the history the
  hold restored, and every state built on that history keeps it or replaces
  it. A fence above the delete's reset had a cost: the removal of ended
  actors (ADR 0054) took the actor for one written since and never removed
  it, and idle expiry, for a class with a limit, deleted it again, which
  left a new record to judge, again and again.

  *An upload that lands late.* Hold H deletes and lapses with its reset in
  flight. H' restores the old incarnation before the reset lands, writes,
  and lapses with that segment in flight too. The reset lands, a judgement
  finds the delete done and removes the files; then the segment of H' lands
  above the reset, by its higher generation. That the state goes back is
  the late commit of ADR 0007; its rows would name removed files. The ages
  of the judgements do not rule it out: they count from the delete, and H'
  can hold the actor as long, only reading (a hold writes nothing to the
  history until its first upload), and write and lapse just before one.

  So **a delete is judged done only once nothing can land above it**
  (`blob_sweep::settled`): the last hold before the judgement wrote the
  history's head, or the ownership record has gone unwritten for 30 minutes
  (and the clock skew bound). Otherwise the record waits for a later pass.
  Whether it must is read in the ownership record (its generation, the one
  of its recorded head, its last write) before the actor is taken, since
  taking it writes the record and the wait would begin again. The pass
  leaves such a record out until then, so that it takes no place among the
  1,000 a pass acts on. An actor
  another job holds on the node at that moment, with a hold between, waits
  too. One that never settles ages out at 25 hours, its files left, as any
  record nobody could judge.

  *Why 30 minutes.* A hold sends no upload once it lapsed, the first time
  as at every resend (0.17.6 checks before the first too). In a running
  process its last one ends within 20 seconds plus one per megabyte, and
  any single call to the bucket within the client's retries (3 minutes) and
  one request timeout (30 seconds, or `AWS_TIMEOUT`). The client signs a
  call once, and its own retries send the same signed request: a process
  frozen in between may send it when it wakes, and AWS refuses one signed
  more than 15 minutes before. Not covered: an `AWS_TIMEOUT` near 30
  minutes; a longer freeze on a store that does not check the age of a
  signature; a longer freeze exactly between the check of the lease and the
  signature; and, during a rolling upgrade, a node before 0.17.6, which
  does not check before its first send: frozen there, it can land an upload
  whenever it wakes. A tail on a witness (ADR 0046) is uploaded by the hold
  that takes the actor over, never by the witness, and a judgement takes no
  record that carries one.

  *Why the record's last write is never before the end of a hold that may
  have left an upload.* The 30 minutes count only on a record that names
  nobody, and the acquisition takes it only at the version read. Two things
  write such a record. A release: right after the hold ends, sent again
  later, or by the resolver of an acquisition without an answer; always
  after the end of its own hold. And `actor accept-loss`, which writes over
  a record only once its holder's node lease has run out. A hold that never
  released (its node died) leaves a record that names it, which no
  judgement takes, whatever its age: the next hold's acquisition writes
  over it, once that node lease has run out, and that hold's release is
  later still. The second write of a held record (ADR 0046) names its
  holder. Each is written under a condition on the version before, so no
  older one lands over a later one, and the stamp is the bucket's own. A
  copy of a bucket that kept the stamps would hold old ones, but no upload
  is on its way to it.

  The idle origin the record carries would be an earlier clock, which
  housekeeping does not move. It is not used: a judgement whose own fence
  got no answer keeps the origin, with an upload on its way.

  *Why it waits, and does not fence.* Holds that write nothing come between
  too, and just before a judgement: each delete owes an erase a retention
  window after it, one hour by default, when the first listing is due, and
  idle expiry visits a deleted actor at its limit, which may be one hour.
  A fence only for a hold in between was tried and brought both faults
  back: the actor never removed, or deleted again without end. A judgement
  that found a delete now never writes to the history, so nothing it does
  makes an ended actor look written, and such a visit only puts it off by
  half an hour.

  *What waiting costs.* The first listing has until 25 hours after the
  delete, the last one an hour from when it is due. An actor created again
  and in use does not hold it up: its own write ends the history. One that
  is only read, for a day, at least every half hour, does: its record ages
  out, and so does one whose ended actor is removed (ADR 0054) before its
  last listing. The files then stay, unreachable. None is removed early.
  (Not since 0.19.3: the amendment of 2026-12-26 below.)

  The simulation has holds that restore without a fence, holds that write
  nothing, and rows that land late, and the schedule above step by step;
  judged at once, it loses a file.

  **Amendment (2026-12-22, 0.17.6): what runs on the judgement's hold
  ends its idle origin.** The hold keeps the record's `idle-since` for its
  release, since judging is not activity. An event that waited behind the
  job in the mailbox runs on that same hold, already restored, and its
  release wrote the old origin back: the actor was expired by it, however
  recent the event. `ensure_owner_with`, where every event and every other
  job takes the actor, now ends the origin on a hold it finds.

  **Correction (2026-12-22, #898).** Before 0.17.6 the pass read the
  ownership record of an actor nobody holds without the bucket's prefix:
  under a prefix it found none, judged nothing, and every such record aged
  out. Both reads of a record a node sends to its store itself now go
  through `Cluster::location`, and a key relative to the prefix is a type
  of its own (`state_root::RelativeKey`), which the store does not take.

  **Correction (2026-12-22, 0.18.0, #913): the pass asks for the app's
  record format itself.** An actor nobody holds is judged only in an app
  with the recorded head (decision 8), and a node read that setting (ADR
  0035, section 5) only before an acquisition: one that had taken no actor
  since it started judged none, and the records aged out. A pass with a
  record due now asks first, through the gate an acquisition goes through
  (`Cluster::records_heads`).

  - *How old an answer may be.* As old as the node's lease epoch, as for an
    acquisition: from one lapse of its lease to the next. The setting goes
    one way, and `app format --enable` refuses while a node of the app runs,
    so an answer kept is out of date only for a setting written by hand, or
    for a node that starts while the command runs. An app then seen without
    the format has nothing judged until the next epoch, or until an
    acquisition meets a record in the new format. A node without
    `recorded-head` that starts later in the epoch is not seen before the
    next one either, by a judgement as by an acquisition.
  - *No answer*: the setting unreadable or not answered, the nodes not
    listed, or a live node of the app that does not announce
    `recorded-head`. No idle actor is judged in that pass, whatever an
    earlier epoch read, and the next pass asks again. An actor this node
    holds is judged as before: it was taken under the setting. The log says
    why: each reason once in an epoch, and again every hour while it lasts.
    A record past 25 hours ages out, as any that nobody could judge.
  - *A lapse during a pass.* The judgement of an idle actor is an
    acquisition, which reads the setting again in its new epoch and
    refuses without an answer.
  - *Requests.* With no record due, none. Otherwise one GET of the setting
    in a lease epoch, plus a read of `nodes/` (one LIST, and one GET for
    each node listed) if the format is enabled, both shared with the
    acquisitions of that epoch. An answer that is an error is not kept: the
    same again at each pass with a record due, once a minute, however many
    are due.

  **Amendment (2026-12-26, 0.19.3): files name themselves by their record;
  an empty folder needs no judgement.** Up to 0.19.2 the record of a clean
  delete was judged at both listings like any other. In an app without the
  recorded head, which is how an app is until its operator enables it, no
  idle actor was judged at all; in one with it, the removal of ended actors
  (ADR 0054, a day after the last write of the ownership record) often came
  before the last listing, and then there was no record naming nobody to
  take. Either way the record was dropped at 25 hours with a warning. For
  nearly every delete nothing was there, since the delete itself removes
  the files (step 2). But what that removal had missed (the bucket refused,
  the node stopped), or a late upload had landed, stayed for ever, and the
  only name of it was dropped. Now:

  - *The folder is listed first* (one LIST, its first key). A `swept` or
    `listed` record with nothing under its folder goes on to its next state
    at once: there is no file to take from anyone, whatever incarnation the
    actor is at. No actor is taken, no database restored, no ownership
    record written. A `pending` record is always judged: its delete may not
    have happened.
  - *An actor removed since* (no ownership record, and no history) is judged
    deleted. Nothing of an earlier hold can land a day after the record's
    last write, and the next actor at the address draws an incarnation of
    its own (`blob_sweep::begins`, 0.17.6). No hold is taken for it, so the
    node's lease is checked after both reads. Not covered: a node before
    0.17.6 that creates the actor again at `0` between this read and the
    removal of the files of `0`.
  - *An app without the recorded head*: an idle actor is taken if files are
    there. The release begins its idle age again, as any hold's does in such
    an app: an actor with an idle limit expires later by up to that limit,
    and an ended one is removed a day later. Only when files were left, so
    at most twice for a delete.
  - *Nobody could judge it for 25 hours, and files are there*: the record is
    kept, since nothing else names them, and tried again every half hour.
    The log says it once, with the folder, and
    `outcome="aged_out"` counts it once. Such is an actor made again at the
    address that another node holds all along, or whose class is no longer
    deployed. With no file there, it is dropped without a word.

  A removal the bucket refused is tried again after half an hour too. An
  idle actor taken for it waited that long already, for its last hold.

  A node before 0.19.3 that collects during an upgrade still drops at 25 hours.

**Idle expiry** (ADR 0028, section 4) counts events only. A file
downloaded through a link every day does not keep its actor alive: no
code runs. The docs say so beside `expire-after-idle`.

**`app delete`** (ADR 0028, section 5) already removes every key under
`state/<t>/<a>/`, files included. Nodes stop issuing links when they see
the app's tombstone (within 3 s), and refuse node links after it. The
command lists `state/<t>/<a>/blobs/` again one hour and 25 hours after
the tombstone and removes what it finds, so an upload link issued just
before leaves nothing behind.

**Amendment (2026-11-17): no wait, and no refusal of `--recreate`**
(decision 1). `app delete` does not wait for either listing: it ends
when the data is removed, as before this record, and prints, with its
`Operation ID: <id>` (the tombstone's id,
[operations](../operate/cluster-operations.md#resuming-an-interrupted-delete-or-restore)), the two times and the command that
runs a listing once due: `wasmkeep app delete --app T/A --bucket ...
--resume <id>`. A resume judges "due" by the tombstone's last-modified
time on the bucket's clock; nothing is written into the tombstone,
which is created once and whose body becomes the `recreated` marker.
`deploy --recreate` is **not** refused for files and waits for nothing:
the re-created app has another epoch (section 2), so no key the old app
or its links could write is a key of the new one. It removes what is
under `state/<t>/<a>/` at that moment, as it already requires both
prefixes empty, and whatever lands later lands under an old epoch,
which the new app's sweep node removes (section 7). After a
re-creation the old id is unknown, as today. The cost of an operator
never resuming, for an app not re-created, is strays that stay until
the bucket's lifecycle rule takes them.

**Garbage the host does not collect.** The host knows owners, not
references. A file an actor wrote but never recorded (the event failed
after `put`), or uploaded through a link nobody confirmed, stays until
its owner deletes it or ends. The docs give the pattern: write the file
first and the row after, give upload links unique keys
(`uploads/<random>`), record each pending upload with its expiry, check
it with `head` when the browser says it is done, and sweep pending ones
past their expiry from an alarm.

**Restoring one actor: `actor restore` rewinds the database only**
(amendment of 2026-11-17; this replaces the earlier paragraph, which
sent such a restore to "the same backup" for its files).
`wasmkeep actor restore` (ADR 0033, section 6) writes a past state of
the database as a new segment on the live head. It never touches a
file, and **the replacement keeps the current `blob_incarnation`**: the
job copies it from the database it replaces, with `operator_delete`,
when it sets the staged database's host meta "for this actor now, not
then" (step 6 there). It never takes the value the staged database
held, whether that came from the live history or from a backup run.

- A restore to a point before a delete therefore lands in the
  incarnation the delete drew. The rows come back; the files they name
  were swept, or are being swept, and stay gone. Nothing of the old
  incarnation can be reached again, by the actor or by an old link.
- A restore within one incarnation finds the files as they are now:
  rows may name files deleted since, files written since have no row,
  and a file overwritten since has its new bytes.
- The sweep's judgement is unchanged by a restore: a record is judged
  against the current incarnation, which a restore never moves.
  `tests/cluster/restore.rs` and a simulation case prove it (slice B5).

The docs say so beside `actor restore`: it restores rows, not files; an
app checks a file with `head` before it trusts a restored row, and an
operator who needs the files of that moment restores the app from a
backup into a prefix of its own and copies them out.

**Backup and restore of a whole app** (amendment of 2026-11-17: ADR 0033
left files to this record).

- **`backup create` copies an app's files and its assets.** After the
  app's actors and before its deploys, the run lists `R blobs/` once and
  copies every file it lists into the archive's `data/<sha-256>`, as it
  copies history objects, recording in the run's manifest
  (`runs/<run id>/files/<chunk>`) each file's namespace (class, name id,
  incarnation), key, digest, size and stored content type, and once the
  source's epoch. It lists the current epoch only (the one the two
  markers give when the run starts; a marker changed by the end fails
  the app's run, as ADR 0033 already rules for `recreated`). A file
  larger than 16 MiB is spooled to the run's `--cache` directory, or
  the system's temporary directory, while its digest is computed, then
  uploaded in parts: the archive key is the digest, which must be known
  before the write (decision 4). With the deploys it copies, for each version
  it keeps, the asset index the manifest's `assets` line names and every
  content that index names, from `apps/<t>/<a>/_assets/index/` and
  `_assets/content/` (section 9: never a marker). The source is still
  only read.
- **Files are copied as listed, not at each actor's database position.**
  An actor's database is copied at its own moment, verified by replay
  (ADR 0033, section 4); its files are copied later in the same run,
  each at the moment it was read, with nothing tying a file to the row
  that names it. So in a restored app **a file may be newer than the
  rows that name it**, a row may name a file deleted before the listing,
  and a file may have no row yet. The backup guide says so, with the
  same advice as for one actor: check with `head`, and run the app's own
  sweep of pending uploads after a restore. A file that is gone between
  its listing and its read is left out, not an error; any other failure
  fails the run (slice B6: a partial run records failed actors only, and
  a run with a file missing must not look whole). The undo run of an
  in-place restore copies the epoch from before that restore wrote
  `restored`, which its journal records.
- **Incremental, verified, pruned like the rest.** A file whose key,
  size and `ETag` match the previous complete run's entry is carried
  over without a read. `backup verify` checks that each file's and each
  asset's object is in the archive under its digest (all of them, or the
  sample). `backup prune` counts their digests as referenced by every
  run it keeps.
- **Not copied**: `R blob-sweeps/` and `R blob-usage`, with the other
  intents and counters of the running cluster (ADR 0033, section 4, "Not
  copied, on purpose"). A `swept` record written back beside a restored
  database of that very incarnation would make the pass remove a live
  actor's files. The asset markers `_assets/deploying/` and
  `_assets/collecting/` are not copied either.
- **`backup restore` brings both back.** After the history (step 1 of
  ADR 0033, section 5) and before the app is opened, it writes each file
  back in its namespace **under the target's new epoch** (step 0 has
  just written `restored`, so the epoch the nodes will compute is known
  to the command), with its content type and `cache-control: private,
  no-store` and no other stored header (decision 5), and with the deploy
  (`--deploy backup`) the indexes and contents of the restored versions.
  It writes back **only the files of the incarnation each restored
  database names**: the run's manifest records every actor's
  `blob_incarnation` from the replay it already does, as it records the
  alarm, and files of any other incarnation of that address (an actor
  deleted between its copy and the listing of files) are left in the
  archive (decision 10). A file of an actor the run holds no database
  for is not written either. The front's namespace comes back whole. In
  place, step 4 has already removed everything under `state/<t>/<a>/`,
  files and sweep records included, and an upload through a link issued
  before the restore lands under the old epoch, never in a restored or
  new actor's namespace: an in-place restore waits for no link to
  expire (decision 1). `--deploy keep` leaves `_assets/` as it is.
- **What comes back differs in two ways.** A file's `etag` and
  `modified-ms` are those of the restoring write, not the original's, so
  an app that stored an ETag for a conditional write reads it again;
  the command offers no map from old to new (decision 6). And every
  link issued before the restore is dead: it names the old epoch.

**Versioning is not assumed.** WasmKeep never reads object versions. A
bucket that keeps old versions keeps deleted files as old versions too:
deleting from the app does not erase them from such a bucket, and the
operator's lifecycle rule decides when they go. The same holds for an
archive: a deleted actor's files stay in every backup run that copied
them until `backup prune` drops those runs, as its rows do (ADR 0033).

### 6. Consistency

- **Read after write** within a namespace: a `head`, `get` or `list`
  after an acknowledged write sees it (the bucket's guarantee that
  `cluster diagnose` checks; listings within seconds).
- **Single writer per actor, not per file.** An actor's events run one at
  a time, but a browser holding an upload link writes at any time, and
  the front's requests run at once on every node. Conditions (`absent`,
  `etag`) are how concurrent writers agree; upload links are
  create-only for that reason.
- **A deposed holder's write.** A node that lost the actor's hold
  (ADR 0020) and does not know it yet may still complete a PUT started
  while it held it. The host refuses to start a write without a valid
  hold and never acknowledges one after the hold lapsed, but cannot
  unsend it. Apps that cannot tolerate a stale write use write-once keys
  or `etag` conditions. Within one incarnation this is the only window;
  across a delete, the incarnation keeps a stale write out of the new
  actor's namespace, and the delayed sweep removes it.
- **Moves and failover** move nothing: the files are in the bucket, and
  any holder reaches them. On a node without a bucket, files stay on
  that node's disk with the database.
- **A row and its file can part** (amendment of 2026-11-17). A file call
  is durable when it returns; a plain database write is not, and the gap
  is wider in a class with batched writes (ADR 0034, section 12).
  - *A row lost, its file kept.* The node dies after `put`, or after a
    browser's upload was confirmed, and before the row that names the
    file reached the bucket: in a strict class between the commit and
    the end of its event, in a batched class for as long as the write is
    unsent or in flight. The file is an orphan (section 5, "Garbage the
    host does not collect"). The docs say to make the row durable right
    after recording an upload: `storage.flush`, or `exec-durable` for
    the row itself. A later event of a batched actor can also hand out a
    link to a file whose row is then lost.
  - *A file deleted, its row kept.* `delete` is durable at once while
    the row's removal can be lost the same way, leaving a row that names
    nothing. The docs give the order: remove the row, make it durable,
    then delete the file; and treat a `head` that finds nothing as a row
    to drop.
  - Neither case can cross an incarnation, and neither is the host's to
    repair: it knows owners, not references.
- **Restores** move rows, never files, for one actor; for a whole app
  they bring back files copied at another moment than the rows
  (section 5).

### 7. Limits, quotas and metrics

**Enforced by the host:**

| Limit | Value |
| --- | --- |
| key | 512 bytes, the alphabet of section 2 |
| `get`, `put` | 16 MiB, as a call's body |
| one file (streamed write) | `--max-blob-bytes`, default 1 GiB, at most 5 GiB (one presigned PUT's ceiling on S3) |
| one upload link (amendment of 2026-11-17, as built) | 16 MiB on a bucket (one conditional `PUT`); `--max-blob-bytes` without one; section 4 |
| `list` page | 1,000 |
| content type | 256 bytes, `type/subtype` and `;`-parameters of RFC 9110 token and quoted-string characters only (no CR, LF or control characters) |
| download filename | 255 bytes after the host strips `"`, `\`, `/`, CR, LF and control characters |
| link expiry | 3,600 s |
| links per event | 1,000 |

**Measured, and enforced with a lag.** S3 gives no size for a prefix,
and links bypass the host, so nothing can refuse a write by a total
known at that moment. Once an hour the sweep node lists
`state/<t>/<a>/blobs/` and writes the app's stored bytes and file count
to `R blob-usage`, which every node of the app reads once a minute. With `--max-app-blob-bytes`, writes and upload links are refused
with `quota-exceeded` while the last count is over it, until a count is
under it again. (Amendment of 2026-11-17: in a node file the limit is the
`[[app]]` field `max-app-blob-bytes`, as every per-app `serve` flag is,
ADR 0038, section 4; `--max-blob-bytes` is the process's. A restored app
has no `blob-usage` until its first count, an hour at most after its
nodes start, and is not refused meanwhile.)

**Old epochs** (decision 1). The same hourly pass lists the first level
under `R blobs/`. It counts the current epoch only. Everything under any
other epoch is a stray of a life of the app that has ended (a late
upload after `--recreate` or an in-place restore), and the pass removes
it, at most 1,000 keys per delete request, every hour for as long as
anything is there. Before each such pass the node reads both markers
again and goes on only if they still give its own epoch and its node
lease is valid, checked again before each delete request: a runtime
whose epoch is no longer the app's must never judge another epoch
stale. Counted in `wasmkeep_blob_sweeps_total{outcome="old_epoch"}`.
 The quota can be exceeded by up to an hour of writes
plus every upload link outstanding; the docs say so. Per-actor totals
are the app's to keep (in its database), not the host's. On a node
without a bucket the same count walks the directory, and the disk's own
readiness check (`/_wasmkeep/ready`) stays the hard stop.

**Metrics** (with `tenant` and `app`, like the other series of an app's
work, ADR 0038, section 9; `wasmkeep_blob_links_mode` alone is the
process's and carries no app label, since the start proof is):

- `wasmkeep_blob_ops_total{op, outcome}`: `op` one of `head`, `get`,
  `put`, `read`, `write`, `delete`, `list`; `outcome` one of `ok`,
  `not_found`, `conflict`, `too_large`, `quota`, `not_allowed`,
  `unavailable`.
- `wasmkeep_blob_bytes_total{direction}`: bytes through the host (`in`,
  `out`), node links included.
- `wasmkeep_blob_links_total{kind}` (`download`, `upload`) and
  `wasmkeep_blob_links_mode` (1 for `presigned`, 0 for `node`).
- `wasmkeep_blob_node_link_requests_total{outcome}`: `ok`, `expired`,
  `bad_token`, `wrong_app`, `exists`, `wrong_size`.
- `wasmkeep_blob_stored_bytes` and `wasmkeep_blob_stored_files`: the last
  hourly count.
- `wasmkeep_blob_sweeps_total{outcome}`: `swept`, `not_deleted`,
  `final`, `aged_out`, `failed`, `old_epoch` (slice B7: with the app's
  labels like the rest; a node link over the limit answers `507`).

### 8. Security

- **No credentials in guests.** Guests give keys; the host builds every
  object key from its own app, the caller's namespace and incarnation,
  and the validated key. Links carry only what SigV4 or the HMAC binds.
- **Cross-app and cross-actor.** A namespace is never an argument, so no
  call reaches another actor's or app's files. A presigned link names one
  object key; a node link names its app and is refused by any other app's
  node. Neither can be widened: SigV4 binds the key, method, signed
  headers and expiry, and the token's MAC covers every field.
  (Amendment of 2026-11-17.) Apps that share a process (ADR 0038) share
  its bucket credentials, as they share its engine: what keeps one app's
  code from another's files is the host building every key under the
  caller's own root, not the credentials. The node-link MAC key is per
  app, derived with the app's name, so a token minted under one app's
  hostname fails under another's even inside one process. Presigned
  links of every app of a process are signed by the same access key id;
  a link discloses it, as below, to holders of any of those apps' links.
- **Links in the wild.** A URL leaks through history, logs, `Referer` and
  screenshots. Short defaults, create-only uploads, the expiry ceiling
  and the sweep after a delete bound the damage; the docs advise
  `Referrer-Policy: no-referrer` on pages that show download links. A
  link discloses the bucket's endpoint and name, the app's prefix layout,
  the access key id that signed it (and, with temporary credentials, the
  session token, valid only with the secret it never carries) and the
  actor's class; the name is hashed.
- **What a browser renders.** A file uploaded by one user and opened by
  another must not run as the app's page.
  - Downloads are `attachment` unless asked `inline`, and `inline` is
    refused (`not-allowed`) except for `image/png`, `image/jpeg`,
    `image/gif`, `image/webp`, `image/avif`, `audio/*`, `video/*` and
    `text/plain`. Not `text/html`, `image/svg+xml`, `application/pdf` or
    XML: they can run script or be read as a document.
  - The host builds `Content-Disposition` itself (RFC 6266:
    `attachment; filename="<ASCII fallback>"; filename*=UTF-8''<percent-encoded>`).
  - **Presigned downloads come from the bucket's origin**, not the app's:
    a file that does run script there has no access to the app's
    cookies or storage. The docs require that the link endpoint is not
    a host under the app's own site (no shared parent domain whose
    cookies it would receive).
  - **Node-link downloads come from the app's origin**, so the host adds
    `X-Content-Type-Options: nosniff`, `Content-Security-Policy: sandbox;
    default-src 'none'`, `Cross-Origin-Resource-Policy: same-origin` and
    `Cache-Control: private, max-age=<seconds left>` to every one. A
    sandbox and an attachment do not stop a page from loading the URL as
    a subresource (`<script src>`, a stylesheet): so an attachment is
    always sent as `application/octet-stream`, which `nosniff` keeps from
    running as script or style, and an inline one only has a type of the
    list above, none of which a browser runs. Presigned attachments get
    the same type through `response-content-type`.
- **No path traversal.** The key alphabet and segment rule make `..`,
  `\`, `%2F` and empty segments impossible; on disk, no path is built
  from a key (section 2).
- **SSRF does not apply.** The host never fetches a URL a guest gives:
  links point at the bucket endpoint the operator configured, or at the
  node itself. Outbound HTTP keeps its egress policy (`egress.rs`).

### 9. Static assets

**Deploy.** A version may carry a directory of files served as they are:

```
wasmkeep deploy --app acme/shop --bucket s3://b/p --assets web/dist \
  --assets-not-found spa --assets-front-first api/,auth/ --assets-immutable assets/
wasmkeep deploy --app acme/shop --bucket s3://b/p --no-assets
```

and in the project file (ADR 0026), as the whole truth like every other
section (no `[assets]`, no assets):

```toml
[assets]
dir = "web/dist"                       # required
build = "cd web && npm run build"      # optional, run before the front's
not-found = "spa"                      # "front" (default), "spa" or "404"
front-first = ["api/", "auth/"]        # path prefixes the front answers first
immutable = ["assets/"]                # name prefixes cached for good
watch = ["web/src"]                    # `wasmkeep dev`
```

- `front-first` and `immutable` entries are prefixes of whole segments:
  each ends with `/` (`api/` matches `api/x`, never `apiary.png`); an
  entry without the `/` is refused.
- Flags: `--assets DIR` sets them, `--no-assets` removes them, neither
  keeps the current ones (no copy: the new version names the same
  index, which is content-addressed). `--assets-not-found`, `--assets-front-first` and
  `--assets-immutable` take what the keys take and need `--assets`.
  `--rollback` conflicts with all of them. With a project file they are
  refused, as the other flags that say what the version is (ADR 0026).
- Builds run in the order assets, front, classes, so that a front can
  read the built files' names.

**What is taken from `DIR`.** Every regular file below it, recursively,
with its path relative to `DIR` as its name:

- **Refused** (the deploy fails before writing, naming each): a symbolic
  link (followed nowhere: a link to a home directory must not be uploaded by
  accident), a name that is not valid UTF-8, holds a control character,
  `\`, or a segment `.` or `..`; a top-level `actor/` or `_wasmkeep/`
  (those paths never reach assets); more than 20,000 files; a file over
  25 MiB; more than 512 MiB in all; a name over 1,024 bytes; a name under
  an `immutable` prefix that the previous version has with other
  contents (an immutable name must keep its bytes, or browsers keep the
  old ones for a year); from the floor at `0.14`, a name an earlier
  version served immutable, with other contents (the amendment of
  2026-12-11 below). A name that is not in Unicode NFC is warned
  about: names match as bytes, and some systems write NFD.
- **Skipped**, and listed in the plan: names with a segment starting
  with `.`, except under `.well-known/`.
- **Precompressed files.** For a file `X`, a sibling `X.br` or `X.gz` is
  its Brotli or gzip variant, not a file of its own: the deploy checks
  that it decompresses to `X` exactly and refuses it otherwise (an `X.gz`
  meant as a download of its own is shipped under another name). For text
  types without one (HTML, CSS, JavaScript, JSON, SVG, XML, WebAssembly,
  plain text, source maps), the deploy makes both, kept when they save
  at least 10%. `X.br` without `X` is a file of its own.
- **Types** come from the extension, by a fixed table in the CLI
  (documented with the deploy), `; charset=utf-8` for text types,
  `application/octet-stream` for the rest. The index records them, so a
  later CLI with a longer table changes nothing already deployed.

**Storage: content-addressed, beside the versions.**

```
apps/<t>/<a>/_assets/content/<sha256>     one object per distinct content (a file, or a
                                          compressed variant); immutable
apps/<t>/<a>/_assets/index/<sha256>       one object per distinct set of assets; immutable
apps/<t>/<a>/_assets/deploying/<id>       a deploy with assets is running (below)
apps/<t>/<a>/_assets/collecting/<id>      a collection of assets is running (below)
```

`<sha256>` is the 64 lowercase hex digits of the object's bytes; `<id>`
is 16 random lowercase hex digits. Nothing else is written under
`_assets/`, and no command deletes a key there that it does not
recognise.

- **The index** is text, at most 8 MiB (a deploy whose index would be
  larger is refused), with lines ending in LF:

  ```
  wasmkeep-assets 1
  not-found spa
  front-first api/
  front-first auth/
  immutable assets/
  file index.html text/html;charset=utf-8 identity:<sha256>:<size> br:<sha256>:<size> gzip:<sha256>:<size>
  file logo.png image/png identity:<sha256>:<size>
  ```

  `not-found` once (`front`, `spa` or `404`); `front-first` and
  `immutable` lines sorted, without duplicates; then one `file` line per
  name, sorted by the name's bytes: the name with every byte outside
  `[A-Za-z0-9._~/-]` percent-encoded, the type without spaces, then
  `identity` and, when the variant exists, `br` and `gzip`, in that
  order, each with its content's digest and size in bytes. The form is
  canonical, so one set of assets and rules has one index and one
  digest. A node refuses (as a corrupt version) an index whose digest is
  not the manifest's, with a first line or a line it does not know, out
  of order, or over 8 MiB. A later index form takes a new first line and
  a new manifest format.

  **Amendment (2026-12-11, 0.14.0): names protected across deploys.**
  The second form, `wasmkeep-assets 2`, is the first's with `protected`
  lines after the `immutable` ones:

  ```
  protected <seq> <name> <sha256>
  ```

  one per name, sorted by the name's bytes, the name encoded as in a
  `file` line. Each is a name an earlier version served under an
  `immutable` prefix with that identity digest, which the index does not
  serve so with the same bytes; `<seq>` is the `current` sequence number
  of the last version that did. The deploy computes the set, never the
  caller: the replaced index's `protected` lines and the names it served
  immutable, less those the new index serves under its own prefixes with
  the same bytes. A deploy that gives one of those names other bytes is
  refused, whether the name kept its prefix, lost it, or was removed and
  added again. The second form is written only for an index with at
  least one such line, so an index without one keeps the first form and
  its digest; a node reading the second with none refuses it as
  noncanonical. At most 20,000 lines are kept, and the index stays under
  8 MiB: past either, the lowest `seq` goes first and the deploy warns.
  Immutable responses live a year, but a count needs no clock.

  It takes no new manifest format: it is gated on the app's floor at
  `0.14` (ADR 0043), so no node that would refuse it runs beside it.
  Before the finalize a deploy writes the first form and checks the
  version it replaces alone. The set is not carried by a deploy that
  removes the assets, by one whose replaced index is missing (it warns),
  or across a rollback: the version rolled back to carries its own set.
- **A deploy names its index by the index's digest.** **Manifest format
  7**, written only for a version with assets: format 6's lines (ADR
  0036) plus one, `assets <sha256 of the index>`, after the `front`
  line and before `access`, in the version's identity, so a deploy that
  changes only a file, or only a rule of `[assets]`, makes a new
  version. The line appears at most once. A version without assets is
  written exactly as before, in formats 1 to 6, with the same bytes and
  id. Two versions with the same assets share one index object.
- `_assets` is not a version id (an `_`), so version collection never
  treats it as one, and a CLI from before this release never touches it.

**What a deploy writes, in order.** Every deploy whose new manifest has
an `assets` line does this, a deploy that keeps the current assets
included (it has no files, so it uploads nothing in step 4):

1. It scans `DIR` and builds the index. It checks the capability
   word (section 11), prints the plan and waits for its confirmation.
   Nothing is written before this point, and no deadline runs while
   the prompt waits. If the new version's identity is the current
   one's, the deploy is **unchanged**: it asks nothing, still runs
   steps 2 to 5 and 7 as a **repair**, skips step 6, and ends with
   `unchanged`, or `unchanged, N repaired` when it uploaded N objects
   (the index counts as one).
2. It writes its marker, `_assets/deploying/<id>`, and notes the
   marker's last-modified time `T0`, which is the bucket's clock. From
   here to step 7 it writes the marker again every 10 minutes, through
   the wait and the uploads.
3. It lists `_assets/collecting/`. While a marker there is younger than
   15 minutes, it says `waiting for a collection of assets to finish`,
   waits 2 seconds and lists again. A marker's age is `T0`, plus the
   time passed since on the deploy's monotonic clock, minus the
   marker's last-modified time: so a marker an interrupted collection
   left holds a deploy until it is 15 minutes old, never longer.
4. Only then, it lists `_assets/content/` once, and uploads the contents
   its index names that are not there, then the index if it is not
   there, each with `If-None-Match: *` (an existing one is the same
   bytes by its name, and "already exists" is success), eight at a time.
   A deploy that changes one file uploads one content and one index.
5. It heads the index and every content the index names. One that is
   missing after step 4 stops the deploy. One whose size is not the
   index's (for the index object, not the size of the index the deploy
   built) holds other bytes under that digest: the deploy deletes it
   and uploads it again, the only delete a deploy makes under
   `_assets/`, and safe beside nodes, which check every digest. With
   `--assets-verify` it also reads each object back and checks its
   digest, and replaces a wrong one the same way; that costs a download
   of the whole site, so it is not the default, and it is what to run
   when a node counts `wasmkeep_asset_fetches_total{outcome="digest_mismatch"}`.
   A deploy that keeps the current assets has no bytes: if an object is
   missing or wrong it stops and says to deploy again with `--assets`.
6. It writes the classes, the front, the manifest and `current` as
   today (ADR 0013). It refuses to write the manifest, or to switch
   `current`, more than 30 minutes after it began the last write of the
   marker that the bucket acknowledged, measured on its own monotonic
   clock.
7. It deletes its marker, whatever the outcome, and before the
   collection the same run starts (or that collection would stop on
   its own deploy's marker). A marker left by a deploy that was killed
   is ignored once it is an hour old.

Contents are never refreshed, and written again only by a repair
(step 5): what protects
them is the marker, not their age.

**Collection** (ADR 0012). `wasmkeep deploy` runs it after version
collection, in the same run, after every deploy and rollback. Nodes
never delete an asset. The rule:

> An object under `_assets/content/` or `_assets/index/` is deleted only
> if (a) no manifest of any version directory of the app names it,
> directly (an index) or through its index (a content), (b) it was last
> modified more than the retention window before the collection began,
> and (c) no deploy marker younger than one hour existed when the
> collection began. Otherwise it stays.

The steps, whose order matters:

1. The collector writes its marker, `_assets/collecting/<id>`, notes
   its last-modified time `Tc` (the bucket's clock), and starts a
   five-minute timer on its own monotonic clock from before it sent
   that write. This is the first step of the whole collection run,
   before version collection, whenever the current version has an
   `assets` line or anything is under `_assets/`: version collection
   then takes `Tc` as its "now" too, in place of the workstation's
   clock that it compares to last-modified times today, and stops at
   the same five minutes. For an app that never had assets no marker
   is written and version collection is unchanged.
2. It lists `_assets/deploying/`. It deletes the markers last modified
   an hour or more before `Tc`. If any other remains, a deploy is
   running: it deletes its own marker and stops, having deleted
   nothing, and says `assets not collected: a deploy is in progress`.
   The next deploy or rollback collects.
3. It lists `_assets/content/` and `_assets/index/`, with ages: these
   are the only candidates, so nothing written after this listing can
   be deleted by this pass. It also deletes the markers under
   `_assets/collecting/` older than 15 minutes at `Tc`.
4. It finds what is in use: it lists the app's version directories,
   **every** one that has a `manifest`, in the lineage or not (a version
   a rollback stepped back from, or one a failed deploy left, still
   counts), reads each manifest, and for each `assets` line reads the
   index and checks its digest. A manifest or an index it cannot read
   (a format or a first line it does not know, a digest that does not
   match, a bucket error) stops the step with nothing deleted, and says
   which: a newer CLI collects. **An index the bucket says is not
   there** is handled so that collection never halts for good:
   - of the **current** version: the step stops with nothing deleted
     and says `assets not collected: the index of the current version
     is missing; run the deploy again to repair it`;
   - of **any other** version: that version cannot be loaded any more
     and its index cannot be rebuilt, since the files it was made from
     are gone. The step names it (`version <id> has lost its assets and
     cannot be rolled back to`), counts it as naming nothing, and goes
     on. Its contents then go like any unused ones.
5. It deletes the candidates that are not in use, whose name is 64 hex
   digits, and that were last modified at or before `Tc` minus the
   retention window (`--version-retention-secs`; 0 is allowed and means
   no wait). Before each delete it checks its timer, and stops once
   five minutes have passed; every 100 deletes it reads `current` again
   and stops if it changed, as version collection does. What is left is
   for the next pass.
6. It deletes its marker, on success or failure.

What this keeps, and why:

- **The current deploy and the ones before it.** Version collection
  keeps the current version and the five before it (ADR 0012), and
  every kept version's manifest is read in step 4, so their indexes and
  contents are in use. That covers the index a node served before its
  current one (below), unless six deploys ran inside the retention
  window. Collection of assets runs after version collection: the
  contents only a version deleted in this same pass named are no longer
  in use, and go in the same pass if they are old enough.
- **A deploy in progress.** Either the deploy wrote its marker before
  the collector listed the markers (step 2 of collection), and the
  collector deletes nothing; or it wrote it after, and then the
  collector's own marker, written before that listing, is there when
  the deploy lists `_assets/collecting/` (step 3 of the deploy): the
  deploy waits until that marker is gone or 15 minutes old, and the
  collector stopped deleting at five. The deploy lists the contents
  only after that, so whatever the collector removed, the deploy sees
  missing and uploads. From then until its manifest exists, its marker
  stops every later collector; once its manifest exists, step 4 finds
  it. A deploy that keeps the current assets is covered the same way,
  and also by `current`: its switch is conditional on the `current` it
  read, whose version is kept.
- **A rollback** writes no asset and takes no marker: it points
  `current` at a kept version, whose manifest was in use throughout.
  (Amended on 2026-12-25. `current` names a copy since 0.19, and a late
  DELETE may take the manifest it is made from (ADR 0012) before the
  copy's is written; a collection in between found nobody that named the
  assets. The copy's manifest is written first, and the other one is
  looked for after that: if it is there, some manifest named the assets
  at every moment; if not, the rollback is refused and changes nothing.)
- **Two collectors at once** are harmless: both delete only what no
  manifest names, and a delete of a key already gone succeeds.

What it assumes, said plainly:

- The bucket lists its own writes at once (the read-after-write
  listing `cluster diagnose` checks). A marker a listing does not show
  yet is a marker not seen.
- In a pass that collects assets, ages compare two times of the
  bucket's own clock (`Tc`, `T0` and last-modified times), for versions
  and for assets: the workstation's wall clock is not compared to the
  bucket's. The two deadlines (five minutes, 30 minutes) run on the
  local monotonic clock.
- **The remaining race.** A delete the collector sent before its five
  minutes ended, which the bucket applies more than ten minutes later,
  could remove a content that a deploy, having waited the 15 minutes,
  then found present. Likewise a deploy that stalls for more than 30
  minutes between its last deadline check and the write of its
  manifest could name a content a collector removed in between. Bucket
  requests time out long before either bound, and nothing fences a
  plain delete, so this is bounded, not excluded. Where the bucket and
  the client offer a conditional delete (`If-Match` with the ETag the
  listing of step 3 gave), step 5 uses it; that narrows the race and
  is not relied on.
- **What a lost object costs, and the repair.** A lost **content**:
  nodes answer `503` for that file only and count
  `wasmkeep_asset_fetches_total{outcome="unavailable"}`. A lost
  **index** is worse: a node that already holds it in memory goes on
  serving, but a node that must load the version (a restart, a new
  node, a rollback to it) cannot: its follower fails with `unreadable
  _assets/index/<sha256> (missing)`, and the node is not ready for the
  whole app, actors and front included, as for any version it cannot
  read. Both are repaired by running the same deploy again from the
  same files: an unchanged deploy runs steps 2 to 5 under a marker,
  uploads whatever is missing, the index included, and says
  `unchanged, N repaired`. No flag is needed, and a deploy that
  changes something repairs the objects it shares the same way.
- **A rollback** to a version whose index is missing is refused before
  `current` is touched.
- **Collection can be starved**: it runs at the end of a deploy or a
  rollback, and stops when another deploy's marker is there. `wasmkeep
  assets collect --app <tenant>/<app> --bucket <url>
  [--version-retention-secs SECS]` runs the same pass, versions then
  assets, on its own, for a moment when no deploy runs; a pipeline that
  deploys without pause schedules it.
- A directory a failed deploy left, with a manifest, keeps its assets
  until someone removes it; the step names such directories. Contents a
  failed deploy uploaded before it had a manifest are not in use, and
  go once they are older than the window.
- `app delete` (ADR 0028) removes every key under the app's two
  prefixes but its tombstone, assets and markers included. A backup copies the indexes and contents
  that the versions it keeps name, never a marker.

**Serving.** The hostname picks the app, then the path picks what
answers. With several apps in a process
([ADR 0038](0038-several-apps-per-process.md), section 6), the request's
authority is looked up in the node file's table before anything else:
an unknown host answers `421`, a stopped app's host `503`, and no
request falls into another app's assets. Each app runtime holds its own
index; nothing below looks at the host again, and `Forwarded` and
`X-Forwarded-Host` are never read. With one app and no table, no `Host`
is needed, as today. Inside the app, `App::route` becomes:

1. `/_wasmkeep/...`: the server's, now with `/_wasmkeep/blobs/v1/`
   (section 4).
2. Admission (ADR 0036): an app's ingress limits match asset paths as
   any other, and a refused request answers `429` before any lookup.
3. `/actor/<class>/<name>...`: the actors. No asset is ever served
   under `/actor/`, and the deploy refuses a top-level `actor/`.
4. A request that arrived on the cluster port: `404`, as today.
5. A path whose decoded form (below) is under one of `front-first`:
   the front.
6. **A `GET` or `HEAD` without `Upgrade`** whose path names an asset:
   the asset, answered by the host. No code runs, no front slot is
   taken, and a request body, if one is sent, is not read (one declared
   larger than the node's limit is answered `413` before routing, as
   today).
7. A `GET` or `HEAD` without `Upgrade` that names none: the `not-found`
   rule.
8. Everything else (other methods, `OPTIONS` included, and upgrades per
   ADR 0027): the front, or `404 not found` without one.

So the precedence is: the server's paths, then actors, then
`front-first`, then assets, then the front. A version without an
`assets` line skips steps 5 to 7.

Assets are served on the public port only, never on the cluster port,
never forwarded. A path that fails the decoding below goes straight to
step 8, whatever `not-found` says. A path whose decoded form starts with
`_wasmkeep/` or `actor/` while its raw form does not (`/%5Fwasmkeep/`,
`/%61ctor/`) answers `400`: the reserved prefixes have one spelling. The
front receives the raw path, as today.

**Matching.** The path (the query is ignored) is percent-decoded once
and must then be valid UTF-8 with no control character, no `\`, no empty
segment, no `.` or `..` segment, and no `/` that came from `%2F`;
anything else names no asset. Then, in order: the name itself; for a
path ending in `/`, its `index.html`; for a path not ending in `/` whose
`<path>/index.html` exists and that names no file, a `308` whose
`Location` is the raw path with `/` added (query kept, one leading `/`),
with `Cache-Control: no-cache` (a cached `308` would outlive a version
that drops the `index.html`). Matching is case-sensitive and a lookup in
the index held in memory: no file system is involved, so no request
can reach a file outside the version's table.

**`not-found`**, for an unmatched `GET` or `HEAD`:

- `front` (the default): to the front, or `404 not found` without one.
- `spa`: a **navigation** gets the root `index.html` with `200`;
  anything else goes to the front (or `404`). A navigation is a request
  with `Sec-Fetch-Mode: navigate`, or without that header, one whose
  `Accept` names `text/html` and whose last path segment has no `.`. So a
  missing `app.4f9c2e.js` is never answered with HTML. The deploy
  refuses `spa` without a root `index.html`.
- `404`: the root `404.html` with status `404`, or `404 not found`
  without one. Unmatched paths never reach the front, but through
  `front-first` and other methods.

Every not-found answer the host makes carries `Cache-Control: no-store`,
and so does the front's answer, if it is not a `2xx`, to an unmatched
path under an `immutable` prefix (the host replaces the front's
`Cache-Control` there): during a rollout a node not yet switched does
not have a new file, and a cache must not keep that answer.

**Responses.**

- `HEAD` answers as `GET` does, with the same status and headers
  (`Content-Length` included) and no body.
- `Content-Type` from the index; `X-Content-Type-Options: nosniff`.
- `ETag`: the strong tag `"<first 32 hex digits of the representation's
  digest>"`, so each encoding has its own. `If-None-Match` (a list, `*`,
  weak comparison) answers `304` with the `ETag`, `Cache-Control` and
  `Vary` the `200` would carry. No `Last-Modified`, and
  `If-Modified-Since` is ignored.
- `Cache-Control`: `public, max-age=31536000, immutable` for a name
  under an `immutable` prefix; `public, max-age=0, must-revalidate` for
  every other. The rule is the prefixes the app declares, never a guess
  from the name: a name that only looks fingerprinted is not cached for
  good. The docs give the prefix per build tool.
- `Accept-Encoding`: `br`, then `gzip`, then the plain file, honouring
  `q=0`; `Content-Encoding` as chosen, and `Vary: Accept-Encoding` on
  every response of a file that has a variant.
- `Range`: one range of the plain file (`206`, `Accept-Ranges: bytes`),
  with `If-Range` honoured only for the plain file's ETag. A `206`
  always carries bytes of the plain file and the plain file's `ETag`,
  with no `Content-Encoding`. An `If-Range` that holds anything else
  (the ETag of the `br` or `gzip` variant, a date, another version's
  tag) makes the request an ordinary one: a full `200`, with the
  encoding chosen from `Accept-Encoding` as usual. A request with a
  usable `Range` gets the plain file whatever its `Accept-Encoding`; an
  unsatisfiable one gets `416` with a `Content-Range` giving the
  file's size and no range (RFC 9110, section 14.4).
  Several ranges get the whole file.
- No compression at request time: only the variants the deploy stored.
- Bodies are streamed from the node's cache on disk, never held whole
  in memory. The size limits are the deploy's (25 MiB a file, 512 MiB
  and 20,000 files a version, an 8 MiB index); the node enforces the
  index limit and each content's size from the index when it fetches.
- The `spa` fallback answers with `Cache-Control: no-cache` and
  `Vary: Sec-Fetch-Mode, Accept`, and the host adds that `Vary` to the
  front's answers to unmatched `GET` and `HEAD` requests under `spa`, so
  a cache between the client and the node keeps a navigation's answer
  apart from a script's.
- Nothing else: no header from the request (Host, `X-Forwarded-*`,
  cookies) changes an asset's answer, which is what keeps a shared cache
  from storing one client's variant for another. See the amendment of 2026-12-30 for headers set by the app.

**What the front can override: nothing for a matched asset.** The host
answers it before any code. An app that wants code on a path does not
ship a file there, or lists its prefix in `front-first`, which is part of
the version and so reviewed, deployed and rolled back with it. This is
the point of assets: their answers do not depend on code.

**On the node.** At a version switch the node reads the index (digest
checked against the manifest line) under the same lock as the classes and the
front (ADR 0023), and swaps it with them. Contents are fetched on first
use, one fetch per digest at a time, verified against their digest
before they are served or kept, and kept on disk in
`<data_dir>/assets/<tenant>/<app>/<sha256>` up to `--assets-cache-bytes`
(default 1 GiB, least recently used out first). With several apps the
directory is each app's own, never shared by digest: an index could
name the digest of a file its app never uploaded, and must not be
answered from another app's copy. The byte limit is the process's, one
least-recently-used order across its apps. In the background the node
fetches the rest of the version's contents while they fit. A content
the bucket cannot give is `503` with `Retry-After: 1`. Since every
byte fetched is checked against a digest the manifest chains to, a
corrupt or tampered object, or a partial download, is never served. The
cache on disk is the node's own, checked once when filled and again when
the node starts (a size check, and the digest of any file whose size or
time changed); bytes changed on disk afterwards are the node's disk
failing, outside this check.

**Versions side by side.** Nodes switch a few seconds apart, and a
browser keeps a page for hours: a page from the new version can ask an
old node for a new file, and an open tab can ask for a file a new
version dropped. A node therefore keeps the index it served before its
current one (whatever the switch was: a deploy or a rollback, so after
a rollback from B to A it keeps B's), in memory and in its data
directory so that a restart keeps it; a node that never served another
takes the index of the manifest's `previous`. For a name under an
`immutable` prefix that the current index lacks, it answers from that
one. Only immutable names: the deploy refuses to change their contents
(above). Collection keeps the contents of the versions it keeps (the
current one and the five before it, ADR 0012), which includes the one a
node served before unless six deploys ran within the retention window. A new
file asked of a node not yet switched falls to the `not-found` rule
(never HTML for a script under `spa`), for those few seconds.

**Rollback** re-points `current` at the earlier version, whose index and
contents collection kept: the assets come back with the front and the
classes, with no upload. It first heads the index the target version
names, and is refused if it is missing.

**`wasmkeep dev`** serves `[assets] dir` from disk with the same rules:
the same routing order, matching, `not-found` modes, `front-first`,
types, `ETag`, ranges and `Cache-Control` values, and the deploy's
refusals and skips (no symbolic link is followed, no dotfile served; a
refusal is printed and the name is not served, the session goes on). It
runs `[assets] build` at start and when a path under `[assets] watch`
changes, builds its table from the directory, and rebuilds it when the
directory changes. It differs in four ways: no compressed variant is
made or served (a sibling `X.br` or `X.gz` is still hidden as a
variant, unchecked); the immutable-name check against a previous
version does not apply; there is no previous index; and files are read
from the directory at each request, with the digest for the `ETag`
computed when the table is built. It writes nothing to a bucket.

**Mixed versions.** A node of this release announces the capability
word `assets` on heartbeat line 11, after the words it has today, and
reads manifest formats 1 to 7.

- **The deploy** of a version with an `assets` line is refused, before
  any write, while a live node of the app does not announce `assets`:
  `live nodes of <tenant>/<app> cannot read a version with assets
  (manifest format 7) (<node ids>): upgrade them first`
  (`DeployError::NodesWithoutAssets`, beside `NodesWithoutEnds`). There
  is no `--force`. A rollback to such a version is checked the same
  way. Format 7 also inherits the checks of the formats below it.
- **A node without the word** that meets a format 7 manifest all the
  same (it started after the check) cannot parse it: `Manifest::parse`
  returns nothing, the deploy follower fails with
  `DeployError::Corrupt`, logged as `checking for a new deploy failed`
  with `unreadable <version>/manifest`, and marks the node behind the
  deploy: `/_wasmkeep/ready` answers `503` until it can apply the
  version, and it retries with a growing wait, as for any version it
  cannot read (ADR 0013). It never serves a format 7 version without
  its assets. The same holds for a build of this release from before
  slice A4: until the node serves assets, its loader refuses a manifest
  with an `assets` line the same way, and does not announce the word.
- **An older CLI** cannot read a format 7 manifest: it stops on
  `current`, deploys nothing and collects nothing.
- **Rolling back the release**: deploy a version without assets
  (`--no-assets`, or no `[assets]`), which is written in format 6 or
  below, then downgrade the nodes. The objects under `_assets/` stay
  until a CLI of this release collects them.

**Guests.** No guest reads, lists or writes an asset: there is no host
function for them, `wasmkeep:actor/blobs` reaches only the caller's
own namespace under `state/`, never `apps/<t>/<a>/_assets/`, and no
guest names a bucket key (section 8). A front that needs a built file's
bytes or name carries it in its component; the build order (assets,
front, classes) is for that.

**Security, for assets.**

- **Path traversal.** At deploy, names come from walking `DIR` and are
  refused with a `.` or `..` segment, `\`, a control character or
  invalid UTF-8. At a request, the decoded path is refused the same
  segments, and matching is a lookup in the index: no path of a file
  system is ever built from a request. The cache on disk is named by
  digests only.
- **Symbolic links** are refused at deploy and by `dev`; only `DIR`
  itself may be one, resolved once. Other non-regular files (devices, sockets, pipes)
  are refused the same way. Hard links are regular files and are taken.
- **No directory listing.** A path ending in `/` answers its
  `index.html` or falls to `not-found`; the host never makes a listing.
- **No header of the request picks the app or the file** but the
  authority and the path.
- **Integrity.** Every byte served was checked against a digest that
  chains to the manifest, which chains to the version id.
- Whoever can deploy the app decides its assets, as it decides its
  code; the deploy's credentials are the check (ADR 0008).

**Metrics**: `wasmkeep_asset_requests_total{outcome}` (`ok`,
`not_modified`, `partial`, `redirect`, `spa`, `not_found`, `to_front`,
`unavailable`), `wasmkeep_asset_bytes_total{encoding}`,
`wasmkeep_asset_cache_bytes`, and
`wasmkeep_asset_fetches_total{outcome}` (`ok`, `digest_mismatch`,
`unavailable`), each with `tenant` and `app`.

**Slices (A1–A7 built and accepted, 2026-11-17).** Each is one change with its proof; A1 to A3 deploy and
collect, A4 to A7 serve. Order: A1, A2, A3, A4, A5, then A6 and A7 in
either order. The word `assets` is announced only from A4,
so until then every format 7 deploy to a cluster is refused, and tests
of A2 and A3 work on the bucket alone.

| Slice | What | Where | Proof |
| --- | --- | --- | --- |
| A1 | The scan of `DIR` (refusals, skips, variants, types), the index text and its digest, `[assets]` in the project file and the `--assets*` flags, the plan's listing | new `crates/wasmkeep-cli/src/assets.rs`, `crates/wasmkeep-cli/src/{main,project}.rs` | CLI unit tests: every refusal and skip named above, a symbolic link, a variant that does not decompress to its file, an index that is byte-identical for the same directory walked in another order, an entry of `front-first` without `/` |
| A2 | Format 7 (`assets` line, parse and write, identity), the index parser, the refusal while a node lacks `assets`, the deploy's steps 1 to 7 with the marker, keeping the current assets, `--no-assets` | `crates/wasmkeep-server/src/apps.rs`, new `crates/wasmkeep-server/src/assets.rs`, `crates/wasmkeep-cluster/src/membership.rs` | `apps.rs` unit tests: format 7 round trip, `assets` refused in format 6 and twice, a version without assets keeps its bytes and id, the fixtures that use `wasmkeep-manifest 7` as the unknown format moved to 8, `format_7_needs_assets_and_every_word_below_it`; on an in-memory bucket, a second deploy uploads only the changed content, a marker is there during the deploy and gone after, a deploy waits for a fresh collection marker and not for a stale one, a missing kept content refuses |
| A3 | Collection of assets after version collection, version collection on `Tc`, the repair run of an unchanged deploy and `--assets-verify`, `wasmkeep assets collect`, the rollback's index check | `crates/wasmkeep-server/src/apps/collect.rs`, `crates/wasmkeep-server/src/apps.rs`, `crates/wasmkeep-cli/src/main.rs` | `collect.rs` unit tests on an in-memory bucket: version collection's cutoff taken from the marker's time (a store whose clock is an hour off the test's), a missing index of the current version deletes nothing, one of another version is named and the pass goes on, an unchanged deploy re-uploads a deleted content and a deleted index and says `unchanged, 2 repaired`, a content of another size replaced, a content of the right size and other bytes replaced only with `--assets-verify`, a rollback to a version without its index refused; unused contents and indexes deleted, used ones kept, a version outside the lineage keeps its assets, an unknown manifest format or a missing index deletes nothing, a fresh deploy marker deletes nothing and a stale one is removed, a key that is not 64 hex digits is never deleted, the five-minute stop; **the race**: a store wrapper pauses the collector after its listing of contents, a deploy that reuses an unused old content runs meanwhile and must wait, the collector resumes and deletes, the deploy then uploads the content again, and the deployed version has every content; the same with the deploy first, where the collector deletes nothing |
| A4 | The node reads the index at a version switch, fetches and verifies contents, the cache on disk at its per-app path, the routing order, matching and responses, the metrics with their `tenant` and `app` labels, the word `assets` announced | `crates/wasmkeep-server/src/{assets,http,apps,metrics}.rs`, `crates/wasmkeep-server/src/actor/deploys.rs`, `crates/wasmkeep-cluster/src/membership.rs` | unit tests of matching and of every response header; new `crates/wasmkeep-server/tests/cluster/assets.rs` (registered in `main.rs`): a file, `index.html`, the `308`, `HEAD`, `304`, a range and `416`, `br` and `gzip` choice and `Vary`, escaped reserved prefixes `400`, an asset never under `/actor/`, a `206` with the plain file's `ETag` and an `If-Range` holding a variant's tag answered `200`, a tampered content object refused by digest and `503`, a node restarted after its version's index was deleted not ready until an unchanged deploy repairs it, no asset on the cluster port, a deploy refused while a node lacks the word |
| A5 | `not-found` modes, `front-first`, `immutable` and the cache headers, the previous index and its persistence, rollback | `crates/wasmkeep-server/src/{assets,http}.rs` | `assets.rs`: `front`, `spa` (a navigation, a script, the `Vary`) and `404` with and without `404.html`; a `front-first` prefix reaching the front over a file; the previous version's immutable names served after a deploy and after a restart; `no-store` on not-found answers; rollback serving the old files with no upload |
| A6 | Several apps: the hostname picks the index. Built on ADR 0038's merged hostname table | `crates/wasmkeep-server/src/assets.rs` and the app runtime of ADR 0038 | `crates/wasmkeep-server/tests/cluster/two_apps.rs` (ADR 0038): two apps with the same asset names and other bytes each answer their own by host, an unknown host `421`, an index naming a digest only the other app holds answers `503`; each app's metrics carry its own labels |
| A7 | `wasmkeep dev`, the docs (deploy guide, front page, upgrade notes, the type table), and the end-to-end collection proof. Built after A5 | `crates/wasmkeep-cli/src/dev.rs`, `docs/` | a `dev` test serving a directory, a changed file and a symbolic link; `assets.rs`: seven deploys with retention 0 collect the first version's contents while every kept version still answers each of its files from every node, and **a deploy running during a collection**, both orders as in A3, against the cluster's bucket, after which every node answers every file of the new version |

### 10. `cluster diagnose`

One new group of checks, `blob-links`, run unless `--skip-links`, under
the scratch prefix, signed with the node's credentials for
`--link-endpoint URL` (default as for `serve`):

- `presigned-upload`: an upload link with a size, type and
  `if-none-match: *` lands with exactly those.
- `presigned-upload-conditions`: the same link with another size,
  another type, no `if-none-match`, an unsigned `x-amz-acl`, or over an
  existing key, is refused each time; a link signed for one key does not
  write another (the cases of the node's start proof, section 4).
- `presigned-download`: a download link returns the bytes with the
  signed `Content-Disposition` and `Content-Type`, and a link for one key
  reads no other.
- `presigned-expiry`: a link signed for 2 s is refused after 4 s.
- `cors` (with `--origin URL` only): a preflight `PUT` from that origin
  with `content-type` and `if-none-match` is allowed.

A failure in the first four makes the verdict `warn`, not `FAIL`: the
cluster is still safe, but its nodes will fall back to node links, and
the output says `presigned links: not safe on this bucket; nodes use
node links (--blob-links node)`. `cors` failing is `warn` with the rule
to add. The existing checks and their verdict do not change.

### 11. Compatibility

- **Built components** link unmodified: `blobs` is added to
  `actor-core` and `front-core`, and nothing they import changes.
- **Capability words** beside `take` and `front` (ADR 0023): `blobs` and
  `assets`.
  - A deploy of a class or front that imports `wasmkeep:actor/blobs` is
    refused while a live node of the app lacks `blobs`: such a node
    could not link it, and would stay not ready. This is an import check
    only (`deploy` reads each component's imports, as it does for
    `storage.flush`, ADR 0034, section 15): files add no manifest line
    and no manifest format, and a version with them keeps the format its
    other lines need. A deploy writing
    format 7 is refused while a live node lacks `assets` (section 9,
    "Mixed versions"). Neither has a
    `--force`, as for `front`. A rollback to such a version is checked
    the same way.
  - **Deletes need the word too.** A delete of an actor whose class
    imports `blobs` must write the sweep record and a new incarnation;
    a node without this release would not, and the next actor would
    inherit the old files at incarnation `0`. Such a node cannot link the
    class, so it does not serve it, and ADR 0028 leaves a request to the
    nodes that serve the class; the delete job and idle expiry also
    check, on the node that runs them, that it has the word.
  - **Restores and backups** (amendment of 2026-11-17). Once any
    recorded node of the app announces `blobs`, `actor restore` requires
    the word of every recorded node, offline ones included, exactly as
    it requires `actor-restore` (ADR 0033, section 6): a node without it
    would write the staged database's incarnation, an older one.
    Likewise a node from before this release deletes without a sweep
    record or a new incarnation, so a node is not downgraded below this
    release once an app it serves has had a version importing `blobs`;
    the upgrade guide says so, and nothing can make an older binary
    refuse. A CLI from before this release copies no
    file and no asset into a backup and restores none; the backup guide
    says to back up an app that uses either with a CLI of this release,
    and `backup restore` of this release says when the run it restores
    holds no file manifest although the app's version imports `blobs`.
  - The TypeScript engine (ADR 0018) must import `blobs` only in builds
    that use it, or every TypeScript deploy would wait for the word
    during an upgrade; checked when built.
  - A node and CLI of this release write and read formats 1 to 7. An
    older CLI cannot read a format 7 manifest and stops, as with format
    3 before 0.4.0.
- **Older deploys** are unchanged: a version without assets is served as
  before, and its manifest keeps its bytes and id.
- **Behaviour changes**, for the release notes:
  - a decoded path that spells `/_wasmkeep/` or `/actor/` with escapes
    answers `400`;
  - a `GET` or `HEAD` to a path that names an asset no longer reaches the
    front;
  - `/_wasmkeep/blobs/v1/` answers on the public port;
  - the delete routine writes one more object before the reset, and the
    lowest live node of an app lists `blob-sweeps/` once a minute;
  - nodes run about ten more requests at start on `probe/` (the link
    proof, section 4), once per process.

## Consequences

- An app keeps files without a storage service of its own and without
  credentials in its configuration, and browsers move the bytes to and
  from the bucket directly.
- A site's files are served by every node with no instance, from a
  cache on disk, with correct caching headers, and roll back with the
  app.
- The node's bucket credentials sign links: whoever can make an actor
  issue a link can read or create one file. The actor's code is the
  check.
- Upload CORS and the link endpoint are new operator settings, and a
  bucket that does not enforce signed headers costs node bandwidth
  instead of failing.
- Quotas lag by up to an hour, and the host leaves unreferenced files to
  their owner.
- A deleted actor costs one more write and a sweep of its files; an app
  with many files costs one listing of them an hour.
- Deploys with assets list `_assets/content/` once and upload only new
  contents; collection reads every version directory's manifest and
  index, and skips a pass while a deploy with assets is running.

## Alternatives

- **Why a host interface, not an SDK pattern** (ADR 0015, 0019, 0029 chose
  patterns). A pattern can only keep bytes in actors' databases, which
  is the problem: 1 GB per actor, every byte replicated as history and
  downloaded by each restore. Links need credentials that guests must
  never hold, and only the host can sign with them. The same holds for
  assets: serving without waking code is the host's or nobody's.
- **One app-wide namespace.** Rejected in section 1: no owner, no
  lifecycle, and every class reaching every file.
- **Key spaces without an incarnation**, swept by prefix after a delete.
  A new actor at the address would write into the prefix being swept, or
  inherit a file an old upload link wrote after the sweep.
- **Presigned POST with a policy** (`content-length-range`). It allows a
  size range rather than an exact size, but not every S3-compatible store
  implements POST policies, and `object_store` does not sign them. An
  exact size, known by the app when it asks, works everywhere SigV4
  presigned PUT works, and the start proof checks it.
- **Proxying every transfer through the node.** Simpler, and what node
  links are, but it puts every byte through a node's bandwidth and a
  request slot, against the roadmap's "directly". Kept as the fallback.
- **Assets copied into each version directory**, as classes are. A
  deploy would copy every file server-side each time (thousands of
  requests for an unchanged site), and nothing would dedupe across
  versions. The pool costs one more collection step.
- **The front answering assets** (an SDK helper over files embedded in
  the component). Every request would instantiate the front, and a large
  site would make a large component, loaded on every node at each deploy.
- **Fingerprinting guessed from names** (`app.4f9c2e.js`). A name that
  only looks hashed would be cached for a year; the app knows its build
  tool's output directory.
- **The front able to override a matched asset at run time.** Its answer
  would then depend on code again, for every request, to save a
  `front-first` line.
- **Range requests and compression on the fly.** Precompressing at
  deploy costs nothing per request; compressing per request costs CPU no
  budget charges.

## Not decided here

- A read-only link the front could sign for an actor's file without
  waking it (for `<img>` tags on hot pages), and how the actor would
  allow it.
- Uploads larger than one presigned PUT (5 GiB) and resumable uploads:
  presigned multipart parts.
- Binding a content digest to upload links (`x-amz-checksum-sha256`)
  when the app knows it, and a node-side set of used node-link tokens:
  both would make a link truly single-use.
- Per-actor quotas kept by the host, and a hard app quota.
- Moving a node's local files into a bucket when it joins a cluster.
- Encryption of files by WasmKeep: files are stored as written, like the
  actors' history; the bucket's server-side encryption applies.
- A trusted-proxy setting for the authority that picks the app's assets
  (ADR 0038 leaves it open); until then only `Host` or `:authority`
  counts.
- Relying on a conditional delete (`If-Match` on the delete) to close
  the remaining race of asset collection: section 9 uses one where the
  bucket and the client offer it, but not every store does, and the
  rule does not depend on it.
- The SDKs other than Rust and TypeScript.

## Decisions on the open questions (files, 2026-11-17)

The amendment of 2026-11-17 left ten questions and marked three of its
own rules as proposed. All are settled here, by one test: prefer the
simplest rule under which a deleted actor's files never reach a later
incarnation and no file a live row names is deleted; where safety and
cost pull apart, take safety and state the cost. Of the three proposed
rules, the restore filter is **confirmed** (decision 10), the node
link's host is **changed** (decision 7), and `--recreate` judging by
the tombstone's age, with its skip for apps without files, is
**replaced** by the epoch (decision 1).

1. **An epoch in every file key; no 25-hour wait.** The rule to code
   against:
   - `epoch = hex(sha256(recreated_body || 0x00 || restored_body))[0..16]`,
     an absent marker being empty; computed once per app runtime start,
     after the tombstone and `restoring` checks (section 2);
   - every file key, on a bucket and on disk, is
     `R blobs/<epoch>/<namespace>/<incarnation>/<key>`, and a node-link
     token carries the epoch (section 4);
   - `deploy --recreate` and an in-place `backup restore` wait for no
     link to expire; `app delete` waits for no listing (section 5);
   - the hourly pass removes everything under any other epoch, after
     reading the markers again, under a valid node lease (section 7);
   - `backup restore` writes files under the target's new epoch
     (section 5).

   Why: a wait keeps old keys from being reused only if every operator
   honours it, and 25 hours of refusal is not acceptable for a restore.
   With the epoch, an old link cannot name a key of the new app at all.
   Cost: 17 bytes per key, one listing level per hour, and strays that
   live up to an hour after they land. *Revisit if* a third way to
   replace an app's whole state appears: it must write a marker the
   epoch reads, or reuse one of the two.
2. **Every delete writes a sweep record and draws a new incarnation.**
   The rule to code against: the delete routine does both steps of
   section 5 on every delete carried out by a node that announces
   `blobs`, without looking at the class's imports, at whether the
   actor ever wrote a file, or at the listing. The pass treats a record
   whose prefix is empty like any other (two listings, then the record
   is deleted). Why: a class that imported `blobs`, wrote files and was
   then deployed without the import would otherwise be deleted with no
   record, and a later version with the import would find the files.
   Any rule that reads "does this actor have files" from the deployed
   version, the listing or a flag in the database has a window (a
   dropped import, an outstanding upload link, a flag lost in a batched
   class or absent from a restored database). Cost: about five bucket
   requests per deleted actor (the record written twice, two listings,
   one delete), none per event, paid also by apps that never use files.
   *Revisit if* idle expiry at volume makes this visible: the candidate
   is a `blob_files` host meta value made durable before an actor's
   first file write, with the record written only when it is set, the
   new incarnation still drawn always, and the value carried by `actor
   restore` as the incarnation is.
3. **Files under an incarnation nothing names are not collected within
   an epoch.** Such a file can only be an upload that landed under a
   swept incarnation after the pass at 25 hours, a day past its link's
   expiry (the restore filter writes no such file). The host
   leaves it; it is counted in the stored bytes; the bucket lifecycle
   rule for incomplete and stray uploads is the backstop the docs give.
   Old epochs are collected (decision 1). No rule here can delete a file
   a row names, which a collector reading every actor's database could.
   *Revisit if* the count shows such strays growing.
4. **Large files are spooled, never copied server-side.** `backup
   create` spools a file over 16 MiB to local disk to learn its digest,
   two such files at a time, so a run needs free space for twice
   `--max-blob-bytes` (10 GiB at the ceiling) and says so when it
   starts; smaller files go through memory as history objects do. One
   path for every provider and for archives in another account. *Revisit
   if* runs within one provider dominate and the transfer cost matters.
5. **Only the content type is restored**, with the `cache-control` an
   upload link stores. Anything else an uploader stored with an object
   is dropped: downloads override every header that matters (section 4).
6. **No ETag map.** A restored file has a new `etag` and `modified-ms`;
   the guide says to read them again. An app that needs a stable
   identity for content stores its own digest in the row.
7. **A node link's host comes from configuration only**: `blob-link-base`
   per app, else `https://` and the app's first hostname, else
   `public-advertise` (section 4). Never the request's authority: a
   signed URL must not depend on a header a caller chose, and an alarm
   has no request. *Revisit if* apps need a link host per request.
8. **The judging job leaves idle age alone, and is proven to.** It
   acquires through the path idle expiry uses for a record that names
   nobody, carrying `idle-since` as found, and its fence is not
   activity. B4's proof includes an idle actor with a `pending` record
   that still expires on schedule. If the fence cannot be uploaded
   without moving `idle-since`, the job writes the old value back in
   its release; it never skips the fence. (Without the recorded head
   there is no `idle-since` to carry: from 0.19.3 such an actor is taken only
   if files are under the record's folder, section 5.)
9. **TypeScript gets the buffered calls and links, not streams, in
   `0.6.0`**, and its SDK exposes files as a module of their own, so
   that a component which does not import that module imports no
   `blobs`. B2 proves it by reading the built component's imports. If
   the engine cannot do that, TypeScript files are left out of B2
   rather than making every TypeScript deploy wait for the word.
10. **The restore filter is confirmed.** `backup create` copies files as
    listed and records each actor's `blob_incarnation`; `backup restore`
    writes back only the files under the incarnation each restored
    database names, and none for an actor it restores no database for.
    Writing back everything listed would put a deleted actor's files
    under a prefix nothing names. Sweep records are never restored.

## Tests (to build)

- **`sim/`**: deletes with files among takeovers and late uploads:
  `deleted_actors_files_never_reach_the_next_incarnation`, and an unsafe
  variant without the incarnation that must be caught; the sweep record
  written, the delete failing after it, and the record dropped with no
  file touched. Since the amendment of 2026-11-17 the same case also
  runs with a batched holder (the record between the flush and the
  reset, `swept` only after the acknowledgement), with a restore of one
  actor between a delete and its sweep, and with a judging acquisition
  refused by the recorded-head gate; two more unsafe variants must be
  caught: `swept` written on a captured, unacknowledged reset, and a
  restore that brings back the staged database's incarnation.
- **Cluster** (`tests/cluster/blobs.rs`, plain and TLS): put, get, head,
  list and delete with conditions; a write refused without a hold; an
  actor's files swept after `actor delete`, a download link failing
  after; an upload link used twice, with a wrong size, a wrong type and
  after its expiry; node links on a store without signing, a token of
  another app refused; the hourly count and `quota-exceeded`.
- **Assets** (`tests/cluster/assets.rs`): matching, `index.html`, the
  `308`, every `not-found` mode, `front-first`, `304`, ranges, `br` and
  `gzip` choice and `Vary`, a tampered content object refused by digest,
  the previous version's immutable names served, rollback, and
  collection of unused contents with a concurrent deploy (section 9,
  slices A3 and A7).
- **CLI**: asset names refused and skipped, symbolic links, precompressed
  variants that do not match, format 7 and the capability refusals.
- **Diagnose**: the `blob-links` checks against a local S3 server that
  enforces signed headers, and a fake store that ignores them for the
  `warn` path.

## Plan

| Slice | Size |
| --- | --- |
| This record | S |
| Files: slices B1 to B8 below | L |
| Assets: deploy, index, format 7, collection (section 9, A1 to A3) | M |
| Assets: serving, cache, `not-found`, `dev` (section 9, A4 to A7) | M |
| Sim cases, cluster and CLI tests, adversarial review | M |

**Slices for files (B1 to B8, amendment of 2026-11-17).** Each is one
change with its proof. Order: B1, then B2 and B3 in either order, B4,
B5, then B6 and B7 in either order, B8 last. The word `blobs` and
the deploy's import check arrive together in B5, and no build between
B1 and B5 is released: a node announces the word only once it can end
an actor's files and carry an incarnation through a restore
(section 11). One adversarial review, after B4 and B5 (the slices
that delete objects and touch restore).

| Slice | What | Where | Proof |
| --- | --- | --- | --- |
| B1 | The interface `blobs` in the five WIT copies, `wasi:io/streams` in both core worlds; the host on a bucket and on disk: `head`, `get`, `put`, `delete`, `list`, `open-read`, `open-write` and `finish`; key validation, the limits of section 7, the hold check on writes; the epoch computed at runtime start and in every key (decision 1); namespaces at incarnation `0` | `crates/wasmkeep-wit/wit/actor.wit` and its copies, new `crates/wasmkeep-server/src/blobs/`, `crates/wasmkeep-server/src/actor/host.rs`, `crates/wasmkeep-server/src/front.rs` | unit tests of every key refusal and of the disk index (a crash between rename and commit leaves no visible file); new `crates/wasmkeep-server/tests/cluster/blobs.rs`, plain and TLS: put, get, head, list by prefix and page, delete, each condition, `too-large`, a write refused without a hold, a front and an actor each seeing only their own namespace, two apps in one process with the same class, name and key reading their own bytes; the epoch of two marker bodies is the documented value, and a runtime started after a changed `recreated` or `restored` marker lists none of the files written before it; `crates/wasmkeep-wit/tests/bindings.rs` and `api_reference.rs` |
| B2 | Rust and TypeScript SDKs: the buffered calls, the paged iterator, `open_read` and `open_write` in Rust only; TypeScript files in a module of their own (decision 9); the API reference lists the other SDKs as missing | `crates/wasmkeep-sdk`, `sdks/typescript`, `docs/reference/api.md` | SDK tests against the host of B1; an example actor that stores and lists files, in both languages, run by the cluster test; a TypeScript component that does not use files imports no `blobs` (its imports read back) |
| B3 | Links: `link-download` and `link-upload`, presigned with a signer-only client, node links with their token (the epoch in it), MAC key and host from `blob-link-base` (decision 7); the start proof, once per process; `--blob-links`, `--blob-link-endpoint`; the `blob-links` checks of `cluster diagnose` (section 10) | `crates/wasmkeep-server/src/blobs/`, `crates/wasmkeep-server/src/http.rs`, `crates/wasmkeep-server/src/supervisor.rs`, `crates/wasmkeep-cluster/src/bucket_check.rs`, `crates/wasmkeep-cli/src/diagnose.rs` | the five cases of the proof against a local S3 server that enforces signed headers, and a store wrapper that ignores each condition in turn: the node falls back to node links and says so; `blobs.rs`: an upload link used twice, with another size, another type and after its expiry, a download link with each disposition, `inline` refused for `text/html`, node links end to end, a token of another epoch refused, a link's host unchanged by the request's `Host`, a token of another app refused in another process and under another hostname of the same process (`two_apps.rs`), the response headers of section 8 |
| B4 | `blob_incarnation` in the reset's host meta, read once per hold; the sweep record before the reset and `swept` after its acknowledgement, strict and batched; the sweep pass and its judging job behind `ensure_owner_with`; idle expiry and the operator delete through the same routine; the record and a new incarnation on every delete whatever the class imports (decision 2); `app delete`'s two listings, resumed by operation id and never waited for; `--recreate` without a wait; the hourly removal of old epochs (decision 1) | `crates/wasmkeep-server/src/actor/{collection,state,deletes,expiry}.rs`, new `crates/wasmkeep-server/src/blobs/sweep.rs`, `crates/wasmkeep-server/src/apps/delete.rs`, `crates/wasmkeep-server/src/apps.rs`, `sim/` | the simulation case `deleted_actors_files_never_reach_the_next_incarnation` with its batched, takeover and late-upload schedules, and its unsafe variants caught (no incarnation; `swept` on an unacknowledged reset); `blobs.rs`: files gone and a download link failing after `actor delete`, `delete-self`, `delete-self-durable` and idle expiry, a new actor at the address listing nothing, a delete whose reset fails leaving a `pending` record that the pass drops with every file kept, the same in a batched class with the flush failing (no record at all); `recorded_head.rs`: a judging acquisition refused by the gate leaves the record `pending`; a class deployed with `blobs`, then without, then deleted, then deployed with it again lists nothing; an idle actor with a `pending` record still expires on schedule (decision 8); `app_delete.rs`: the listings resumed with `--resume`, `--recreate` accepted at once, an upload through a link of the old app landing after it invisible to the new app and removed by the next hourly pass, and a runtime whose markers changed removing nothing |
| B5 | `actor restore` carries the current `blob_incarnation` into the replacement; refused on a node without `blobs` when the class imports it; then the word `blobs` and the deploy's import check | `crates/wasmkeep-server/src/actor/restores.rs`, `crates/wasmkeep-server/src/apps.rs`, `crates/wasmkeep-cluster/src/membership.rs` | `crates/wasmkeep-server/tests/cluster/restore.rs`: a restore to a point before a delete keeps the incarnation the delete drew, lists none of the old files and keeps the new ones; a restore within one incarnation keeps every current file; a restore from a backup run does the same; a `pending` sweep record judged after a restore gives the same answer as before it; the simulation's unsafe variant (the staged incarnation restored) caught; a deploy importing `blobs` refused while a live node lacks the word |
| B6 | `backup create` copies `blobs/` as listed and the indexes and contents of kept versions, with each actor's incarnation in the manifest; incremental carry-over; `backup verify` and `backup prune` cover them; `backup restore` writes files of the named incarnations under the target's new epoch, and the assets back, in place too; large files spooled (decision 4) | `crates/wasmkeep-cli/src/backup.rs`, `crates/wasmkeep-cli/src/backup/{restore,prune}.rs` | `crates/wasmkeep-cli/src/backup/tests.rs` on in-memory buckets: a run with files and assets restored into an empty prefix serves the same bytes, types and asset names; a file changed after its actor was copied comes back newer than its row, and the run says nothing is wrong; files of an incarnation the restored database does not name are not written; an upload through a link issued before an in-place restore is invisible after it; a 20 MiB file goes through the spool with the right digest; no `blob-sweeps/`, `blob-usage` or asset marker in a run or a restored root; a second run reads no unchanged file; `prune` keeps a file a kept run names and deletes one none does; `verify` fails on a missing file object; the backup drill extended with one file and one asset |
| B7 | The hourly count and `R blob-usage`, `max-app-blob-bytes` as a flag and a node-file field, `quota-exceeded`, the metrics of section 7 with their labels | `crates/wasmkeep-server/src/blobs/`, `crates/wasmkeep-server/src/metrics.rs`, `crates/wasmkeep-cli/src/node_file.rs` | unit tests of the count on a bucket and on disk; `blobs.rs`: writes and upload links refused over the limit and accepted again after a delete and a count; `two_apps.rs`: each app's series carry its own labels and one app over its limit does not refuse the other; `node_file_tests.rs`: the field, and an unknown one refused |
| B8 | The guides | new `docs/files.md`, `docs/deploy/backup-and-restore.md`, `docs/actor-data-access.md`, `docs/reference/node-file.md`, `docs/monitoring.md`, `docs/deploy/upgrading-to-0.6.md`, `docs/deploy/buckets.md` | each statement this record says "the docs say": flush after recording an upload and the order for a delete; a file may be newer than its rows after `backup restore`; `actor restore` restores rows, not files; CORS and the link endpoint per provider; the lifecycle rules for strays and incomplete multipart uploads; idle expiry ignores downloads; the quota's lag. The guide's examples are the SDK examples of B2, run by their tests |

## Amendment of 2026-12-24: a late copy of a write

A file is overwritten and deleted in place, under its own key. A request that got no answer may
still reach the bucket, after a later one for the same file was acknowledged, and the bucket takes
what comes last.

### What could happen

Forced with a relay before the bucket that takes one request, gives no answer and hands it on
later, on 0.18.4's code:

| First request, held back | Then, acknowledged | A read afterwards |
| --- | --- | --- |
| PUT "one" | PUT "two" | "one" |
| PUT "one", its event cut after 30 s | PUT "two" | "one" |
| DELETE | PUT "three" | no file |
| PUT "one" of a new file | DELETE | "one" |

- **Who sends again.** The bucket client gives up on a request after 30 s. It sends a PUT that
  overwrites again after a timeout, a lost connection, a 5xx, 408 or 429, up to ten times within
  three minutes; a DELETE after a lost connection or such an answer; the completion of a multipart
  upload like a PUT. An event is cut after 30 s itself, so more often nobody sends it again: the
  app sees a failed event, and writes the file in its next one.
- **How long the first one may still land.** For as long as something on the way has it: the
  machine's own network stack, which goes on sending what a closed connection had taken, or a
  proxy in front of the bucket. Everything else here counts with 40 s (`LATE_REQUEST_MS`). A
  bucket that orders writes by when it received them is exposed all the same: it received this
  one last.
- **Nobody notices.** The host keeps no record of files: `get` serves the older content with its
  own, valid `etag`. An app notices only if it kept the `etag` of its last write and compares. A
  backup copies what is there, with the digest of that, so `backup verify` finds nothing, and a
  restore brings the older content back.
- **Upload links** are create-only (section 4), so a late one is refused while its file is there;
  after a delete it can come back, which section 6 says. Downloads write nothing.

### Decision: a write says what it replaces

A write with the condition `any` becomes a request over a known version: `If-Match` with the
`etag` the file has, or `If-None-Match: *` if there is none. If the bucket refuses it, the file is
looked at again and the write sent over what is there then, up to eight times. Without an answer
it is sent again the same way, three times. **So a copy of it that lands late meets another version
than the one it names, and is refused.** Every bucket that files can be in honours both conditions:
the files' store is the cluster's own, also on a single node, and a node proves both on it before it
writes anything (`check_bucket`, with leases resting on them). A request that the bucket refused
for good, as with a 400, is not sent again.

The `etag` is remembered from this process's last write of the file, and is only a hint: the
bucket judges. A small file (256 KiB) that is not known is first taken to be new.

| | Requests before | Now |
| --- | --- | --- |
| A new file up to 256 KiB, or one this process wrote last | 1 | 1 |
| A small file somebody else wrote last | 1 | 3, one of them refused, one a `HEAD` |
| A larger file, not known | 1 | 2 |

No format changes, and nodes of 0.18 beside it are as they were: what they write in place can still
undo a write.

### What it does not close

*(The second and third point: see the amendment of 2026-12-26.)*

- **Back to the same content.** An `etag` names content, not a write. If the file is again exactly
  what the late write was to replace, it is taken.
- **A DELETE** takes no condition in the bucket client, and not in every bucket: a late one removes
  a file written since. And a late write that found no file is taken after a delete.
- **Files over 16 MiB** are completed without a condition. Their window is smaller: an upload that
  was aborted or completed cannot be completed again.

- **A store without ETags.** Nothing can be named, and the write goes without the condition. The
  check at a node's start needs them, so no cluster has such a store.

### A former owner

The loop above looks again and writes over what it finds, so by itself it closed nothing between two
*nodes*: a node that was paused in it, its lease gone, found the next owner's file by its `etag` and
wrote over it, after that one was acknowledged. The hold was looked at before the call and after it.

Every request of a write now runs under the lease, as those of an actor's history do (`Gate::send`,
`LeaseView::while_valid`), and the hold is asked **between the look at the file and the write over
it**. That order is what makes it sound: another node writes only once it has the actor, which it gets
after this one's lease ended or its hold was released. So if the hold is valid after the answer to
the look, the version found there is not another owner's. At the end of the lease a write is given up
as `unavailable`, a multipart upload is not completed, and neither is sent again. So is a DELETE,
which has nothing else to protect the next owner's file: the client repeats it as it does a write.

- **No generation in the object's metadata.** It would say whose version was found, which the order
  above says already, and it could not refuse anything: the bucket compares `etag`s, not metadata, so
  the node would still decide, on the same clock. Its one gain would be against a node whose clock runs
  slow by more than the leases allow, which nothing else here survives either.
- **The front** has no hold: two nodes may write one of its files at once, and the last one counts.

**A repeat that is refused.** A write with the caller's own condition is one request, which the bucket
client sends again by itself after an error for an answer (5xx, 408, 429). If the first one had landed,
the repeat is refused, and the caller was told `conflict` for its own file. The client's attempts are
now watched per request (`settle::Doubt`): refused after such an answer, the write is `unavailable`,
which is what is known. It is not compared with what is there: the same bytes may be of an earlier
event, for which `conflict` is right.

### Proposed, not for 0.19: a name for every write

All three go away if no name is ever written twice. Sketch, for a format of its own:

- Each write creates an object under a random name (`If-None-Match: *`), and the file's key holds a
  small **pointer**: the name, size, type and a random token, so that its `etag` never repeats. The
  pointer changes only by `If-Match`, and a delete is a pointer that says "none".
- **Costs:** a read is two requests, or one with the pointer remembered; a write two; a listing reads
  the pointers it lists. Objects that no pointer names are swept after an age, as those of deleted
  actors are.
- **Touches:** links (they name the object), backups and restores (both layers), the quota's count,
  `cluster diagnose`. Nodes of a version before cannot read it, so it takes a capability word and
  the app's upgrade floor.

An app can have the same today by never writing a key twice, and [the guide](../build/files.md) says how.

## Amendment of 2026-12-26: a delete and a large write whose event was cut

The amendment above left two requests that name no version: the DELETE, and the completion of a
multipart upload. An event is cut (a time limit, a move, a stop) with one of them on its way, the next
event writes the file and that is acknowledged, and then the first one lands: the newer file is gone.

### What buckets allow

| | `If-Match` on DELETE | On the completion |
| --- | --- | --- |
| AWS S3 (its documentation) | yes | `If-Match`, `If-None-Match` |
| OVHcloud Object Storage (its documentation; tried on 2026-12-25) | yes | both |
| Cloudflare R2 (its documentation) | not mentioned | both; a refusal ends the upload |
| moto 5.2.5, for tests (tried) | yes | `If-None-Match` only |

- The bulk request, `DeleteObjects`, takes the condition in its body. OVHcloud answers that with 501,
  so a file is deleted by a single `DELETE`, by a client of its own. The sweep of deleted actors keeps
  the bulk request: nobody writes those keys again.
- The bucket client offers neither condition. The layer that sees each of its attempts adds the header
  (`settle::Asked`), after the request was signed: Signature Version 4 requires the host and the
  `x-amz-*` headers only.
- **It is not enough.** An `ETag` names content, and an event that is cut and runs again often writes the
  same content again. A late DELETE of the first is a DELETE of the second.

### Decision

1. **The two requests say which version they are for,** the one this process wrote last or the one that
   a `HEAD` finds, where the bucket was seen to honour it.
2. **They run in a task that holds the file, for the node's files and not for the event.** Whoever writes
   or deletes the file next on that node waits until the task has ended, five seconds at most, and is
   `unavailable` after that.
3. **A task whose event was cut never looks again.** If its request is refused, something newer is there,
   and to delete that would be the fault itself. Only an event that still waits looks at the file again,
   for a delete. A large write is told `unavailable`: to send it again is to send all its parts. The client's own repeats are held back as well: each attempt asks first
   whether the event still waits and the actor is still held. An upload that was not completed is
   aborted, which also stops a completion on its way.
4. **One such request has 60 s in all.** One of a cut event is not repeated and ends with the client's
   timeout, 30 s. After that the file is free again, and the request counts as unanswered
   (`wasmkeep_blob_unanswered_total`). To hold the file longer would refuse its writes after each timeout.
5. **A node asks the bucket at its start,** after the check of the conditional writes: a DELETE and a
   completion for another version must be refused. It is asked once for each process, by eight small
   requests on one object of the node's. A bucket that does not honour one of them is logged, `cluster diagnose` warns, and the node
   sends that request without the condition. Nobody waits
   more than five seconds for the answer. Without one the requests go without a condition, until it comes;
   the bucket is asked again a minute later. The check is a task of its own, so a wait that is given up leaves
   nothing half done.

### What stays

- After a move: a late DELETE takes a file that was written again with the same content, and on a bucket
  that ignores the condition any later file. A mark in the actor's database would tell the next holder;
  it would have to be in the bucket before the request leaves, so each delete would cost a durable commit,
  and a takeover up to 40 s of refused writes.
- The hold on the file is the process's. A restart or a lapse of the lease loses it, a link that
  another node serves does not see it, and the front's files have no owner.
- A late write that found no file is taken after a delete, as before.
- Parts of an upload that was cut while they were sent stay until the bucket's own rule removes them.

### Costs

An ordinary write: none. A delete: a `HEAD` if this process did not write the file last. A file over 16 MiB:
a `HEAD` beside at least five requests. No format changes, and nodes without this can run beside it.

## Amendment of 2026-12-30. Rules for a site of files

A site can set a security policy and move a page without a front.
Generators that write `about.html` need a reload of `/about` to work.
Keep these rules in the assets index so every node gets them with the
files and a rollback restores them together.

For GET and HEAD, after `front-first` and before files, try an exact
redirect and then the longest prefix. Only a checked, encoded path
suffix can vary. The target fixes the origin. Keep the query unless the
target supplies one. Refuse duplicate sources, redirects to themselves
and redirects that hide files. After the file and directory checks,
try adding `.html` to a path without a trailing slash, before `not-found`.
Apply headers in order by requested prefix to file responses, including
304, 206 and fallback pages. The last value wins. A fallback page keeps
the server's caching, or a cache would hide the file added later. The server keeps
control of framing, validators and its own fields.

`wasmkeep-assets 3` adds a required `html-extension` line, ordered header
assignments and redirects sorted by source. It keeps `protected` names.
The gate is the 0.30 floor with no new word. An older reader refuses
the unknown index and cannot serve that version. Forms 1 and 2 keep
their bytes and lookup rules. Below the floor a deploy with any of the
three settings is refused. Without them it writes the old form. Once
the gate opens, deploying files enables the HTML lookup by default.
