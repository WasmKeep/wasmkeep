# Export, query or restore one actor

Read one actor's database straight from the bucket, or put it back as it was
earlier. Nothing stops, and other actors are not touched.

## Export the database

```bash
wasmkeep actor export acme/shop cart/u-1842 --bucket s3://my-bucket/prefix -o cart.db
```

The file is a normal SQLite database. Open it with any SQLite tool. An existing
file is never replaced.

**It holds the actor's data in the clear.** Only your account can read it
(`0600`). Protect the machine as you protect a node. It also has internal
`_wasmkeep_*` tables, whose layout can change between releases.

To export an earlier moment, add one of these:

| Option | Moment |
| --- | --- |
| `--at -15m` | 15 minutes ago. Also `s`, `h` and `d` |
| `--at 2026-12-24T11:30:00Z` | A time, with its zone |
| `--txid 4123` | A transaction, by its number in `actor history` |

```bash
wasmkeep actor history acme/shop cart/u-1842 --bucket s3://my-bucket/prefix
```

`history` lists what the bucket still has. Add `--deep` to rebuild the database
and check it, and `--json` for scripts. The bucket keeps one hour by default
(`--history-retention-secs`). For an actor that has stopped writing, it keeps
only the last state after that. A delete also erases the earlier history, but
some can be [left](delete-a-persons-data.md). For anything older, use a
[backup](backup-and-restore.md).

## Query with SQL

```bash
wasmkeep actor sql acme/shop cart/u-1842 'SELECT sku, qty FROM items ORDER BY sku' \
  --bucket s3://my-bucket/prefix --format json
```

It runs one read-only statement on a temporary export. `--at` and `--txid` work
here too. Internal tables, schema tables, PRAGMAs and ATTACH are refused. This
is for convenience, and **is not a security boundary**.

| Format | |
| --- | --- |
| `table` | The default on a terminal. Cells are cut at 80 characters |
| `csv` | The default elsewhere. With a header row |
| `tsv` | With a header row. Tabs and newlines are escaped |
| `json`, `jsonl` | An array of objects, or one object per line. Integers beyond 2^53 are strings |

A BLOB is base64 in JSON, and `X'hex'` elsewhere. NULL is `null` in JSON, and
empty elsewhere. Two columns of the same name get `_2`, `_3`. Messages go to
stderr.

**Limits:** 10,000 rows, 16 MiB of results, 1 MiB for a value or the statement,
256 columns, 5 seconds. Over a limit the command fails, and cuts nothing.

## Is the export up to date?

It has what is in the bucket when the command reads it: every durable write
confirmed before that. It can lack a plain write that the node has not uploaded
yet, or a `peer-held` one that only a second node has ([what saved
means](../build/what-saved-means.md)). It can also have a last write that was not
confirmed to anybody.

The command says how sure it is, on stderr. If the app [goes by its ownership
records](../protocols/hand-over.md#which-history-is-the-actors), the actor is
*certified*, or [*provisional*](backup-and-restore.md#provisional-actors), and
it says why. Otherwise it warns when the owner has moved on since.

For a script that must not go on in doubt, add `--require-owner-match`. It then
exits 3, and writes nothing. Other errors exit 1, and wrong arguments exit 2.
The error can name a
[witness](cluster-operations.md#an-actor-that-waits-for-its-witness): it may
have writes that the bucket lacks.

A database that is empty after a delete is reported as deleted, or **probably
deleted**.

## Rights, space and limits

**Bucket.** The commands use the `AWS_*` environment, and write nothing. They
need:

- LIST and GET on `state/TENANT/APP/actors/`;
- LIST and GET on `formats/TENANT/APP/state-keys/`, which says if the app is
  encrypted. Without it, the command warns, and accepts a plain object even if
  the app takes only encrypted ones;
- optionally GET on `state/TENANT/APP/owners/`, for the check of the owner.

**Disk.** The temporary copy is **in the clear**, even for an encrypted app.
`export` puts it beside the output, `sql` in the system's temporary directory.
`--tmpdir DIR` chooses another place: use a private or encrypted one. It needs
space for the database, twice if the output is on another disk. After `kill -9`
or a power cut, delete what is left by hand.

**Size.** `--max-bytes` is 2 GiB by default. If `--at` runs out of time, use
`--txid`, which reads less.

**Checks.** Every export is checked with checksums and SQLite's
`integrity_check`. Broken foreign keys are reported, and do not stop it.

## An encrypted app

Give the app's [secrets key](../deploy/encrypting-an-app.md), the file of
`serve --secrets-key`. While you change the key, give both files.

```bash
wasmkeep actor export acme/shop cart/u-1842 --bucket s3://my-bucket/prefix \
  --secrets-key secrets.key -o cart.db
```

`actor sql`, `actor history --deep`, [`inspect`](inspector.md) and
[`feed`](change-feed.md) take it too.

| It says | Why |
| --- | --- |
| It needs a key, with an ID | No key, or another one. Nothing was written |
| Corrupt history, with an object's name | The object was changed, or is plain in an app that takes only encrypted data |
| The whole app is refused | Its data keys are gone or damaged in `formats/TENANT/APP/state-keys/`, or your account cannot read them |
| Nothing says that the app is encrypted | It is read as a plain one |

## Restore one actor while its cluster runs

**This replaces what the actor has now.** Take an export first if you may need
it.

```bash
# From the live history:
wasmkeep actor restore cart/u-1842 --app acme/shop --bucket s3://live/prod --at -15m
# From a backup:
wasmkeep actor restore cart/u-1842 --app acme/shop --bucket s3://live/prod \
  --from s3://archive/prod --from-env archive.env --run RUN_ID
```

`--txid` works in place of `--at`. The archive's account needs LIST, GET and
PUT. Leave out `--from-env` if one account serves both
([more](backup-and-restore.md#an-archive-in-another-account-region-or-endpoint)).
For an encrypted app, add `--secrets-key`, and `--from-secrets-key` if the
backup has another key. An actor of an encrypted backup is refused for an app
that is not encrypted.

**It worked** when it says:

```
Restored to txid 4123 of generation 7, now 9:4181
The actor answers again in about 31 seconds: until then it answers 503 with Retry-After, ...
```

It waits 120 seconds for that by default (`--wait`, at most 3000; `--no-wait`
for none). The request itself stays valid for 50 minutes. If you were
disconnected, use [`--resume ID`](cluster-operations.md#resuming-an-interrupted-delete-or-restore) with the operation ID that it
printed. Add only the app, the actor and the bucket. **A request that is gone is
no proof: only `done` or `Restored` is.**

To protect a newer write, add `--if-head GEN:TXID`. The restore then refuses if
the actor has changed since. **Look at the actor before you ask again** with the
position that it names: that replaces the newer write. After a node was lost, the
position can change although nothing was written.

### Before you start

- Every node of the app must run the same version. Just after an upgrade or a
  node start, the restore waits up to about 45 seconds first.
- **Is the actor part of a sharded map?** [Hold the map
  first](backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
- A provisional history is refused: see [provisional
  actors](backup-and-restore.md#provisional-actors).
- With `writes = "peer-held"`, a restore with `--at` is refused if a write is
  still on its way to the bucket. Ask again.

### What it does not undo

- **[Files](../build/files.md) stay as they are now.** A restored row can name a
  file that was deleted since: check it with `head`. The files of an earlier
  moment come only from a [backup of the whole
  app](backup-and-restore.md#files-and-assets), restored elsewhere.
  After a restore to before a delete, the rows are back but the old files are
  not.
- **What the actor did outside**, such as an email or an HTTP request. A
  restored alarm can fire again.
- **Requests on their way.** A client's request sent before the restore can
  arrive after it, and runs on the restored rows. If that matters, stop the
  traffic first, for longer than your clients wait.
- **Numbers that you gave out.** A counter in your own tables goes back too, and
  gives the same numbers again. Use random IDs, or compare the
  [incarnation](../build/concepts.md#incarnations). The SDK's own key-value
  store, queues, rooms and trees handle this.

The restore is a new write. To undo it, restore again: from the history while
the bucket has it, or from a backup. To bring back a deleted actor you mostly
need a backup. If the command says `no such actor`, send the actor a request that
writes something first. If the app itself is deleted or restored meanwhile, the
request is refused.

If the cluster keeps less than 3003 seconds of history, a restore over a deleted
actor can be refused.

### While a restored actor waits

The actor does not run for **about 31 seconds** after its restore. By then, no
call that it sent before the restore can still arrive.

- **Requests, calls and WebSocket upgrades** get `503`,
  `actor restored; it waits before it runs again; retry`, with the seconds left
  in `Retry-After`. The first ones can have another text and `Retry-After: 1`.
- **Open WebSockets** close with code 1012, `actor restored`. A browser sees
  only a failed connection when it tries again: let the page retry for a minute
  at least, with growing pauses.
- **Alarms** wait, then fire.
- If the node stops or the actor moves meanwhile, the wait starts again.

`wasmkeep_restored_actors_waiting` counts these actors.
`wasmkeep_admission_unavailable_total{cause="restored"}` counts what they
refused.

[ADR 0033](../adr/0033-data-access-export-and-online-backup.md) has the design.
