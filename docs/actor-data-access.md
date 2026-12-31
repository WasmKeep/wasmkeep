# Exporting and querying an actor

`wasmkeep actor export` and `wasmkeep actor sql` read one actor's history
straight from the bucket. They acquire no hold, contact no node, write no
bucket objects and run no guest code. Nodes can continue serving the actor.

```bash
wasmkeep actor export acme/shop cart/u-1842 --bucket s3://my-bucket/prefix -o cart.db
wasmkeep actor export acme/shop cart/u-1842 --bucket s3://my-bucket/prefix --at -15m -o earlier.db
wasmkeep actor export acme/shop cart/u-1842 --bucket s3://my-bucket/prefix --txid 4123 -o tx4123.db
wasmkeep actor sql acme/shop cart/u-1842 'SELECT sku, qty FROM items ORDER BY sku' \
  --bucket s3://my-bucket/prefix --format json
```

Bucket endpoint, region and credentials use the same `AWS_*` environment
variables as other bucket commands. Grant LIST/GET on the app's
`state/TENANT/APP/actors/` prefix and on
`formats/TENANT/APP/state-keys/`. GET on its `owners/` prefix is optional
and supplies the ownership-generation hint. Credentials are never printed.
The output file contains plaintext application data and internal
`_wasmkeep_*` tables, whose layout may change between releases. Protect it
like the bucket. On Unix it is created with permissions `0600`.

## An app that is encrypted in the bucket

These commands read an app whose state you [encrypted](deploy/encrypting-an-app.md)
too. Give the app's secrets key, the file `serve --secrets-key` takes: `0600`, owned by
the user who runs the command, and given twice during a key change.

```bash
wasmkeep actor export acme/shop cart/u-1842 --bucket s3://my-bucket/prefix \
  --secrets-key secrets.key -o cart.db
```

`actor export`, `actor sql`, `actor history --deep`,
[`wasmkeep inspect`](inspector.md) and [`wasmkeep feed`](change-feed.md) take
it, and answer in the same way:

- **Without the key, or with another**, the command exits 1 before it writes
  any file, and names the id of the secrets key it needs.
- **An altered encrypted object** is reported as corrupt history, with its name. It is
  not read again, and never reported as missing.
- **A sealed object in an app that nothing says is encrypted** refuses the
  whole app: its data keys, or the object that says how it stands, are gone
  from `formats/TENANT/APP/state-keys/`. The same goes for a `current` there
  that is altered, or older than the object.
- **A plain object** is read until the app's conversion is finished, and is
  corrupt history after it.

If `--secrets-key` is given and nothing says that the app is encrypted, the
command reads it as an app that is not, and says so on stderr.

**The credentials** need both GET and LIST on `formats/TENANT/APP/state-keys/`,
which says whether the app is encrypted. S3 answers 403, not 404, for an
object that is not there when the credentials may not list the bucket, so with
GET alone every app that is not encrypted looks like one that may not be
read. Without the permission:

- an app that is not encrypted is read as before, with a warning on stderr that
  this was not checked. A plain object is then accepted even in an app whose
  conversion is finished;
- a sealed object refuses the app, naming both causes: no key, and no
  permission;
- with `--secrets-key` it is an error, before any file is written.

Only a refusal for want of permission (403) is taken so: any other failure to
read there is an error.

What these commands write is **in the clear**, whatever the bucket holds: the
export (`0600`), the scratch copies (in directories that are `0700`), and
[the feed's files](change-feed.md#an-app-that-is-encrypted-in-the-bucket).
Protect that machine as you protect a node.

## Which state is read

The head export contains every **acknowledged durable write** from before
its listing, subject to subsequent application updates or deletes. Ordinary
write responses are not durability acknowledgements. The exported state is
one complete segment boundary; it is not a locked, linearizable snapshot.
A segment may contain several events under batching.

The export has only what is in the bucket. A commit that a node still holds
(a plain write of any class, and for a moment every write of a class with
[gated](what-saved-means.md#opt-in-to-gated-writes) writes) is not yet in the
bucket, and not in the export.

The newest segment may also contain **unacknowledged writes**. A late upload
can be overtaken by later history. The commands report the selected
generation/txid, LTX capture time, listed head, and ownership-generation
hint. A different or unavailable owner generation prints a warning; a
matching generation still does not prove acknowledgement. Add
`--require-owner-match` to either command to refuse a mismatched or unavailable
owner generation with exit code **3**, before publishing an export or emitting
SQL results. The error says what does not match; one reason is a record that names
a [witness](cluster-operations.md#an-actor-that-waits-for-its-witness), which may
have writes the bucket lacks. Other runtime failures exit 1; argument errors exit 2. This checks
the listed head even for historical selections; it does not prove durability.
Every acquisition raises the owner generation, so an actor last woken without
writing, or compacted by an idle pass (below), reads a generation past its
head. In an app with the recorded-head format (ADR 0035), a released record one
generation past the head whose recorded head is exactly the head still matches;
in version 1 such an actor is refused with `--require-owner-match` until it
next writes.

**An app that [goes by its ownership records](protocols/hand-over.md#which-history-is-the-actors)**
needs none of these guesses. The commands read the record before and after the listing, take the history that
the app itself would restore, and say how certain it is. *Certified*: the record says that the
history ends there. *Provisional*: nothing says so yet, and why
([when that is](deploy/backup-and-restore.md#how-certain-a-backed-up-actor-is)). Uploads of earlier
holds that no later one built on are left out, and counted. `--require-owner-match` then
refuses what is provisional. `actor history`, `actor sql` and `inspect` say the same (in JSON:
`standing`, `left_out`, `provisional_because`), and the change feed reads a provisional actor again at its next poll.

`--at` takes an RFC3339 timestamp with timezone or a relative duration such
as `-15m`, `-2h`, `-1d` (also seconds). Relative durations use the operator's
clock. Absolute and relative times select the longest retained prefix of
the **current ancestry** whose LTX capture stamps are all at or before that
time. A clock moving backwards never allows skipping an earlier segment.
Periodic snapshots are dated by their matching segment, not by the snapshot
creation time or the bucket's upload time. The first upload is a snapshot
at txid 1 with no segment; its own stamp dates that initial position.
A retained snapshot without its matching segment (except txid 1) cannot date
that position: `--at` skips it and considers the following dated segments.
If timestamp selection exceeds its read deadline, use `--txid` to avoid the
capture-time scan. `--txid` selects an exact boundary on that same ancestry. The flags conflict.

A point older than retained history is refused with the available txid range.
Collection limits how far back you can read; a delete erases prior history.
An actor that stopped writing no longer keeps more than that: one retention
window after its last write and hibernation, the node that hibernated it
compacts its history to the snapshot at its head and the segment there
([ADR 0042](adr/0042-compacting-an-idle-actors-history.md), see "History in
the bucket" in [the cluster guide](cluster.md)). Points within the last
window stay readable; older ones of an idle actor go, as they do for an
actor that keeps writing.
Exporting a deleted head gives an empty application database, with host
metadata. Older writers do not label deletes, so an empty database is
reported as **probably deleted**. A reset followed by new writes contains
only that new incarnation's application state. Erased points require a backup.

## Verification and files

Every replay verifies LTX trailers, the pre/post-apply checksum chain and
an independent checksum of the final raw file. SQLite's `integrity_check`
must pass; foreign-key violation counts are reported without failing the
export. The private copy is then converted to `journal_mode=DELETE`, fsynced
and published without replacing an existing file. It needs no WAL sidecar.
The reported checksum describes the **raw replay**, before journal conversion.
Scratch files are removed on errors, Ctrl-C and SIGTERM (exit 1). SIGKILL,
process crashes or power loss can leave scratch files for manual removal.
Existing destinations are always refused. Publication normally uses a hard
link; filesystems that reject links use exclusive create, copy and fsync with
Unix mode `0600`. This fallback exposes an incomplete destination during the
copy; ordinary copy errors remove it, but a crash can leave a partial file.

Both commands accept `--tmpdir DIR` for scratch placement. Export defaults to
the output parent; SQL defaults to the system temporary directory. Scratch
copies are **plaintext**, including internal tables, even if the bucket is
encrypted. Use a trusted directory or encrypted filesystem. Budget for the
largest replayed database plus SQLite journal/sidecar space; copying across
filesystems or using the fallback also needs a full database at the destination
(and two copies on a shared filesystem). Free-space checks use decoded LTX
sizes before applying batches and the final size before fallback copying where
filesystem statistics are available. These are advisory: quotas and concurrent
writers can still cause disk-full errors.

`--max-bytes` bounds the replayed database (default 2 GiB, twice the server's
default cap). Reads are bounded and use at most eight objects / 32 MiB of
read-ahead, with one larger object permitted by itself. Missing objects or
links and stale listings cause up to eight fresh attempts. Corruption fails
immediately. Keep `--history-retention-secs` above twice the expected read
deadline plus clock skew; the default hour covers the default server cap.
A very short window can cause repeated collection races and a clear failure.

Each invocation lists the actor's prefix, downloads its snapshot and replay
segments, and reads capture-time evidence. Historical time selection may read
older retained segments too, and read selected segments again during replay.
One optional GET reads the ownership hint. There is no SQL cache.
One small GET reads how the app stands, before anything else. With
`--secrets-key`, an app that has no data keys costs one small listing more; an
encrypted app costs two small GETs more, for its data key, and two for each
older data key its objects name.

## Read-only SQL and formats

SQL first makes a verified temporary export, then opens it read-only and
immutable with `query_only`. Its authorizer denies writes, ATTACH, extension
loading, host tables, schema tables, and PRAGMAs (including table-valued
PRAGMAs). Exactly one statement returning rows is allowed; trailing
statements are errors. No guest component is loaded. The temporary directory
is removed after output, including on query/output errors. Hidden-table names
may still be visible through eponymous virtual tables; hiding is a convenience,
**not a security boundary**.

Queries are limited to 10,000 rows, 16 MiB of retained results, 1 MiB per
value/SQL statement and 256 columns. Execution stops after five seconds. Exceeding a limit fails with a nonzero
exit code; add `LIMIT` or narrow the query. Values over 1 MiB fail with an error;
they are not truncated. SQL errors also exit nonzero.

`--format` accepts:

- `table`: aligned columns, escaped controls and cells limited to 80 characters;
- `csv`: RFC 4180 quoting, header row and CRLF line endings;
- `tsv`: header row; backslashes, tabs, newlines and carriage returns escaped;
- `json`: an array of objects;
- `jsonl`: one object per line.

The default is `table` on a terminal and `csv` otherwise. Duplicate column
names receive unique `_2`, `_3` suffixes. NULL is `null` in JSON and an empty
field otherwise. BLOBs are base64 in JSON and `X'hex'` otherwise. JSON
integers beyond 2^53 are strings to preserve their digits; non-finite REALs
become `null`. Status and verification messages go to stderr, leaving SQL
stdout suitable for piping.

The design is [ADR 0033](adr/0033-data-access-export-and-online-backup.md).
There is no application-only export: a file always holds the internal tables too.

## Restore one actor while its cluster runs

`wasmkeep actor restore --app acme/shop cart/u-1842 --bucket s3://live/prod
--txid 4123` stages verified historical state and asks the current owner to
replace the actor in its mailbox. Use `--at -15m` instead of `--txid`, or
`--from s3://archive/prod --run RUN` for a backup run. The archive is opened
with the same AWS environment as the live bucket, or with its own
settings: `--from-env FILE`, the file and the refusals of
[`backup restore --from-env`](deploy/backup-and-restore.md#an-archive-in-another-account-region-or-endpoint).
Its key needs LIST, GET and PUT there: the run's pin (`restoring/<run>`) is the
one object written to the archive. The staged database, the request and its
outcome are in the live bucket, so `--resume` takes neither `--from` nor
`--from-env`. `--if-head GEN:TXID` refuses a
changed head; `--no-wait` returns the request id immediately, and `--wait`
defaults to 120 seconds (maximum 3000).

In an app that [goes by its ownership
records](deploy/backup-and-restore.md#how-certain-a-backed-up-actor-is), a provisional history is
refused: a live one until it is settled, one in a run without `--accept-provisional`.
The request for a live one also says which transaction was read, by its generation, number and
checksum, and the owner looks for it in the history that it has. If it is not there, since a node
that was lost had written it and the app went on without it, the restore is refused and nothing is
replaced.

Finish upgrading every node of the app before restoring an actor.
Just after an upgrade, or a start of the actor's node, the
restore first waits up to about 45 seconds. An actor of a sharded map is refused
unless [the map is held](deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).

For an app that is encrypted in the bucket, give its key with `--secrets-key`, and the backup's with `--from-secrets-key` if it is
another. What is staged is then encrypted too. An actor of an encrypted backup is
refused for an app that is not encrypted: it would be in the clear there.

With `--at` and `writes = "peer-held"`, a write from before that moment can still be on
its witness only, for up to two seconds, or for longer if the owner is gone. The owner
looks for one after it has flushed. If there is one, the restore is refused and nothing
is replaced: ask again, and it is in what is restored.

The replacement is a **new write**, at the owner's current generation and a
new transaction id. It does not rewind or edit history. A batched owner flushes
first. Earlier history stays subject to the ordinary retention window, so an
undo needs a retained position or a backup. An app restore fence or tombstone
blocks the job. A request predating a later delete cannot resurrect that data;
an intentional undo of a delete needs a new request, usually from a backup.
Nor is it carried out in another app: if the app is deleted and created again, or restored
as a whole, before the request ends, it is refused and nothing is replaced.

Validation, the initial `--if-head` comparison and restore fences run before
any socket disruption. Only once a validated replacement starts draining do
sockets close with 1012 and upgrades receive 503 (`Retry-After: 1`). Before
that, normal handshake validation applies, including 400 for an incomplete
upgrade. `--if-head` is checked again after draining and across retries: any
head movement, including close-callback writes, is a conflict and preserves
the current data, even though sockets may already be closed. Rarely, a conflict is
the cluster's own doing: a node was lost, or an answer of the bucket, just as it took
the actor over. If the actor has not changed, ask again with the head that the
conflict names. Without
`--if-head`, the replacement still replaces whatever is there.
Restored alarms get fresh index entries before the upload
and can fire again. Effects outside the actor's database are not undone.
The staged database must have the current database's page size and fit the
node's database limit. Requests expire after 50 minutes by the bucket's clock. After a delete reset
has been collected, restore requires history retention of at least 3003 seconds
with the default clock skew; the default 3600 seconds clears this bound.
Shorter retention refuses restoration when the reset is missing.
Only the outcome `done` acknowledges restoration; the request disappearing
alone does not.

### While a restored actor waits

The actor does not run for **about 31 seconds** after its restore, and
the command says so:

```
Restored to txid 4123 of generation 7, now 9:4181
The actor answers again in about 31 seconds: until then it answers 503 with Retry-After, ...
```

A call that the actor sent just before can still be on its way: "delete that
copy", say, from an actor that no longer remembers it. No node starts a call more
than 30 s after it was sent; one more second is for the nodes' clocks. So once the
actor speaks again, everything it said before is over.

- **Requests, calls and WebSocket upgrades** get `503`, `actor restored; it waits
  before it runs again; retry`, with the seconds left in `Retry-After`.
- **In the first moment** it can be `503` with `Retry-After: 1` and another text,
  while the node ends its previous hold of the actor. Clients retry it alike.
- **Clients with an open WebSocket** were disconnected before the rows were
  replaced: code 1012, `actor restored`. When they connect again they get that
  `503` in place of the 101. A browser shows it as a connection that failed, with no
  status: let the page try again with a growing pause, for a minute at least.
- **Its alarms** wait, and then fire.
- **If its node stops or the actor moves meanwhile,** the next node waits from the
  start, by its own clock.
- `wasmkeep_restored_actors_waiting` counts the actors that wait on a node, and
  `wasmkeep_admission_unavailable_total{cause="restored"}` what they refused.
- An actor deleted while it waits, and used again, starts at once.

**What it does not cover.** A client's request sent before the restore can still
arrive after it, and runs on the restored rows. So can what the actor had sent out
of the platform: an HTTP request, a message in a queue. If that matters, stop the
traffic to the actor before the restore, for longer than your clients wait.

**Numbers that the actor gave.** A counter in the actor's own tables goes back with
the rows, so it gives numbers again that somebody holds already. The SDK's key-value store, queues,
rooms and aggregation trees continue numbering from the clock after a restore.
In your own tables that is yours to do: compare the
[incarnation](concepts.md#incarnations) with one that you stored, or give random ids.

An actor can also [tell that it was restored](concepts.md#incarnations).

**Rows, not files.** An actor's [files](files.md) are not in its
database: `actor restore` leaves them as they are now. A restored row
may name a file deleted since (check it with `head` before trusting
it), and a restore to a point before a delete brings the old rows back
in a new, empty file namespace. The files of a past moment come from a
backup of the whole app, restored into a prefix of its own
([files and assets in backups](deploy/backup-and-restore.md#files-and-assets)).

Restore requests print an operation ID before waiting. Use `--resume ID`
instead of selecting a source again after interruption; see
[operation recovery](operations.md).
