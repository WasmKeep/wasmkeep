# Querying the change feed

The change feed reads one app's bucket history and writes whole actor states
as local Parquet files or replaces rows in PostgreSQL. It contacts no node and writes nothing to the bucket.
The Parquet contract is described in ADR 0039;
continuous polling (`--every`) is not implemented yet.

## Run a poll

```sh
wasmkeep feed acme/shop --bucket s3://my-bucket/prefix \
  --to parquet --out shop-feed --state shop-feed-state
```

Keep both directories between invocations. They must be separate, and a state
directory belongs to exactly one output directory and bucket/app. Protect both
like the bucket: they contain plaintext actor data. If progress is lost, build
into two new directories; an existing output cannot be adopted.

The command exits 0 when all changed actors were written, or 2 when some were
left for another poll (also while the app is restoring or deleted). Errors are
reported on stderr. `--classes carts,orders` limits classes; `--max-bytes N`
limits the size of an actor read. `--list-concurrency N` (default 16,
range 1–64) bounds concurrent history listings; use 1 for the sequential path.
Repeat the command with a scheduler, without overlapping invocations: the state directory is locked during a poll.

## An app that is encrypted in the bucket

The feed reads an app whose state you [encrypted](deploy/encrypting-an-app.md) too.
Give the app's secrets key with `--secrets-key FILE`
([more](actor-data-access.md#an-app-that-is-encrypted-in-the-bucket)). Without
it, or with another, the command exits 1 before it creates a directory, a file
or a table. An altered object leaves its one actor for the next poll, as
corrupt history does (exit 2). A sealed object in an app whose data keys are
gone stops the poll (exit 1): the batch being gathered is not published, and
the ones before it stay.

**The output is in the clear**: Parquet files under `--out`, or rows in
PostgreSQL. With `--secrets-key`, the feed creates its files `0600` and its
directories `0700`, under `--state` too, whatever the default rights of the
directory they are in. The feed remembers it: a later poll without the key and
`feed compact` create private files too. To let another account read them, open
them on purpose. What is there already keeps its mode: if `--out` or `--state` is
open to other accounts, each poll with a key says so and gives the `chmod` that
closes it. Without `--secrets-key`, see
[Who can read the output](#who-can-read-the-output).

Credentials that may not read `formats/TENANT/APP/state-keys/` still poll an
app that is not encrypted. A warning about it, or about a key given for an app
that nothing says is encrypted, is printed at the first such poll, and again
only after one without it.

The feed remembers how the app stood, in its `--state` or in a table
`_wk_notes` in PostgreSQL, and refuses an app that went back: one that was
encrypted and no longer says so, or that says less than it did. The refusal
shows the line from before and the one that is there now. If a
`wasmkeep state seal --rewrite-current` wrote the lower one on purpose, run one
poll with the argument that the refusal gives, `--accept-current LINE`, and
`--secrets-key`. It accepts that line and no other, so one that changed since is
refused, and a poll with nothing that went back fails: do not leave the
argument in a scheduler. An app that no longer says that it is encrypted is not
accepted: bring its line back, or start a new feed if the app was deleted and
made again. A feed that saw the app encrypted, and is later run with
credentials that may not read `formats/TENANT/APP/state-keys/`, is refused too,
and says so.

## Who can read the output

The files under `--out` hold the actors' data in the clear, and `--state` holds
their names. For an app that is not encrypted their modes follow your umask,
usually `0644` in `0755` directories: every account of the machine can read
them. To keep them to yours, make both directories private before the first
poll; whatever is written inside is then out of reach:

```sh
mkdir -m 700 shop-feed shop-feed-state
```

For directories that are there already, `chmod 700 shop-feed shop-feed-state`
does the same.

## What a poll reads

In an app that [goes by its ownership
records](deploy/backup-and-restore.md#how-certain-a-backed-up-actor-is) the feed follows the history that the
app has: an upload that a record leaves out writes nothing. An actor whose record does not say yet
where its history ends is written as it is found, and looked at again by the next poll. If its history
was another, that one is written then, as any later state. The poll says how many there were.

The feed has only what is in the bucket. A write that a node has committed and not uploaded yet, as in a
class with batched or [gated](what-saved-means.md#opt-in-to-gated-writes) writes for a moment, reaches the
feed with a later poll.

The shared backup/feed history grouper allows **32 MiB (33,554,432 bytes) per
actor** of retained listing allocations: full key, ETag and version string
capacities and metadata vector slots (including spare capacity). Object bodies
are separate. Tests cover 15,000 objects and 73,126 objects: 20 writes/s for the
default one-hour retention, plus snapshots every 64 segments and an initial
snapshot. Long keys or provider metadata reach the byte bound sooner; it is not
a fixed object-count limit. Grouping accumulates one actor plus one lookahead
object; conversion to the consumer's ordered map adds tail keys and tree
allocations, and the feed can retain up to 16 yielded groups during concurrent
processing, so this is not a process RSS cap. An oversized actor is reported
with its prefix, total object count, limit and recovery instructions, left
unadvanced, and other actors can proceed. Reduce its write rate or configured
history retention, let collection run, then retry. Shorter retention reduces the
recovery window. `actor export` and `actor history` use a separate listing path;
the inspector retains its separate 10,000-object listing cap.

The interval is a cost and lag choice. Each poll still reads the whole app's
history: with K objects and 1,000 objects per page, approximately ceil(K/1,000)
LIST requests, plus retries. Parallelism reduces elapsed listing time, not
that request cost. Range boundaries can add partial/overlapping pages (usually
up to two extra pages per range). Names such as `a-` before `a/` can add
further overlap because store offsets strip trailing slashes; overlapping
keys are discarded locally. For 100,000 actors with 20 objects each,
the baseline remains 2,000 pages per poll, about 86.4 million LISTs in 30 days
at one poll per minute. Changed actors also cost a full restore; unchanged
actors need no history GETs. There are four marker GETs per poll, one of the app's upgrade
floor, and one that asks whether the app is encrypted (three, if it is). In an app that [goes by its ownership
records](deploy/backup-and-restore.md#how-certain-a-backed-up-actor-is) a poll also reads the app's settings and its
live nodes' heartbeats, and for each changed actor its record, twice, around a listing of its history. These LIST
costs assume server-side offsets, as in regular S3. A backend that filters
offsets locally can re-list earlier ranges; use concurrency 1 there.

After the first poll, saved heads divide the key space into up to
`--list-concurrency` ordered ranges, with roughly equal numbers of known
actors (at least 500 known actors per range, so small feeds stay sequential).
New actors in the gaps and beyond the previous endpoints are included.
Ranges list concurrently into temporary metadata files under the state
directory's scratch directory, then replay in bucket order into the existing
bounded actor grouper. This uses temporary disk proportional to the whole
listing, plus one provider page per active range in memory; it does not keep
all actor groups in RAM. The files are removed after consumption or error,
and scratch recovery removes leftovers after a crash. Allow disk space for
the serialized keys and metadata as well as restored actors.

The first poll has no saved heads and lists sequentially. Uneven history
sizes or many new actors in one range can limit later speedups. In the
2026-11-18 measurement on 0.6.0, the sequential listing took 51.4 s at rest for 100,000 actors with two
objects each ([benchmarks](benchmarks.md#the-change-feed-at-100000-actors));
the parallel one is not measured on a real bucket. Lag includes the scheduling
interval, listing, local metadata I/O and restore time.

## PostgreSQL target

```sh
# SHOP_PG contains a PostgreSQL connection string, supplied by your secret manager.
wasmkeep feed acme/shop --bucket s3://my-bucket/prefix \
  --to postgres --dsn-env SHOP_PG
```

Use a dedicated database schema, selected by the connection's `search_path`
(for example `options='-c search_path=shop_feed'` in a keyword connection
string). Create that schema first and give the feed account permission to create
and alter tables and read/write rows. Selecting `public` prints a warning
recommending a dedicated schema. One schema belongs to one bucket/app;
a different binding is refused. This target uses a Unix socket or TCP without
built-in TLS; use a secured tunnel for remote connections. With `NoTls`, the
default `sslmode=prefer` connects in plaintext; `sslmode=require` fails.
Credentials are read from the named environment variable.

No `--out` or `--state` directory is needed or accepted. `_wk_feed`, `_wk_heads`
and `_wk_tables` in the target schema hold progress and schema information.
Do not edit them. An advisory lock excludes overlapping polls of that schema,
including from another host. Scratch databases are temporary and disposable;
restarting from another directory or host resumes from the target database.
An abrupt kill can leave scratch files in the OS temporary directory; they can
be removed once that feed process has stopped.
Use a direct connection, not transaction-mode pooling: the advisory lock is session-scoped.
History listing is sequential for this target; `--list-concurrency` only affects
Parquet. The bucket remains read-only.

Tables are named `<class>_<table>` with quoted PostgreSQL identifiers. Table
and app-column names are normalized to ASCII lowercase, matching SQLite's
case-insensitive comparisons. Ambiguous names, pre-existing unrelated tables
and identifiers longer than PostgreSQL's 63-byte limit are refused. App columns
beginning with `_wk_` receive the same `_app` escape as Parquet.
The reader reserves the `_app_wk_` prefix. The PostgreSQL writer also refuses
ambiguous columns such as `_wk_x` and `_app_wk_x` in the same table, naming
both source columns because they map to the same `_app_wk_x` target column.

Each batch replaces every affected actor's partition and saves its verified
head, identity, kind, reason and sequence in **one transaction**. A killed
process leaves either the complete batch or none of it. On resume, committed
heads are skipped; replaying an uncommitted batch cannot duplicate rows.
Rebases replace rows even at a lower txid. Deleted actors have no data rows;
empty tables replace their old rows with none. There is no cross-actor snapshot
and no row-level event history. Batch limits remain 10,000 actors or 1 GiB of
row data, with a single larger actor kept whole.
Rows are inserted one statement at a time.

Data rows carry `_wk_tenant`, `_wk_app`, `_wk_name`, `_wk_seq`,
`_wk_generation`, `_wk_txid` and `_wk_committed_at` (a PostgreSQL timestamp
with time zone). Generation and txid use `numeric(20,0)` to retain unsigned
64-bit positions. SQLite integers, reals, text and blobs become `bigint`,
`double precision`, `text` and `bytea`; NULL stays NULL. A column with neither
a non-NULL value nor a recognizable declared type is deferred until its type
is known. Mixed value types or a change to an established type stop the poll.
PostgreSQL text cannot contain U+0000 (NUL). Such values are rejected before
insertion with an error naming the actor, table and column; the batch rolls
back and the poll cannot advance past it until the upstream value is corrected.

New columns are added transactionally and are nullable for older actors.
Removing or renaming an actor's previous table/column, or changing its declared
type, stops with a schema-drift message. The failing batch rolls back, including
DDL and progress; earlier committed batches remain. Correct the upstream
schema, or build a fresh projection in a new schema after intentionally
incompatible changes. Unlike Parquet, PostgreSQL does not widen conflicting
types. Protect the target and scratch storage like the source bucket.

```sql
SELECT _wk_name, count(*) FROM shop_feed.carts_items GROUP BY _wk_name;
SELECT key, kind, reason, seq FROM shop_feed._wk_heads ORDER BY key;
```

The PostgreSQL tests use `WASMKEEP_TEST_POSTGRES_URL`; when unset they print a
skip message. Setting it requires a reachable test database and permission to
create temporary test schemas; connection failures then fail the tests. The
Linux test shards of the CI supply a PostgreSQL service, on pull requests too.

## Query Parquet directly with DuckDB

DuckDB is installed separately; there is no native DuckDB writer in the CLI.
For a raw inspection of the emitted states:

```sql
SELECT _wk_class, _wk_name, _wk_seq, _wk_kind
FROM read_parquet('shop-feed/_wk_states/*.parquet', union_by_name = true);
```

These files include historical emissions. For the current actor rows, load the
generated views below; a bare glob over data files does not apply replacements,
rebases or deletions.

## Load the generated views

Install DuckDB separately; WasmKeep does not include it. After a successful poll:

```sh
duckdb shop.duckdb
```

In DuckDB:

```sql
.read shop-feed/views.duckdb.sql
SHOW TABLES;
SELECT _wk_name, * EXCLUDE (_wk_name) FROM carts_items;
SELECT _wk_name, count(*) AS item_count
FROM carts_items GROUP BY _wk_name ORDER BY _wk_name;
```

Replace `carts_items` with your class and table (`<class>_<table>`). Quote
identifiers containing spaces or punctuation with double quotes. Ambiguous
view names (for example `a_b`/`c` and `a`/`b_c`, or a table named `items_history`
beside `items`) are reported rather than silently overwriting another view.

Reload `.read shop-feed/views.duckdb.sql` after **each poll or compaction**, including one
that recovers interrupted work. The script uses absolute file paths and an
atomic transaction to replace the views. It enumerates committed files; an
already loaded view does not discover new table files. Moving the directories
requires a new feed, since progress binds the original output path.

Each latest-state view has the app columns and `_wk_tenant`, `_wk_app`,
`_wk_name`, `_wk_seq`, `_wk_generation`, `_wk_txid`, `_wk_committed_at`.
Columns are united by SQLite's case-insensitive naming rules; missing columns
are NULL. Columns with only NULL values and no recorded type are omitted until
a type is known. Integer/real files are cast to DOUBLE; other conflicting types
are cast to VARCHAR. Blob-to-text conversion uses `X'hex'`, as the writer does.
The writer keeps real and text types sticky. Older files remain unchanged.
Older integers outside ±2^53 can round in a DOUBLE view; inspect their original
Parquet files individually when exact historical integers matter.

App columns beginning with `_wk_` become `_app_wk_` columns, with a warning.
An actor containing any `_app_wk_` column (case-insensitively) is refused and
left unadvanced; other actors can still proceed. Host tables, views, virtual
tables and their shadow tables are excluded, including self-contained FTS text.

## Latest state, history and replacement

```sql
SELECT * FROM carts_items_history ORDER BY _wk_name, _wk_seq;
SELECT _wk_class, _wk_name, _wk_seq, _wk_kind, _wk_reason
FROM read_parquet('shop-feed/_wk_states/*.parquet', union_by_name = true)
ORDER BY _wk_class, _wk_name, _wk_seq;
```

`carts_items` selects rows matching each actor's greatest `_wk_seq` in
`_wk_states`, excluding `deleted`. Empty or dropped tables therefore lose their
old rows. Sequence numbers order emitted states per actor; generation/txid and
timestamps are not substitutes. There is no consistent instant across actors.

Every emission replaces the actor's **whole state**. `state` continues known
history; `rebase` replaces it when a restore, incarnation change, fork or
unproven ancestry means earlier emissions cannot be treated as its past.
A lower txid after rebase can still be the latest state. `deleted` removes the
actor's rows from latest-state queries. Neither rebase nor deletion subtracts
individual rows from a historical aggregate automatically.

Delivery is at least once: recovery may emit the same state under another
sequence. The latest view selects one emission, while `_history` includes all
committed emissions, including duplicates and pre-rebase/pre-delete rows.
Do not sum `_history` as though it were a stream of row changes. A custom
consumer should watch `_wk_states` as the commit record, then replace each
actor's rows, including when its new state has no data rows.

## Compact the local files

[Check for copies](delete-a-persons-data.md) in the feed before and after compaction.

```sh
wasmkeep feed compact --out shop-feed --state shop-feed-state
```

Compaction reads only the existing local files, without bucket credentials or
requests. It takes the same exclusive lock as a poll and fails if another feed
operation holds it. It writes one new batch containing each recorded actor's
latest state, then removes superseded Parquet files. Deleted actors retain one
`deleted` state row (including their name, position and reason), and no data
rows. Empty and dropped table schemas remain available as empty views.

The new batch uses a fresh, monotonically increasing sequence; positions,
capture times and kinds are retained. Latest-state query results are unchanged
apart from `_wk_seq`; `_history` now contains only the retained states. Reload
`views.duckdb.sql` after compaction, and coordinate readers using old file paths
with it: those files are removed. A file-loading consumer must treat the new
batch as whole-state replacements, just as for a poll.

New files are fsynced before the `_wk_states` rename makes the batch visible.
A durable local journal distinguishes compaction from a poll. If interrupted,
the next poll or compaction, under the lock, removes unpublished work or
finishes the published switch and cleanup. Reserved numbers are never reused;
committed files are never rewritten in place. Keep enough free space for both
the old files and the new batch until publication completes.

Old data remains on disk after deletion until compaction. Compaction removes
that data from the feed's files; it retains deleted actor names as described
above. Removing names requires building into new directories.
The feed is an analytical projection, not a backup or a complete event log:
heads between polls may be skipped, and batched writes appear only after upload.
