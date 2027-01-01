# Change feed

Copy the data of all the actors of an app into Parquet files or PostgreSQL, to
report on it. `wasmkeep feed` reads the bucket, contacts no node, and writes
nothing to the bucket. Each run (a *poll*) copies the actors that have changed.

**It copies the state of each actor, not each change.** States between two polls
are skipped. It is no backup, and no complete event log.

## Write Parquet files

```sh
wasmkeep feed acme/shop --bucket s3://my-bucket/prefix \
  --to parquet --out shop-feed --state shop-feed-state
```

Run it again with a scheduler, one run at a time. There is no built-in interval
yet.

- **Exit code 0:** all changed actors are written. **2:** some are left for the
  next poll, or the app is being restored or was deleted. **1:** an error, on
  stderr.
- **Keep both directories, and do not move them.** They belong to this app and
  bucket. If the state is lost, start again with two new directories.
- **The output is in the clear**, with every actor's data. Other accounts of the
  machine can mostly read it. Make both directories private before the first
  poll:

  ```sh
  mkdir -m 700 shop-feed shop-feed-state
  ```

| Option | |
| --- | --- |
| `--classes carts,orders` | Only these classes |
| `--max-bytes N` | The largest actor to read. 2 GiB by default |
| `--list-concurrency N` | Listings at once, 1 to 64. 16 by default. Use 1 if your bucket's server ignores the start of a listing |

## Query the files with DuckDB

Install [DuckDB](https://duckdb.org) yourself. After a poll, open it with
`duckdb shop.duckdb`:

```sql
.read shop-feed/views.duckdb.sql
SHOW TABLES;
SELECT _wk_name, * EXCLUDE (_wk_name) FROM carts_items;
SELECT _wk_name, count(*) AS item_count
FROM carts_items GROUP BY _wk_name ORDER BY _wk_name;
```

There is a view for each table, named `<class>_<table>`. **Read
`views.duckdb.sql` again after each poll or compaction.** A view that is already
loaded does not see new files.

| View | Rows |
| --- | --- |
| `carts_items` | The latest state of each actor. Deleted actors are not in it |
| `carts_items_history` | Every state that was written, duplicates included |

**Do not add up `_history` as if it were a list of changes.** Each state has all
the rows of the actor, and the same state can be there twice.

Do not read the data files directly with `*.parquet`: old and deleted rows are
in there.

**Columns that the feed adds:** `_wk_tenant`, `_wk_app`, `_wk_name`, `_wk_seq`,
`_wk_generation`, `_wk_txid`, `_wk_committed_at`. Order the states of an actor
by `_wk_seq`, not by the time. There is no common moment for all actors.

**Types.** If a column has integers and reals, it becomes DOUBLE, and integers
beyond 2^53 can be rounded. Other mixed types become VARCHAR. A column with only
NULL values is left out until its type is known.

**Names.** Your own `_wk_x` column becomes `_app_wk_x`. An actor that has an
`_app_wk_` column of its own is refused, and the others go on. Two tables that
would give the same view name are reported. Virtual tables, such as full-text
ones, are left out.

### Build your own reader

`shop-feed/_wk_states/*.parquet` is the record of what was written:

```sql
SELECT _wk_class, _wk_name, _wk_seq, _wk_kind, _wk_reason
FROM read_parquet('shop-feed/_wk_states/*.parquet', union_by_name = true)
ORDER BY _wk_class, _wk_name, _wk_seq;
```

For each new line, **replace all the rows of that actor**, also when it has none
now.

| `_wk_kind` | |
| --- | --- |
| `state` | The next state |
| `rebase` | The actor was restored or its past is not the one known before. Its transaction number can be lower |
| `deleted` | The actor has no rows any more |

## PostgreSQL target

```sh
# SHOP_PG contains a PostgreSQL connection string, supplied by your secret manager.
wasmkeep feed acme/shop --bucket s3://my-bucket/prefix \
  --to postgres --dsn-env SHOP_PG
```

1. **Create a schema for this feed alone,** and select it in the connection
   string: `options='-c search_path=shop_feed'`.
2. Give the account the right to create and alter tables there, and to read and
   write rows.
3. Connect directly, not through a pooler in transaction mode. **There is no
   TLS**: use a Unix socket or a secured tunnel. `sslmode=require` fails.

It takes no `--out` or `--state`: progress is in the tables `_wk_feed`,
`_wk_heads` and `_wk_tables`. Do not edit them. You can run the next poll from
another machine. A poll that was killed can leave copies in the clear in the
system's temporary directory: delete them.

```sql
SELECT _wk_name, count(*) FROM shop_feed.carts_items GROUP BY _wk_name;
SELECT key, kind, reason, seq FROM shop_feed._wk_heads ORDER BY key;
```

Tables have the latest state only, with the same `_wk_` columns. A poll writes
in transactions of up to 10,000 actors or about 1 GiB, each with its progress. If
it is killed, the next one goes on without duplicates.

| SQLite | PostgreSQL |
| --- | --- |
| integer, real, text, blob | `bigint`, `double precision`, `text`, `bytea` |
| A new column | Added. NULL for older actors |

**A poll stops, and takes back its last transaction, if:**

- a table or column was removed or renamed, or a column changed its type or
  mixes types;
- a text has a NUL character (U+0000);
- a name is longer than 63 bytes, is ambiguous, or is taken by another table.

Correct the data at its source, or start a new feed in a new schema.

## An encrypted app

Give the app's secrets key with `--secrets-key FILE`. Without it, or with
another, the poll exits 1 and writes nothing. [What each error
means](actor-data-access.md#an-encrypted-app) is the same as for an export.

**The output is in the clear all the same.** With the key, new files are `0600`
and new directories `0700`. What is there already keeps its rights: the poll
warns, and prints the `chmod` to run.

The feed remembers that the app was encrypted, and refuses it if it says less
than before. If you lowered it on purpose, with
`wasmkeep state seal --rewrite-current`, run **one** poll with the argument that
the refusal shows, `--accept-current LINE`. Do not leave that in a scheduler. If
the app was deleted and made again, start a new feed.

## Compact the local files

```sh
wasmkeep feed compact --out shop-feed --state shop-feed-state
```

This keeps the latest state of each actor and removes the older Parquet files.
It needs no bucket. `_history` then has only what was kept. Load the views
again, and stop readers that use the old files. It needs space for the old and
the new files together. **If it is interrupted, run it again:** a poll does not
always finish it, and the old data can still be there.

**Deleted data stays in the files until you compact.** The names of deleted
actors stay even then: to remove them, build a new feed in new directories. See
[Delete a person's data](delete-a-persons-data.md).

## What a poll costs, and how late it is

- **Each poll lists the whole history of the app:** one LIST for each 1,000
  objects. For 100,000 actors with 20 objects each, that is 2,000 requests. At
  one poll per minute it is about 86.4 million in 30 days. Choose the interval
  with that in mind.
- **Each changed actor is read in full.** Unchanged ones cost nothing more.
- In the 2026-11-18 measurement on 0.6.0, listing 100,000 actors with two
  objects each took 51.4 s, one listing at a time
  ([benchmarks](../about/measurements.md#the-change-feed-at-100000-actors)).
  Several listings at once are used from the second Parquet poll on. That is not
  measured on a real bucket. PostgreSQL always lists one at a time.
- **Disk:** the state directory needs room for the list of all objects, and for
  the actors being read.

The feed has only what is in the bucket. A write that is not uploaded yet comes
with a later poll. A [provisional](backup-and-restore.md#provisional-actors)
actor is written, and looked at again at the next poll.

One actor can have 32 MiB of object listing. A test had 73,126 objects. Over
that, the poll names the actor and leaves it, and the others go on. Reduce its
write rate or the cluster's `--history-retention-secs`, let the cleanup run, and
poll again.

[ADR 0039](../adr/0039-the-change-feed.md) has the design and the exact format.
