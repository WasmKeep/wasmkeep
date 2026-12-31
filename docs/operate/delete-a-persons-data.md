# Delete a person's data

Delete the actor, find the copies that are left, and let the backups run out.

Name actors with something neutral, such as `u-1842`, and keep the link to the
person in one place. An email address in a name stays in keys, logs, change
records and backups long after the rows are gone.

Before you start:

- List every actor and file with the person's data. Check shared actors and
  other systems too.
- Stop the writes and alarms that could create the actor again.
- Keep the list of names until you have finished.

## 1. Delete the live actor

```sh
wasmkeep actor delete cart/u-1842 --app acme/shop --bucket s3://live/prod
```

For an encrypted app, add `--secrets-key FILE`. A directory or the keeper of a map
is refused until you delete the actors that it names.

Wait for `Deleted`. The rows and the alarm are gone, and a new actor of that
name cannot see the old files. The node also tries to erase the older history,
and looks for late files for about a day. **If one of these fails, files or
history can be left:** the next step finds them.

The name itself stays in a few records of the bucket for about a day after the
last write (`--ended-record-age-secs`). A new request can create the actor again
at once.

## 2. Look for copies

```sh
wasmkeep actor copies cart/u-1842 --app acme/shop --bucket s3://live/prod \
  --from s3://archive/shop --out shop-feed --data-dir node-data
```

Give it the archive, the Parquet output of the [change feed](change-feed.md) and
a node's data directory. Your credentials must be able to list and read both
buckets. Repeat it for each archive, each feed and **each node's disk, also
those of retired nodes**. No node needs to run. Do not run it during a poll of
the feed. With two S3 services, make sure that the feed is the right one: only
bucket names are compared.

| It says | Meaning |
| --- | --- |
| **there** | Something is left. Look at the counts, bytes and newest time. It can be only the name, or a new actor of the same name |
| **gone** | Nothing of that kind at this address |
| **expected gone by** | It expires at that time, if nodes of the app run. Check again then |
| **not known** | A source was not given or could not be read. Follow the hint and repeat |

**"Gone in all that was looked at" is true only for the places that you gave
it.**

- **A node's disk is not known** after a crash that left part of an upload.
  Start the node, which cleans it, and look again. Do not delete node files by
  hand: one may be the only copy of a write.
- **A feed** keeps old rows until you [compact
  it](change-feed.md#compact-the-local-files), and names even then. To remove
  the names, start a new feed and delete the old output and state.
- **To see if a large or encrypted database was deleted**, use
  [`actor history --deep`](actor-data-access.md).

`--json` is for scripts: read `overall`, `remaining` and `kinds`. Check all
`kinds`: `overall` can be `there` while one is `not_known`. The values are
`there`, `gone`, `expected_gone_by` and `not_known`, and `_ms` times are Unix
milliseconds. It exits 0 even when it finds copies, and with an error only if a
read failed.

## 3. Let the backups run out

A delete does not change a backup. `actor copies` shows the oldest and newest
backup that has the actor. **Backups stay until you remove them:** [keep and
remove old backups](backup-and-restore.md#keep-and-remove-old-backups). Choose
the shortest time that you need. Backups that a restore used are pinned, and
never expire. Review them with whoever does restores.

**Restoring an older backup brings the person back.** Keep a list of deletions,
and apply it again before you open the restored app.

## 4. Check the places WasmKeep cannot see

- [Trials](backup-and-restore.md#try-a-change-on-a-copy) and other restored
  copies. Run step 2 on each one, or delete it.
- Old versions of objects and unfinished uploads in the bucket: set [bucket
  rules](../deploy/buckets.md#lifecycle-rules-and-versioning).
- Incomplete backups. `backup prune` by hand removes them, and data that no
  backup uses, after 24 hours.
- Disk snapshots, logs, traces, exports, and the tables of other systems.
- Data saved under another name.
