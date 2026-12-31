# Delete a person's data

Use an opaque actor name such as `u-1842`. Keep the link to the person in
one place. An email address in a name can live on in keys, logs, change
records and backups long after the rows are gone.

Find every actor and file that holds the person's data. Stop new writes
and alarms that could create the actor again. Check shared actors and
other systems separately. Keep the list of names until you finish.

## Delete the live actor

```sh
wasmkeep actor delete cart/u-1842 --app acme/shop --bucket s3://live/prod
```

Wait for `Deleted`. A node has recorded an empty database and cleared the
alarm. It tries to erase older history. The new actor cannot see the old
files. A sweep checks for late files for about a day. A failed sweep or
a late upload can leave files behind.

The reset, its snapshot, the ownership record and the ended index can stay.
By default the collecting node checks every ten minutes and can remove
an ended record a day after its last write. Nodes can use another age
(`--ended-record-age-secs`). Removal needs an ended actor and a successful
pass. A new event can start the actor again at once.

## Look for copies

```sh
wasmkeep actor copies cart/u-1842 --app acme/shop --bucket s3://live/prod \
  --from s3://archive/shop --out shop-feed --data-dir node-data
```

Use credentials that can list and read both buckets. Use the archive root
and the Parquet output directory. The command also checks the state directory
named by that output. Run between polls. Repeat for each archive, feed and
node disk, including volumes of retired nodes. The bucket only knows nodes
whose heartbeats it still has. No node needs to be running.
A feed of another bucket is refused. The command compares bucket names, not
endpoints: with two S3 services, take the feed of the right one.

- **there** includes names and metadata. Check the counts, bytes and newest
  time. A reset can be there with no user rows. A later write may be a
  new actor or a fence. The first write time, when shown, is when the
  first snapshot or segment reached the bucket. Older history can be missing.
  The line `ended index` says whether something was stored after the delete.
  A node takes a deleted actor again to look for late files. That is no new use.
- **gone** means the check found nothing of that kind at this address.
- **expected gone by** gives the expiry time. Running app nodes clear
  expired requests and outcomes on control passes. Check again after that.
- **not known** means a source was omitted or could not be checked. Follow
  the hint and repeat.

A known copy takes priority. Otherwise an unknown blocks a date. The latest
date counts if all remaining copies are dated. **Gone in all that was looked
at** applies only to the places checked, at the time of each read.

The command lists all alarms of the app and reads up to 1,000 operator
intents. It counts all retained history, including abandoned branches.
It looks for a delete label in a small snapshot in memory. For a larger
or encrypted snapshot use [actor history](actor-data-access.md) with
`--deep` and, if needed, `--secrets-key`. Counts need no key.

Disk totals count files, including WAL, sidecars, replaced copies, attached
files and witness files. A crash can leave part of an upload or a restore,
and its name does not say whose it was. The disk is then **not known**:
start the node, which clears it, and look again. A witness may hold the only copy of a write. Do not remove
node files by hand. The [feed](change-feed.md#compact-the-local-files)
keeps old rows until compaction. Even then it retains names. To remove
names, start fresh and retire the old output and state together.

Use `--json` for scripts. Read `overall`, `remaining` and each entry in
`kinds`. Verdicts are `there`, `gone`, `expected_gone_by` and `not_known`.
Times ending in `_ms` are Unix milliseconds. A successful check exits 0
even when it finds copies. A read error exits nonzero.

## Choose how long backups stay

A delete does not change an archive. The command reads complete runs'
manifests, including file lists. It shows the oldest and newest run times
and pins. A failed backup can keep just the name in a complete run.
Bytes count references, so shared data can count more than once.
It does not download archive databases or verify the contents.

By default backups stay until you prune them. Choose the shortest recovery
window you need. For seven days add `--keep-days 7 --prune-env prune.env`
to [backup schedule](deploy/backup-and-restore.md#schedule-a-backup).
It prunes after a verified run and keeps partial runs. Manual
[backup prune](deploy/backup-and-restore.md#prune-an-online-archive)
uses `--keep-runs N`, a count rather than days. The latest run, runs at
most a day old, restore pins and undo labels can keep copies longer.
Pins do not expire. Review them with whoever manages restores.

**Restoring an older backup can bring the person back.** Keep a separate
list of deletions and apply them again before reopening the restored app.

## Check separately

A [trial](deploy/backup-and-restore.md#try-a-change-on-a-copy) or another
restored copy has the person's data too, under its own bucket prefix. Run
the command there as well, or delete the copy.

Check bucket versions, incomplete uploads, incomplete runs, unreferenced
archive data, disk snapshots, logs, traces, exports and downstream tables.
Set [bucket rules](files.md#the-buckets-own-rules) for old versions and
abandoned upload parts. WasmKeep cannot find copies made outside these
stores or data saved under a different name.
