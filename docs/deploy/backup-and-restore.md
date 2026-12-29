# Back up and restore a cluster's bucket

The bucket is the cluster's durable copy, and a node's disk is a cache of
it ([replication](../cluster.md#replication)). One exception: a class with
`writes = "peer-held"` acknowledges a write once a second node holds it, a
moment before the bucket does ([writes held by a
peer](../what-saved-means.md#opt-in-to-writes-held-by-a-peer)). This page says what is in the bucket, how to copy it so that the copy can be
restored, how to restore it, and how to check that it works.

## Online archives

### Schedule a backup

Run one supervised process per app on one machine. Stop any old timer first.
Give each app its own local state directory and archive prefix.
The source needs LIST and GET. The archive needs LIST, GET and PUT.
Keep the two accounts separate. The nodes can be offline.

```bash
wasmkeep backup schedule --app acme/shop --bucket s3://live/prod \
  --to s3://archive/shop --to-env /etc/wasmkeep/archive.env \
  --secrets-key /etc/wasmkeep/shop.key --daily-utc 02:00 \
  --state shop-state
```

Put the source `AWS_*` settings in the environment. Put the archive settings
in its own file, one `NAME=value` per line. Restrict both files to the service
account. Omit `--secrets-key` for an unencrypted app. During rotation give
both keys. Keep temporary files on an encrypted local disk.

Use `--daily-utc HH:MM` or `--every-hours N` with 1 to 24 hours.
Intervals count from midnight UTC on 1 January 1970. The first start waits
for the next slot. After downtime only the most recent missed slot runs.
A long run skips overlapping slots. Turning the clock back does not repeat
a slot. Stagger apps to spread the load.

The default is `--history head`. Use `--history all` for retained history.
Each actor has its own point in time. A write still held only by a peer can
be absent. The timer saves the slot and ID before copying. It reads that
ID back from the archive and checks every actor and file body. It opens each
encrypted file to its end, as `verify --deep` does. Only a full
verification updates `last_verified` and `copy_began`. A partial run can change
`latest`. Never use that pointer as proof.

After a crash the timer checks the pending ID again. It retries storage
errors with a delay. A missing or invalid run fails. The next slot gets a
new ID. Check the journal for the ID, duration and result.
Follow [lock recovery](#prune-an-online-archive) if publication was interrupted.
The timer never breaks an archive lock. The local lock covers one state
directory on one machine. Stop the old process before moving that directory.
Keep it with the same app, source and archive.

**Retention is off by default.** To keep seven days, add
`--keep-days 7 --prune-env /etc/wasmkeep/prune.env`. Give this file a
different archive access key and secret with LIST, GET, PUT and DELETE.
Use the same archive endpoint. Prune runs only after a verified backup.
It counts days from each run's start by the archive clock. It keeps the
verified run, partial runs, `latest` and pinned runs. Review unfinished runs
[by hand](#prune-an-online-archive). A prune failure is logged separately.

#### Run under systemd

Save this as `/etc/systemd/system/wasmkeep-backup-shop.service`.
Create the service account and give it write access to the textfile
collector directory. Set node_exporter's `--collector.textfile.directory`
to that directory. Omit `--metrics-file` if you do not use it.

```ini
[Unit]
Description=Verify a daily backup of acme/shop
Wants=network-online.target
After=network-online.target

[Service]
User=wasmkeep-backup
StateDirectory=wasmkeep-shop
StateDirectoryMode=0700
Environment=TMPDIR=%S/wasmkeep-shop
EnvironmentFile=/etc/wasmkeep/source.env
ExecStart=/usr/local/bin/wasmkeep backup schedule --app acme/shop \
  --bucket s3://live/prod --to s3://archive/shop \
  --to-env /etc/wasmkeep/archive.env --secrets-key /etc/wasmkeep/shop.key \
  --daily-utc 02:00 --state %S/wasmkeep-shop \
  --metrics-file %S/node_exporter/textfile_collector/shop.prom
Restart=on-failure
RestartSec=30

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now wasmkeep-backup-shop.service
sudo journalctl --no-pager -n 10 -u wasmkeep-backup-shop.service
state_root=$(systemd-path system-state-private)
sudo -u wasmkeep-backup wasmkeep backup schedule --status \
  --state "$state_root/wasmkeep-shop" --alert-after-hours 26
```

Status reads local state even when the service is stopped. It exits nonzero
before the first verification, for a future time or after the age limit.
**The age counts from `copy_began`**, when the copy of the last verified run
began, and not from `last_verified`, when its check ended. A run that is
checked late or again is no newer. The default limit is 26 hours: the time
between two runs, and what one takes. Set the limit on the service too to change the
threshold in the metrics file. The `WasmKeepBackupStale` rule in
`deploy/prometheus/alerts.yml` uses the same time, in
`wasmkeep_backup_verified_copy_timestamp_seconds`. Monitor the
exporter from another machine. Alert on a missing series for each expected
app, including a new runner that has never been scraped.

### Back up by hand

Use `backup create` to copy a running app, then `backup verify` to check
what the destination actually holds:

```bash
wasmkeep backup create --bucket s3://live/prod --app acme/shop \
  --to s3://archive/prod --to-env backup.env --history head --cache backup-cache
# Use the archive account's AWS_* environment for both commands.
wasmkeep backup list --from s3://archive/prod
wasmkeep backup verify --from s3://archive/prod --run RUN_ID
```

`backup.env` contains destination `AWS_*` settings as `NAME=value`, one per
line. Bucket overrides (`AWS_BUCKET`, `AWS_BUCKET_NAME`, `bucket`, and
`bucket_name`) are rejected in both source and destination settings. The CLI
bucket is applied after configuration; overlapping prefixes with the same
bucket name are refused unless both endpoints identify distinct, well-known AWS
partitions (AWS and AWS China).

`backup create` needs only LIST and GET on the source. It takes no lease
and contacts no node. Scheduled backups need no access to `changes/`.
Use `backup list` to see when each run started.

The destination needs LIST, GET and PUT. Use a separate bucket and account. Keep credentials,
archives and the local plaintext cache private. `--all` discovers deployed
apps instead of requiring `--app`. An app still in the bucket layout from before
0.4.0 must be [upgraded](upgrading-before-0.15.md) first.

Each copied actor is replayed with LTX trailer and chain checksums, an
independent final database checksum, and SQLite `integrity_check`.
Foreign-key violations are reported rather than treated as storage corruption.
A copied head includes writes acknowledged before that actor's listing,
except those of a `peer-held` class that only its witness held at that moment
([what it does not promise](../what-saved-means.md#opt-in-to-writes-held-by-a-peer));
it may include unacknowledged tips. **There is no consistent point across
actors.** Reconcile cross-actor business invariants after restoring.

A run also carries the app's
[upgrade floor](../cluster-upgrades.md#versions-the-upgrade-floor-and-finalize) (`formats/<tenant>/<app>/floor`), when the app
has one: the minor version below which no node may serve it. Such a run is
backup format 2 (with `--all`, as soon as one app of the run has a floor), and
one in which no app has a floor is format 1. An unreadable floor record fails
the backup. The recorded-head setting
(`formats/<tenant>/<app>/recorded-head`) is not carried: after a restore into
another prefix, run `wasmkeep app format --enable` again there.

**Format 3** is a run in which an app is encrypted in the bucket
([below](#an-app-that-is-encrypted-in-the-bucket), from 0.22);
0.19 reads such a run. Every other run is written as
before. **Upgrade your backup jobs to 0.19 before the first such run:** an older
`wasmkeep` refuses it, with `unknown or inconsistent backup format` (the message
names no version). On an archive that holds one, with an older `wasmkeep`:

- `verify`, `restore` and an actor restore from that run are refused. `restore`
  has by then written its archive pin `restoring/<run>`, which is permanent and
  keeps that run from being pruned; remove that one object if the run must be
  prunable again. `verify` of 0.18 puts that refusal in the place of the run's
  report, until a later version verifies it again.
- `create` is refused when the archive's latest run is format 3, after it
  wrote `runs/<id>/started` for its own run. That object makes `prune`, of any
  version, refuse for 24 hours (`backup create in progress: <id>`); after 24
  hours prune collects it. To prune sooner, delete the `started` object of each
  refused create, and nothing else.
- `prune` is refused when it keeps a format 3 run.

The `create` that writes an archive's first run of a newer format says so:
`this archive now needs wasmkeep 0.19 or later`. An in-place restore does it too,
without a `create`: its undo run is a backup of the target, and becomes the
archive's latest.

Online create refuses all virtual-hosted-style settings (including an explicit
false value) and bucket overrides. Explicit endpoint URLs must be origins
without paths, queries, fragments or credentials. Path-style custom DNS
endpoints are supported, including Cloudflare R2
(`https://<account>.r2.cloudflarestorage.com`), OVHcloud
(`https://s3.<region>.io.cloud.ovh.net`) and MinIO behind a hostname.
Bucket-hosted AWS URLs and hosts beginning with the configured bucket name
are refused. A destination host beginning with the source bucket's DNS label
(or full bucket name for dotted names) is also refused. These checks apply
before any backup requests. With the same bucket name, equal or overlapping source/destination prefixes
are refused for any custom endpoint, even when the hostnames differ: aliases
can reach the same store. Choose a different bucket name or a non-overlapping
prefix. AWS regional service endpoints identify the same AWS partition; only
distinct known partitions (AWS and AWS China) prove separation.
Configure a path-style service endpoint; do not use a bucket-hosted URL.

`--history head` keeps the snapshot, its boundary segment and the segments
to the head. `--history all` also retains the available historical objects
and the previous compatible run's objects. Deletes erase live history
immediately, but **older backups still contain the deleted data**. An app
recreated between runs starts a new history set; a tombstone or recreation
during a run refuses completion.

Each actor records the recoverable transaction ranges actually archived.
A GET miss in retained history can split a range, even when the head is intact.
Create reports these gaps and exits nonzero with `--require-continuous true`,
the default for `--history all`. Use `--require-continuous false` to explicitly
accept a partial historical range; full verify replays every position within
each recorded range and reports those ranges. Runs closer than the retention
window alone do not guarantee continuous history: a read can cross expiry.
Every retry adds its observed keys to gap accounting. After a miss, create
lists the actor again: a key gone from below a retained snapshot and its
boundary segment, the shape history collection or an idle actor's
compaction leaves, and older than the retention window, is recorded under
`collected` and is not a gap, so a run racing a collection completes (as
a run listed after it would). Give `--history-retention-secs` the value
the cluster runs with (default 3600, as on `serve`); a larger one only
counts more gaps. A key still listed whose read missed is read again, up
to 8 attempts; any other key gone, a delete's erase among them, is a gap.
A retained snapshot
restores its own position even if its boundary segment has disappeared.
Objects already erased before listing cannot be promised by this archive.

The archive uses immutable `data/<sha256>` objects and checksummed actor
manifest chunks bounded by serialized bytes below the 64 MiB loader cap;
actor records span ordered 1 MiB fragments. The loader streams fragments to a
private temporary file, without concatenating them in memory, and parses one
bounded actor at a time. Limits are 8 MiB serialized metadata per actor,
64 MiB per metadata object and accounted resident index, and 1 GiB of actor
metadata spool per run (incarnation markers are capped at 64 KiB each). Other listing indexes retain their separate budgets;
exceeding a budget is an explicit error, not a truncated backup. These are
metadata budgets, not an RSS limit: JSON trees and allocator overhead add
memory, and LTX bodies/database replay have the separate 2 GiB database cap.
Temporary manifest files are removed on success or error. Split large runs by
app if a run budget is exceeded; oversized individual histories need a future
streaming history format.

Actor history grouping for `backup create` (also used when checking restore
membership) allows **32 MiB (33,554,432 bytes) per actor** of retained listing
allocations: full key, ETag and version string capacities, plus metadata vector
slots including spare capacity. It does not count object bodies. A test covers
73,126 objects: 72,000 writes (20/s for the default one-hour retention), snapshots
every 64 segments, and an initial snapshot. Longer keys or provider metadata
consume more of the same byte budget; there is no fixed object-count limit.
The grouper accumulates one actor plus one lookahead object. Conversion to the
caller's ordered map adds tail keys and tree allocations; backup can hold up to
16 yielded actor groups during concurrent copying. The 32 MiB is therefore not
a whole-command RSS cap. An oversized actor fails explicitly with its prefix,
total listed object count and limit. Reduce its write rate or configured history
retention, let collection run, then retry; splitting by app cannot fix a single
oversized actor. Changing retention reduces the available recovery window.

`started` binds the run ID, source and expected app incarnations. Each app
record references that run and the started digest and binds actor membership
and status. `complete` references these records and the started digest;
`runs/<id>/root`, written after completion, references its completion digest.
Every load, including `verify --run ID`, checks that run's own root and
reconciles app membership with the incarnations. `latest` is only a convenience
pointer. Archives predating the per-run root must be recreated.
Never start nodes against this layout. `backup list` distinguishes incomplete
runs from complete runs and reports failed actors. A partial run exits nonzero,
and verification refuses it. A missing object, invalid chunk, corrupted LTX
or mismatched head/checksum also causes verification to fail. `--run ID`
selects an older run; `--sample N` checks a random subset and explicitly
records partial verification (of files too, below). Use full verification before a restore drill.

From 0.19, `backup list` and `backup verify` say which version of `wasmkeep` wrote
the run (`written by 0.19.0`; an older one says nothing of itself), `verify` also of
a run that it refuses. Look there
for a backup job that runs an older version: before 0.19, it can not back up an
encrypted app. It is for you to read, and nothing is refused by it. It tells of the runs in
this archive only, not of a job that writes to another, or has not run since. An
older `wasmkeep` reads such a run as before.

Threat model: verify detects corruption and inconsistent edits. Protected
chunk and app records bind expected actor membership and copied/failed status.
There is no key and no signature: an attacker who can rewrite the whole archive,
including all digests and per-run roots, can forge a consistent archive.
These hashes do not authenticate the archive or provide an externally trusted root.

Deploys (current plus five predecessors) and sealed secrets are copied after
actor history, with current pointers checked again. Owners, leases, node
heartbeats, cluster secrets, alarms and operator intents are excluded.
The manifest records each database's pending alarm and indexed tag for the
restore command. Keep the secrets decryption key separately.

Collection continues normally. A missing link/object causes a fresh actor
listing, up to eight attempts; checksum failures are terminal. Set
`--history-retention-secs` above twice the largest actor's read deadline plus
clock skew: about 35 minutes at the 1 GiB cap; the default hour covers this.
A busy zero-retention actor can starve the reader and fail the run safely.

Copying runs up to 16 actors concurrently with listing backpressure.
Unchanged head plans reuse their manifest only when
all listed sizes and ETags match. Moved actors fetch only new source objects,
and `--cache` keeps content, raw databases and checksum sidecars. When the cached
head is on the new replay plan, only its new segments are applied after checking
the cached database checksum. A new snapshot beyond the cached head starts a
fresh replay. Destination reads therefore exceed ADR 0033's optimized estimates.
Concurrent prune markers refuse completion conservatively; completed markers
permit later creates. The stopped-cluster copy and drill below remain available.

### Files and assets

An app's [files](../files.md) and its [static assets](../static-assets.md)
are in the archive too. Before it writes to the archive, `backup create`
lists the current files of every selected app. It names any file over
5 GiB and stops. After an app's actors, it lists the files again to pick
up new files. The size limit still applies. It copies each file into the archive's content store,
recording its namespace, key, size, digest and content type; with the
deploys it copies each kept version's asset index and every content it
names. A file unchanged since the last run (same key, size and ETag) is
carried over without a read; a file larger than 16 MiB is spooled to
`--cache` (or the system's temporary directory) while its digest is
computed. A file deleted between the listing and its read is left out;
any other failure to read one fails the run. `backup prune` keeps every
digest a kept run names. The sweep records and the hourly count of the
running cluster are never copied, nor the markers a deploy of assets
leaves.

**`backup verify` downloads every file** (from 0.18.0) and compares its
content with the digest `backup create` took as it copied it, a part of
at most 16 MiB in memory at a time. That costs the bucket's egress for all of
them: with `--skip-file-bodies` it only checks that each file is there, with
its size, which finds neither a damaged byte nor two files of one size put in
each other's place. `--sample N` reads N objects of each app's files, and
checks the others by size; files of the same content share one object, so it
may count more files than N. The last line and the report say how many were
read.

**The report, `runs/<id>/verified`, is of a full run when `sample` is `null` and
`file_bodies` equals `files`**, with no `refused` and no `verdict`
([an app that is encrypted](#an-app-that-is-encrypted-in-the-bucket)). A run that is refused has its
report replaced by one that says why (`refused`), so an earlier pass, with
`--skip-file-bodies` for example, no longer stands. A verification that could
not reach the archive, or was cut short, changes no report: `at_ms` says when
the one there was made.
Up to 0.17 `verify` never read a file: run it again on an archive you
count on. Assets, whose content it always read, are not concerned.

**Restore checks each file as it copies it.** It checks the digest and opens
each chunk of a sealed file before it completes the write. Into an empty
root a damaged file is refused there, and nothing is lost.
**In place, it reads the files before it removes anything** (from 0.18.0): the
state it replaces may be the only good copy left.

- It reads the files it will restore first. It also opens each sealed file.
  It names any damaged or missing file and stops before it writes or removes anything.
- The undo run then takes no object of the archive at its name. A live file
  whose copy in the archive was not just read, or is damaged, is written there
  again, which also repairs it for the other runs that hold it.
- The command says how many files and MiB it reads, and where it is every 10
  seconds. With `--skip-file-bodies` it still reads headers to find the keys it
  needs. It may only find a damaged chunk once the old state is gone.
- What is left is an object of the backup damaged between this check and the
  copy. Nothing in WasmKeep writes over one with other bytes: only something
  else with a key to the archive could.

It costs at most one more download of the backup's files: files × *t* / 32,
then their size over your bandwidth ([*t*](#how-long-a-restore-takes)).
Where the live files are still those of the backup, reading them spares the
undo run as many uploads. Measured in that case, at 200 ms a request and with
no limit of bandwidth
([`2026-12-22-restore-in-place-files-moto-200ms.csv`](../../bench/results/2026-12-22-restore-in-place-files-moto-200ms.csv)):

| Restored in place | With the check | `--skip-file-bodies` |
| --- | --- | --- |
| 10 actors, 1,000 files of 100 KiB | 82 s | 81 s |
| 10 actors, 10 files of 100 MiB | 79 s | 72 s |

`backup restore` writes the files back after the actors' history and
before the app is opened, under the restored app's new file epoch
(every link issued before the restore is dead), with their content
types; `--deploy backup` writes the assets back with the deploys. It
writes **only the files of the life of each actor that the restored
database names**: files of an earlier or later life of that address (an
actor deleted between its copy and the file listing) and files of an
actor the run holds no database for stay in the archive. The front's
files come back whole. In place, the restore has already removed every
file of the app; an upload through a link issued before it lands where
nothing reads it, and the app's hourly pass removes it.

**A file may be newer than the rows that name it.** Each actor's
database is copied at its own moment, its files later in the same run,
each at the moment it was read: in a restored app a row may name a file
deleted before the listing, or a file may be newer than its row, or
have no row yet. Check a file with `head` before trusting a row that
names it, and run the app's own sweep of pending uploads after a
restore ([a row and its file](../files.md#a-row-and-its-file)). A
restored file has a new `etag` and modified time: an app that stored an
ETag for a conditional write reads it again.

When the selected app version imports `blobs` but the run has no file manifest, `backup restore`
prints a warning to stderr and continues. An empty file manifest is valid
and does not warn.

**A big room may come back with parts that do not agree,** if it was adding or removing an edge while
the backup ran. With classes built with the SDK of 0.20.1 or later the room mends that by itself. With older ones,
if some of its clients cannot join after a restore, or hear nothing, [set its group up
anew](../designing-for-hot-actors.md#when-some-clients-cannot-join-or-hear-nothing). Its history stays.

### An app that is encrypted in the bucket

From 0.22 an app's state can be [encrypted in the bucket](encrypting-an-app.md), and then it
is in its backups too. 0.19 to 0.21 make and verify backups of
such an app, and refuse to restore one. All of these commands take the app's secrets key, the
file `serve --secrets-key` takes: `create` and `restore` replay each actor.

```bash
wasmkeep backup create --bucket s3://live/prod --app acme/shop \
  --to s3://archive/prod --to-env backup.env --secrets-key secrets.key
wasmkeep backup verify --from s3://archive/prod --secrets-key secrets.key
# Open the sealed files too.
wasmkeep backup verify --from s3://archive/prod --deep --secrets-key secrets.key
# Where the key is not at hand: the digests alone.
wasmkeep backup verify --from s3://archive/prod --digests-only
wasmkeep backup restore --from s3://archive/prod --app acme/shop \
  --bucket s3://live/recovery --secrets-key secrets.key
```

**A run opens with the secrets key and nothing else.** It holds the history as
the bucket does, encrypted, and the app's data keys, wrapped under the secrets
key. The live bucket is not needed. **Keep the secrets key away from the archive,
and for as long as the runs made under it**: without it, nothing opens them.

**After a restore of the whole app,** a node may refuse it with `went-back`: the run is from
before a change of the data key, or from before the app was encrypted, and a node that stopped
later still said what it had seen of the app before. A node remembers what others said for as
long as it runs. Start that node again.

**Files keep their stored bytes:** those of an app that
[began encrypted](encrypting-an-app.md#a-new-app-with-its-files) are encrypted in the backup
too, those of any other are not, also where its state is. File names, stored sizes, times
and static assets remain visible. In an app that takes encrypted files only, `create` names one
that is in the clear all the same: something else wrote it, and its nodes refuse it. `restore`
brings it as it is and names it, before it changes anything and at its end.

**A backup from before an app was encrypted** is not restored into one that takes nothing in the
clear. The command says so before it changes anything. Restore it into another prefix.

**`backup verify --deep`** checks every file digest and opens sealed files with
the run's data keys. It checks the name and every chunk. It names a file that
does not open, and one in the clear in an app that takes none.
It gives no verdict, and exits 2, when a file begins as an encrypted one does and the
run does not say how its app was encrypted: it could not open that file. A run made by
0.26 or later says it. Make a new one in place of an older one.
The report gives the number opened in `sealed_files_opened`. Use `--deep`
without `--sample`, `--skip-file-bodies` or `--digests-only`.

**Restore writes the same bytes under a new epoch.** It reads file headers
to find the keys it needs, including keys used only by files. If the target
does not take one of those keys, restore stops before replacing the app and
names a file that needs it. This can happen if the target has a different
key of the same number, or was created again since. Run `verify --deep`
to check all the chunks before a restore.

**Making and checking a run:**

- **Without the key**, or with another, `create` refuses before it writes
  anything, and names the key it needs. With `--all`, one such app stops the
  run: give every app's key (`--secrets-key` is repeatable), or back the apps
  up one by one.
- **`verify` without the key, or with another, gives no verdict** and exits 2,
  as `cluster verify --deep` does, also for an app that has files and no actors. Without one it still checks that every object
  is the one that was archived, by its digest, and that the run has the data key
  of each; a run that fails that is an error (1).
  With `--digests-only` that is all that was asked for: it exits 0, and its
  last line says that nothing was opened or replayed. So does the report
  (`runs/<id>/verified`): `verdict` is `digests only`, `digests_only` counts
  the actors not opened, and `checked` leaves them out. Without a verdict, the
  report of an earlier verification stands. A run of an app that is not
  encrypted is verified in full, with that flag too.
- **An encrypted object that nothing accounts for ends the run**: its data key
  is gone, or what says that the app is encrypted is. No run is completed, and
  `latest` stays. This holds for files too, and for objects that an earlier run archived
  and this one does not read again. The error names the data key, and the file that needs it.
  Bring the key back from an earlier backup, or delete that file: nothing else opens it.
  A restore in place stops there too, since the backup it makes of the live app first could
  not be opened: delete that file and run the restore again, or restore into an empty prefix. An object that is damaged fails its actor, as in any
  app.
- **The credentials for the live bucket** need GET and LIST on
  `formats/<tenant>/<app>/state-keys/` too. Without them an app that is not
  encrypted is backed up as before, with a warning. Of one that is, by its
  upgrade floor or an object of its history, no backup is made: it would lack the
  data keys. Any other failure to read there is an error.

**Restoring one:**

- **The credentials for the target** need GET, LIST and PUT on
  `formats/<tenant>/<app>/`. Where they may not read `state-keys/`, an app that was
  never encrypted is restored as before, with a warning. A restore of an encrypted
  run, or into an app that is encrypted or that nobody can tell of, is refused, and
  the missing right is named.
- **Into a place where the app is new,** the restore enables the recorded-head format
  (`wasmkeep app format`), for good: an encrypted app needs it, and had it where the backup was
  made. `--abort` leaves the setting. In place it changes nothing: there the app has what it had.
- **The app comes back encrypted**, whatever `--deploy` says. Its data keys are
  written before any of its history, wrapped under the key given with
  `--secrets-key`: the one that the target's nodes hold.
- **Into another cluster, with another secrets key**, give the backup's as well:
  `--secrets-key target.key --from-secrets-key secrets.key`. Under another
  prefix, in another bucket or at another endpoint, the copy also gets a data key
  of its own, so that what it writes from then on does not open in the app it was
  made from.
- **One address, bucket and prefix is one place.** If you reach two stores through
  the same address, a tunnel to `localhost` for example, a restore into the second
  is taken for one into the first, and gets no data key of its own. Give the second
  another address. The output says which it is: a copy, or the place where the
  backup was made.
- **A data key that leaked must be retired in each copy too.** Retiring it in the
  app does not reach them. Change the data key of each copy and finish that change
  there, or delete the copy.
- **A copy can be refreshed from its app** as often as you like, a staging copy
  for example: in place, or into its empty root once it is deleted. Both may have
  changed their data keys since. The copy keeps its own keys, so its undo run and
  its older backups still restore. What does not open under them is encrypted
  again as it is written: the output says how many objects. That takes no request
  more. It takes the processor about 1 second per GiB on one machine (a Ryzen 9
  7950X, 61 ms for an object of 64 MiB, 3 µs for one of 1 KiB:
  [`2026-12-23-restore-sealed-again-step.csv`](../../bench/results/2026-12-23-restore-sealed-again-step.csv)).
  Of a whole restore in memory, where no request hides it, that was under 1 % for
  10,000 small objects and 1.6 % for 8 databases of 64 MiB
  ([`2026-12-23-restore-sealed-again.csv`](../../bench/results/2026-12-23-restore-sealed-again.csv)).
- **In place**, `--secrets-key` is needed as soon as the target is encrypted,
  for a run that is not too: the state it replaces is backed up first. An app
  that was not encrypted is from then on, and neither `--abort` nor the undo run
  changes that. The command says so before it starts.
- **A backup from before the app was encrypted** can be restored over it while
  the app still reads plain history. What it brings is **not encrypted** until it
  is converted, and the output says how many objects that is. Once the app takes only
  encrypted history (`sealed-only`), such a run is refused: restore it into
  another prefix, and encrypt the app there.
- **A `sealed-only` app restored in place into one that was not** is `sealed`
  afterwards: plain history is read again, since the undo run may hold some.
  The output says so, and gives the command that ends it.
- **An app whose files are all encrypted, restored in place over one that has a file in
  the clear**, is refused: the app would take no such file from then on, so the undo backup
  could not be restored. The state is still there. End it with `--abort`, and restore
  into another prefix.
- **A backup from before a data key was changed**: what is encrypted under a
  number that the app no longer takes is encrypted again as it is written.
  If that key had leaked, whoever held it could have put objects in the archive
  that open as well as the real ones; the command says when it relies on that.
- **A backup from before the secrets key was changed** is restored over the same
  app with the new key alone, by the data keys that the app still has. Anywhere
  else, and for `verify`, it takes the old one (`--from-secrets-key`).
- **Refused, before anything is written**: a key that does not open the run or
  the target; a target whose data keys or `state-keys/current` are missing
  or damaged; a target that cannot be at the release that reads encrypted history;
  a secrets key that `secrets rotate-key --finish` gave up for the target. That
  last one is known only where it ran: an app that is not encrypted yet, or is new,
  has no such mark, so check that the key you give is one that your nodes hold.
- **What a run cannot bring back**: history or a file whose data key is gone from the
  bucket before the run was made (no run is completed then), and anything at all
  once the secrets key is lost.
- `actor restore --from` takes the same two flags. It writes an actor of an
  encrypted run only into an app that is encrypted.

**On this machine**, no database of the app is left once the command ends.
`--cache` keeps the encrypted objects only, and drops the databases it held from
before. While an actor is replayed, its database is in the clear in the
system's directory for temporary files (`TMPDIR`), for this account alone. It
goes when the command ends, fails or is stopped with Ctrl-C or SIGTERM. After
SIGKILL or a power cut it stays until the next `backup create`, `verify` or
`restore`, or `actor restore`, with the same `TMPDIR`: put that on a disk that is
encrypted, or in memory. **`TMPDIR` must be local to this machine.** File locks tell a command
that runs from one that was killed: where there are none, a warning says that
nothing is swept, and machines that share a directory whose locks do not reach
between them could remove each other's files.

**What was copied before the app was encrypted stays plain**: older runs, and
the plain objects in an older `--cache`. Delete both once you no longer need
them.

## Prune an online archive

```bash
wasmkeep backup prune --from s3://archive/prod --keep-runs 7
```

Run with the archive account's `AWS_*` settings. Prune opens only the
archive. It needs LIST, GET, PUT and DELETE there. It writes no operator
history and needs no app credentials.

`--from` is the prefix that `backup create --to` was given. Without `latest` or
a run there, or with an object under `runs/` or `data/` that no backup writes,
prune names what it found, and removes and writes nothing. So do not put one
archive into a folder `data` or `runs` of another.
A folder under `runs/` whose names could be those of a run goes only if its
`started` or `complete` names that run, as a backup writes them. Prune says which
other folders it leaves alone.

The retention rule keeps the newest N complete runs by run ID (UTC start time,
with the random suffix breaking ties). It also always keeps `latest`, complete
runs whose `started` object is at most 24 hours old, and runs pinned by
`before-restore/<nonce>` undo labels or `restoring/<run>` archive pins.
`--keep-runs 0` is allowed; these protections still apply. Age uses object-store
modification timestamps against the CLI clock; keep that clock synchronized.

Prune refuses while an incomplete run's `started` object is at most 24 hours
old. Older incomplete runs are abandoned; create refuses to publish after
24 hours. Before deleting, prune validates all kept complete manifests and
builds their combined content references, including deploys, secrets and all
apps. It removes discarded runs' `complete` and `verified` first, their other
metadata next, and `started` last. Only unreferenced `data/` objects older than
24 hours are collected. Shared content survives for every kept run.

Prune writes a permanent `prunes/<nonce>` marker before scanning. After requests
have drained, `prune-done/<nonce>` closes the marker, including a refused pass.
Create checks these markers before starting and before publishing; an intervening
prune makes it refuse completion. Create publication and prune deletion also
share a conditional `prune-lock`, protecting the `complete` to `latest` gap.
Never delete prune markers or completion records: they prevent a create spanning
an entire prune from missing it.

An error is safe to retry: prune recomputes references rather than replaying an
old deletion plan. A killed process or an uncertain lock response can leave
`prune-lock` held. Stop the old CLI, wait at least 40 seconds for pending
requests, remove **only** `prune-lock`, then rerun prune. A competing CLI must
never clear a live lock. Ordinary returned errors attempt to release it.

Whole-app restore and backup-backed actor restore write an archive pin
before reading a run or changing the target. This requires archive PUT access.
Undo backups are pinned before publication, closing the gap before the undo
label is written. Pins and undo labels have no automatic expiry, including after
success, abort or failure; this deliberately favors recovery over reclamation.
Do not remove them while any restore or its `restoring` target fence can still
refer to the run. A destination-only
pruner cannot discover fences in arbitrary live buckets.

## Restore an online archive

`backup restore`, including `--resume` and `--abort`, writes
[operator history](changes.md) in the target bucket. Grant the
[history right](buckets.md#change-history) there.

**Start every node of a test copy with `--no-alarms`.** Both copies
can fire a restored alarm. A pending manual run waits with the flag and
`app jobs run` refuses new requests. Ordinary requests still run.
The same scheduled date has the same `run_id` in both copies of the
same app and job. Use it as the provider's idempotency key.

If a renamed copy reports that a scheduler row belongs to another app,
check the destination. On the copy, use `wasmkeep actor delete _jobs/NAME`,
then deploy again. This loses the job's history, pause and request IDs.

Stop the selected app's nodes first; other apps can keep running. Restore
always verifies the entire selected run, even if a sampled verification
previously passed. Partial or corrupt runs and tombstoned apps are refused.

```bash
wasmkeep backup restore --from s3://archive/prod --run RUN_ID \
  --app acme/shop --bucket s3://live/recovery
# Replace existing state, keeping the current code and secrets:
wasmkeep backup restore --from s3://archive/prod --run RUN_ID \
  --app acme/shop --bucket s3://live/prod --in-place
```

Without `--in-place`, the app's state root must be empty. Deploy and sealed
secrets default to `--deploy backup`; in place they default to `--deploy keep`.
Either choice can be explicit. Keeping a deploy requires an existing current
version. Secrets sealed for a different prefix need `wasmkeep secrets reset`.
The implicit `default/default` app is refused because its nodes do not follow
deploy checks. The archive and target must have disjoint bucket/prefix locations.
Both use the `AWS_*` environment, unless `--from-env` gives the archive its own
(below).

`--force` permits a partial undo backup, with an explicit
warning naming every actor the undo cannot recover. It never permits a live
app node, a tombstone, or a partial selected run (except the pinned partial
undo run, again requiring `--force`).

The command creates `apps/<tenant>/<app>/restoring` before changing state.
Nodes refuse it on start and stop at their next deploy check. A unique
`restored` marker invalidates their old local files, including actors absent
from the backup. Expired node leases are fenced. Before writing history the
command waits only for writes an old holder of the app may still land (the
quiet wait, below). It rebuilds generation floors and the alarm index, then
installs versions and current pointers, and removes `restoring` last.

### An archive in another account, region or endpoint

`--from-env FILE` opens the archive with the settings in `FILE`,
and the target with the `AWS_*` environment:

```bash
# The environment holds the target's AWS_* settings.
wasmkeep backup restore --from s3://archive/prod --from-env backup.env \
  --run RUN_ID --app acme/shop --bucket s3://live/recovery
```

- **The file is the one `backup create --to-env` reads**, in the same format
  and with the same refusals: bucket overrides, virtual-hosted-style settings,
  bucket-hosted endpoints, and overlapping prefixes with the same bucket name.
  An endpoint of either side that names the other side's bucket is refused too.
  No `AWS_*` variable of the environment applies to the archive: put its
  region, endpoint and keys in the file.
- **The archive's key needs LIST, GET and PUT.** The restore writes its pin
  there (`restoring/<run>`), and with `--in-place` the undo run and its label
  (`before-restore/<operation-id>`). It needs no DELETE. If the upload of a
  file over 16 MiB to the undo run fails, the restore also asks to abort that
  multipart upload (`s3:AbortMultipartUpload`); where the key may not, the
  parts stay until a lifecycle rule of the bucket removes them. Everything else
  is written to the target, with the environment's key.
- **Give the same file again** with `--resume`, on a retry, and to restore the
  undo run: that run is in the archive. The keys in it may have changed, the
  endpoint not: the restore's journal records it (no credential), and a retry
  that opens the archive at another one is refused before it writes anything,
  even if a bucket of the same name there holds a copy. A restore begun without
  the flag goes on without it. An older `wasmkeep` refuses to resume one begun
  with it. `--abort` sends the archive no request, so it works with the file or
  without it.
- **Keep the file private**: `chmod 600`. One that others can open is read,
  with a warning (from 0.18). It may be 1 MiB at most.
- **An error in the file names its line** (`backup.env:3: ...`), and never
  repeats any part of it.
- `backup list`, `verify` and `prune` open the archive alone: run them with its
  settings in the environment. `actor restore --from` takes the same
  `--from-env` ([one actor](../actor-data-access.md#restore-one-actor-while-its-cluster-runs)).

### An archive copied under another prefix

A run records the keys of its own chunks with the prefix it was written under
(`fleet/runs/<id>/actors/00000000` for an archive at `s3://archive/fleet`).
A copy of the archive under another prefix, or at the root of a
bucket, is read all the same: each recorded key is read at its place in the
copy, never at the recorded one, with the same digest and membership checks.
All of a run's keys must name one prefix. `list`, `verify`, `restore`, `create`,
`prune` and an actor restore accept such a copy.

Copy the whole archive prefix (`data/`, `runs/`, `latest` and the pins), then
run `backup verify` on the copy. Ages count from the copy: `prune` on it keeps every complete run for 24
hours, and is refused for as long if the copy holds an incomplete one.

### The upgrade floor and the deploy's format

A restore is checked like a deploy, before it writes anything in the target
([ADR 0043](../adr/0043-rolling-upgrades.md), section 3, "A restore"):

- **The restored app keeps its floor.** The target ends on the higher of its
  own floor and the one in the backup. The floor is only ever raised: a
  restore into the prefix the backup came from changes nothing, and a restore
  into another prefix creates the floor there. With `--deploy keep` too: the
  floor goes with the state.
- **The floor is the app's own.** It is raised whatever the nodes of other
  apps under the target prefix run. The restore warns, naming them, when such
  a live node is older than the floor: it keeps serving its own app and cannot
  start into the restored one. Start the restored app on nodes of the floor's
  version or later.
- **The app's own older nodes must be stopped for sure.** Before it raises the
  floor, the restore lists the app's registered nodes, as `finalize` does. An
  older one whose lease is neither released nor fenced for long enough refuses
  the restore, before any write: stop it and run `wasmkeep cluster fence <id>`
  (for a heartbeat from before node leases, `wasmkeep cluster forget <id>`).
  Older nodes that are stopped for sure are named; they cannot come back on
  their version.
- **Not with an older `wasmkeep`.** A `wasmkeep` older than the floor in the
  backup, or than the target's, is refused.
- **Every version it installs goes through the deploy's gate**: the current
  version's manifest and each kept one's. A version with `apart-from` or
  `spread` (manifest format 8) needs the floor at 0.9, which the backup of
  such an app carries.
- **Scheduled jobs stay with their version.** Backup copies the zone rules
  inside [manifest 11](../adr/0062-scheduled-jobs-in-a-version.md).
  Prune keeps them with every retained version. To install or keep a
  version with jobs, check the [scheduled job requirements](../scheduled-jobs.md).
  The chosen deploy must cover the restored scheduler's sequence.
- **A backup without a floor** (made by 0.8, or of an app never finalized)
  restores as before, and no floor is written. One exception: if it holds a
  version in manifest format 8 (its floor record was missing when the run was
  made) and the target has no floor that allows it, the restore creates the
  floor a first deploy would, for a target app that is new (no deploy, no
  registered node, and no older node live under the prefix). Otherwise it is
  refused, and says to finalize the target first or to restore with `--deploy
  keep`.

The floor is written after the undo backup and before any state is removed or
copied. The app's nodes are listed again after it, on every run, a retry
included: an older node of the app that is live, or not stopped for sure,
stops the restore there. Stop and fence it as above, then run the restore
again. The floor stays if the restore fails later or is cancelled with
`--abort`: cancelling does not bring back a lower floor, so the target app's
own stopped nodes of an older version still cannot start. Only upgrading them
does.

### What the restore waits for

Neither wait is a fixed time. Each lasts as long as the cluster's own records
leave a write that may still land, and no longer.

**The quiet wait**, before the restore removes or writes any state. It guards
against a write that an old holder of the app sent before it stopped, such as
an upload in flight on a node that crashed or froze, landing after the restore
cleared or copied the state. The command first fences every expired `live`
lease of the app, then lists `nodes/` and reads the node lease of each of the
app's nodes. It measures every time on the bucket's clock, from the
`Last-Modified` stamps of these objects and of the lock that it holds, never
from a node's clock or the operator's. By the same clock it tells, from the
lock on, which nodes still run (from 0.26.1; before, by the operator's, and on a
machine more than a few seconds ahead a node that ran passed for stopped):

- **No node of the app has a node lease here** (a restore into a fresh prefix,
  as the drill does): no wait. A node acquires an actor only after its node
  lease's first `live` write landed and a check sent after that write found no
  `restoring` fence (ADR 0020, ADR 0028 section 5), and it checks again after
  any lapse of its lease. A node that never saw the fence is therefore in that
  listing.
- **A node of the app stopped, crashed or was fenced**: the command waits
  until 41 seconds after the bucket stored the newest write of its node lease
  object, whether that write was the node's last `live` renewal, its release,
  or a fence. That is `LATE_WRITES` (40 seconds), plus one second because S3
  stamps whole seconds. A node acts at most `ttl - safety` (8 seconds) after
  the last of its lease writes that landed, since its validity counts from that
  write's send on its own clock. This assumes only that clocks run at the same
  rate, not that they agree. A frozen node that wakes later finds its lease
  expired on its own clock and writes nothing. A node whose lease was stored
  long ago has nothing left to wait for.
- **The listing proves nothing**: an object under `nodes/` this version cannot
  read, a heartbeat that names no app (the oldest format), a node of the app
  without a node lease, or `--force`. The command
  then also waits 41 seconds after the bucket stored the restore fence, and checks the nodes again.

After the wait the command lists `nodes/` again. If one of those objects
changed (a node of the app wrote its lease meanwhile, so it is still acting),
it waits again from that write. After three such rounds it refuses, leaving
the fence for a retry once that node is stopped.

`LATE_WRITES` is how long after a node's last lease write one of its requests may
still land. With the default timings a node acts for at most 9 of those seconds, so a
request that it had sent has at least 31 seconds left to arrive.

- **From 0.19, a node sends nothing of an actor's history once its lease ended:** a
  segment, a snapshot, or a delete of either. A request under way is given up
  there, the repeats of the bucket's S3 client included, and a node that was frozen
  sends none when it wakes. What is left is a request that had already left the
  process: the machine's network stack goes on sending what a closed connection had
  taken, and a proxy may hold a request. The 31 seconds are for that, and nothing
  enforces them.
- **A node of 0.18 goes on with an upload** for up to 20 seconds and one more per
  megabyte from when it began, whatever its lease says. So one of more than about
  10 MB can still be *sent* after the wait: the first snapshot of an actor, or the one
  after a delete, takes up to 17 minutes for a database of 1 GiB. If such a node lost
  the bucket or was stopped with a kill, and served large databases, wait that long
  before you restore.
- **Other writes** (an ownership record, a node's heartbeat) are bounded by the
  client alone, which `wasmkeep serve` builds with `object_store`'s default retries (up
  to 10 within 3 minutes) on a 5xx, 429 or 408 answer.

`app delete --recreate` and the abort path's fixed waits rely on the same bound.

**The settle before the lock's release**, after `restoring` is removed or the
restore failed. It guards against a request of this restore that got no
answer (a timeout, a connection error, a 5xx, 408 or 429 status, or a request
cut short) landing later. A late deletion of `restoring`, for example, could
otherwise remove the fence of the next restore. From 0.18.0, a restore
also settles before it removes `restoring`, so that a write of its own cannot
land on what a node has written since, and one in place settles between
removing the old state and writing the new, so that a late deletion cannot
take an object just written. Each waits up to 40 seconds, and only after a
request that got no answer. The command records every
mutating HTTP attempt to the target and archive buckets, including the retries
the S3 client makes on its own. An answered request was applied or refused, so
it cannot land later. If every one was answered, the lock is released at once.
Otherwise the lock is held until 40 seconds after the last unanswered request
ended. A restore that ends this way says so on stderr.

A restore into an empty root of a stopped cluster therefore runs for as long
as its copy and verification take.
A restore right after the app's nodes stopped still waits up to 41 seconds
after the bucket stored their last lease write. `--abort` keeps its two fixed 40
second waits, below, and from 0.18.0 settles before it removes `restoring`, as
a restore does.

### How long a restore takes

From 0.18.0 a restore keeps up to 32 requests in flight, to the archive and the
target together, its undo run included; before, it sent one at a time. Measured
on one machine against moto, with 200 ms added to every request (what a PUT to
a bucket in another region can take), 0.17.6 and 0.18.0 restoring the same app
([`bench/results/2026-12-22-backup-restore-moto-200ms.csv`](../../bench/results/2026-12-22-backup-restore-moto-200ms.csv),
made by `bench/restore.py`):

| Restored | Objects | 0.17.6 | 0.18.0 |
| --- | --- | --- | --- |
| 57 actors of 3 objects | 171 | 4 min 25 s | 26 s |
| One actor with a history of 1,000 objects | 1,000 | 20 min 38 s | 48 s |
| 1,000 actors of one object | 1,000 | 30 min 47 s | 60 s |
| 10,000 actors of one object | 10,000 | about 5 h (*) | 6 min 47 s |
| 200 actors of one object, in place | 200 | 15 min 31 s | 55 s |
| 24 databases of 40 MiB | 24 | 2 min 17 s | 1 min 32 s |
| 6 databases of 300 MiB | 6 | 2 min 33 s | 2 min 22 s |

(*) Not timed: the 90,000 requests it sends one after the other, counted, at
200 ms each. Both versions wrote the same objects, byte for byte, apart from
the restore's own ID.

**The gain is in the number of objects, not in their size.** Many actors, or a
long history, restore many times faster. Large databases do not: one over 32
MiB travels alone and is verified alone, so a few very large databases take as
long as before.

**Rule of thumb**, with *t* the time your bucket takes to answer one small
request:

> 100 × *t*, then (4 × objects + 2 × actors) × *t* / 32

At 200 ms, that is 20 s, then 25 s for each 1,000 objects and 12 s for each
1,000 actors: a little over an hour for 100,000 actors of one object (a run
that size was not measured). The first part
is what the restore does in a fixed order, a request at a time, whatever the
size of the app: its fence, its checks of the app's nodes and its floors. The
second is each object read from the archive to verify the run, copied, and read
back from the target. Add the size of the databases over your bandwidth, four
times (three downloads and an upload), and the quiet wait above if the app's
nodes have just stopped.

**In place** takes longer: the state being replaced is backed up and verified
first, then removed. The table's in-place row replaces as much as it restores.

- **Where it is** goes to stderr every 10 seconds: the step, and how many
  actors and objects of it are done. A restore shorter than that says nothing
  more than before, and stdout has not changed. `2>/dev/null` hides it, with
  the warnings.
- **Memory and scratch space are bounded, above what one at a time needs.** At
  most 32 MiB of objects travel at once, and a larger object travels alone.
  Measured at the peak: 24 MiB of memory for the 10,000 actors, 119 MiB for the
  24 databases of 40 MiB (94 MiB with 0.17.6), and 623 MiB for databases of
  300 MiB, as with 0.17.6: about twice the largest object, so some 4 GiB for
  one of 2 GiB. The scratch directory (`TMPDIR`) holds up to 128 MiB of
  archived objects and 64 MiB of replayed databases, counted at their full
  size, or one larger actor alone. Leave it 200 MiB more than 0.17.6 needed: two
  copies of the largest database, and its history.
- **On a slow link it goes back to one object at a time.** The S3 client gives
  one `PUT` 30 seconds. When one runs out of time, the restore sends it again
  with no other object in flight, and sends the next ones fewer at a time until
  it ends. What 0.17.6 could restore over a link, 0.18.0 can. The limit that
  remains is the same: the largest object must pass in 30 seconds, so 2.3
  Mbit/s for 8 MiB and 85 Mbit/s for 300 MiB (a file over 16 MiB goes in parts
  of 16 MiB: 4.5 Mbit/s).
- **A bucket that throttles** (503 `SlowDown`, or 429) is sent half as many
  requests at once, at most once a second and down to one, then one more at a
  time as they succeed. The pace is one for both buckets: a slow archive slows
  the writes to the target too. The line on stderr says so. There is no option
  to set: if you see it often, the restore is already going as fast as it can.
- **A failure stops it as before.** No new request starts, those in flight are
  waited for, and the same command resumes. While an actor is being copied, a
  copy cut short is never a readable older state of it: the object its history
  starts from is written last.

**`backup verify` and `actor restore --from`** read the archive the same way
from 0.18.0, within the same limits, and say every 10 seconds where they are.
Measured as above
([`2026-12-22-backup-verify-actor-restore-moto-200ms.csv`](../../bench/results/2026-12-22-backup-verify-actor-restore-moto-200ms.csv)):

| Command | Archive | 0.17.6 | 0.18.0 |
| --- | --- | --- | --- |
| `backup verify` | 57 actors of 3 objects | 1 min 58 s | 4 s |
| | One actor of 1,000 objects | 10 min 13 s | 9 s |
| | 1,000 actors of one object | 13 min 37 s | 15 s |
| | 10,000 actors of one object | not measured | 2 min 11 s |
| | 6 databases of 300 MiB | 1 min 30 s | 1 min 35 s |
| `actor restore --from`, until it filed its request | 1,000 actors of one object | 3 min 30 s | 13 s |
| | 10,000 actors of one object | 33 min 58 s | 1 min 10 s |

`verify` takes about (objects + actors) × *t* / 32. An actor restore reads the
whole run's index, one request for each actor of the run, since nothing in it
says where an actor is: about actors × *t* / 32, then the actor's own objects.

In place, a verified backup of the old state is made first; `--force` may
accept failed actors only in this undo backup. All successfully copied actors
and the deploy metadata are still verified. Scheduled `backup create` refuses
while `restoring` exists and detects changes to `restored` across its copy.
**Do not restore from a backup that a `wasmkeep` of 0.18.5 or older made while a
restore in place of the same app was beginning:** it can lack actors, and
`backup verify` does not find it. Make a new one. What counts is the version of the
command that *makes* the backup: upgrade the machine that runs a scheduled
`backup create`, also when the nodes and the command that restores are newer.
Only the internal undo creator may read through its own exact restore fence.
The archive's `before-restore/<operation-id>` object names its run; the
restore journal also records `before_restore`. Restore that run to undo.
Before opening the fence, restore lists each target actor, plans its actual
head and replays it to compare its position and database checksum with the
manifest. Extra actors and unexpected higher generations retain the fence.
Generation floors for old actors are journaled before deletion, including
actors absent from the selected run.

After an error, rerun with the same options; the journal pins the run even
if `latest` moved. A process killed while holding
`apps/<tenant>/<app>/restore-lock` requires an operator to confirm that the
old restore process is stopped, wait at least 40 seconds for its outstanding
requests, delete **only that lock**, and rerun. From 0.26.1, `state seal
--finish` and `state rotate-key --finish` take the same lock for a moment, and
nobody has to clear theirs: a restore waits for it, for a minute at most if the
command was killed. An unlocked lock record is
reused conditionally. Ordinary exits hold the lock for 40 seconds after a
request that got no answer, and release it at once when every request was
answered (above), so a late deletion cannot remove a later restore fence. If
`restoring` is already absent, the restore finished; clear an orphaned lock
without repeating the restore.
Do not remove `restoring` to expose incomplete state. The journal remains
through interrupted clearing and copying. Serialize restore, app deletion,
deploy, secrets updates and archive maintenance; concurrent operator mutations
are not a supported workflow. Archive write access is needed to create and
label the undo run; resume and undo after prepare verify the archive with read-only access. The standalone
`backup verify` command still writes its verification report.

### Recovery by phase

**Never use `--abort` on a restore begun with `--in-place`, if the app uses
[files](../files.md), with a version from 0.6.0 to 0.17.6.** The app comes back
without any of its files, and its nodes later delete them
([#961](https://github.com/WasmKeep/wasmkeep/issues/961)). Finish the restore
instead, then restore its undo run, as below. If you have aborted one, stop the
app's nodes and follow the issue: it has the ways to get the files back.

**From 0.18.0 an abort leaves the app its files. Abort a restore in place with
0.18.0 or later only:** an older command loses them even of a restore that
0.18.0 began. 0.18.0 refuses to abort a restore that an older version began if
files would be lost: finish it, then restore its undo run.

After an older abort, putting the `restored` marker back, as the issue says, is
the cheapest way and an exact one, until a node of the app has run for about an
hour. A node that is already running keeps answering that the files are missing
until it is started again, and what it wrote in the meantime goes at the next
hourly deletion.

Read `apps/<tenant>/<app>/restoring` to identify `phase`, `run` and
`before_restore`. Keep nodes stopped. Resolve an orphaned lock as described
above before any recovery command.

| Phase | Supported recovery |
| --- | --- |
| No journal | No restore is pending, or it finished. Inspect state before starting a new operation. Clear only an orphaned lock after stopping its holder and waiting 40 seconds. |
| `prepare` | Original state has not been cleared. Retry the original options after fixing archive permissions/corrupt actors, optionally `--force` for explicitly accepted missing undo coverage. Or run `backup restore --abort --from ARCHIVE --bucket TARGET --app TENANT/APP`; it needs no archive reads or writes and keeps original bucket state, **except that, before 0.18.0, an app loses its files if the restore is in place** (above). For an empty-root restore it instead cleans partial state and restored deploy/secrets, as in later phases. |
| `clear` | For an empty-root restore, run `backup restore --abort --from ARCHIVE --bucket TARGET --app TENANT/APP` to return to an empty state root. For an in-place restore, state may be partly deleted. Retry the original options, or restore the pinned `before_restore` run with `--in-place --deploy backup`. The fence stays closed. |
| `copy` | State or deploy may be partial, including conflicting stray keys. An empty-root restore can always use `--abort`, even if its archive run is lost; it has no undo run. For an in-place restore, abort is refused. Retry after repairing a transient error, or select the pinned undo run as below. Undo returns the journal to `clear`, removes failed-copy state and deploy payloads, preserves generation floors, and copies the undo under the same fence. |
| `abort` | Empty-root cleanup was interrupted. Rerun `--abort`; normal resume is refused. Cleanup is idempotent and the fence remains until it completes. Afterwards `--resume` with that operation ID fails and says that it was aborted. |
| Undo `clear` / `copy` | Rerun the exact undo options. The undo has an operation ID of its own from 0.26.1; `--resume` with the ID of the restore that it undoes fails and names it. The journal now pins the undo run and resumes that operation. Partial undo again requires `--force`; actors not covered remain absent. |

```bash
wasmkeep backup restore --from s3://archive/prod --bucket s3://live/prod \
  --app acme/shop --run BEFORE_RESTORE_RUN_ID --in-place --deploy backup
```

Only the journal's pinned undo run may replace an unfinished restore; an
unrelated run is refused. An empty-root restore has no undo backup: repair
its archive/conflicting objects to resume, or use `--abort` before the fence
opens. Abort uses the mode recorded in the journal, regardless of the supplied
`--in-place` flag. Under the exclusive restore lock it waits 40 seconds and
checks for live nodes again before deleting the selected `state/<tenant>/<app>/`
contents and, for `--deploy backup`, its deploy and secrets. `--deploy keep`
preserves the existing deploy and secrets. The `restored` cache invalidation
marker and app lifecycle markers remain. It removes `restoring` last, once no
deletion it sent can land late on what a node writes next, and holds
the lock for another 40 seconds before release. No archive access is needed.
After the fence opens, abort is no longer available: it says that no
restore is in progress, and changes nothing. Never expose
partly copied state by deleting `restoring`. If an in-place undo archive is
unavailable after clearing, restore its access or recover the missing archive
objects first; neither `--abort` nor `--force` can reconstruct missing data.

Each actor returns to its own backed-up moment. Due alarms may fire again;
external effects can repeat, sockets reconnect, and old operator intents and
ownership records are not restored. A restore drill is still required to
validate your infrastructure and operational procedure.

To look at a restored copy without running the app's side effects a second
time, start its node with `wasmkeep serve --no-alarms`. Such a node serves
requests but never fires an actor's alarm (no timer delivery, no sweep of the
bucket's alarm index); the alarms stay recorded and pending, and a node started
without the flag fires them later. The drill
(`scripts/drills/backup-restore.sh`) starts its throwaway restored node this
way. An alarm a request on that node sets is also left pending.

### A sharded key-value store: hold, then `check`

A sharded map (`kv::Client::on_map`, preview) is several actors: its shards, its keeper and its
directory. A restore puts each back at its own moment, and a split or a merge moves rows between them.
So after a restore, of one of them or of the whole app, an operator brings them together again. After a restore of the whole
app every map needs it, also if no change was under way (one of the Rust classes says `unconfirmed`), and from 0.20 `backup restore` names the maps at its end. **What to do
depends on the classes that the map's shards and directory are built with:**

| The map's classes | |
| --- | --- |
| Rust, SDK of 0.19 or later | [the steps below](#with-the-rust-classes-of-019): a part that was put back knows it, and serves nothing until the map names it |
| TypeScript, or Rust before 0.19 | [the older procedure](#with-classes-in-typescript-or-an-sdk-before-019): nothing but your care protects the rows |

**Who checks and repairs it:** from 0.20 the map's [operator](../kv-and-queues.md#the-operator-of-a-map), a component of
the release that an app in any language calls, for a map of SDK 0.19 or later. The calls below are its own; its advice
names Rust's, where `Admin::repair(7)` is `operator.repair(7)`. **Never both on one map:** the operator, and `check` and
`repair` of an SDK in the app. An app that is built with 0.19 repairs in the order of 0.19, and does not read all that the
keeper says: its `check` can be clean although a part was put back, and its `repair` then confirms nothing.

#### With the Rust classes of 0.19

**From 0.21, one command does all of it once the restore is done,** for every map of the app or those that you name:

```bash
wasmkeep map repair acme/shop --bucket s3://live/prod          # what it would do
wasmkeep map repair acme/shop --bucket s3://live/prod --yes
```

First it asks each map's operator: **a map that is clean and open is left alone,** and with none left nothing is
deployed. It deploys the hold for the others (nothing else of the app changes), waits until every node says that
nothing from before the hold runs there, and 31 s more: so a call from before cannot arrive in the middle of a repair, nor a
change that the repair has cancelled. Then it has the operator of each map repair it, lifts the hold
of those that are clean with one more deploy, and checks them again. **A held map answers `503` to its clients** from
the first deploy to the last, about a minute if nothing is wrong. Its last lines say how each map came out and which
are still held. Exit code 0: all are clean and open; 2: one is not.

- **It stops at rows that a map would leave behind,** does nothing to them, and writes the list to a file. The other
  maps go on. Compare those rows ([how](#when-a-repair-stops-with-a-list)), then run it again with `--accept FILE`: it
  goes on with exactly that list. It never deletes rows set aside, and puts no part back or forward: its last lines
  say what to run.
- **It lifts only the hold that it set.** If you set the hold yourself, for example before `actor restore`, it repairs the
  map and leaves the lift to you. One case it cannot tell: you lift its hold by hand after it stopped, and hold the same
  map yourself before it runs again. It takes that hold for its own, and lifts it once the map is clean.
- **It needs** the map's operator deployed with the app, and every node at 0.21 or later. With `OPERATOR_CALLERS` set, add
  `_command` to it. A node that is silent, and not known to have stopped, keeps it waiting: it could still run an actor
  without the hold. Another live node mostly fences it within seconds. Its first lines name that node, and the command to type once you know that the node is gone
  (`wasmkeep cluster fence NODE`). Or start it again.
- **After a restore of the whole app** run it before you start the nodes. It holds the maps, says when to start them, and
  goes on by itself.
- **You can stop it at any time (Ctrl-C).** What is held stays held, and its last lines say which maps and what to do:
  mostly to run it again. The next run repairs them and lifts the hold that the one before had set. After a run that
  was killed, `--take-over`.
- **Deploy nothing meanwhile,** and put nothing back. It stops at another deploy, with the maps held. A map that is not
  clean once it is open, for example since a part was put back just then, is held again and repaired once more; if
  that does not help it stays held.
- Maps with classes in TypeScript, or of an SDK before 0.19, it names and leaves alone:
  [the older procedure](#with-classes-in-typescript-or-an-sdk-before-019).

The same by hand, or with 0.20:

1. **Hold the map.** Deploy the shard class with the configuration value
   `WASMKEEP_SHARD_HOLD` naming the map (map names separated by commas, or
   `*` for every map of the class), in the deployed configuration
   (`wasmkeep deploy --config kv=hold.env`), never in one node's `--env`
   file: a node without it would serve. While it is set, every shard of
   the map answers `503` with a body starting `held` to requests for keys
   and listings (a client reports it as refused, and does not wait it
   out), refuses `start` and `cancel`, and its alarm takes no step of a
   change and deletes nothing, but for a move `repair` started. `status`,
   `check`, `repair` and the calls of a change between shards are still
   served.

   **If the app has a project file, set the hold there:** `config = "hold.env"` under `[classes.kv]`. A deploy that
   does not name the hold is refused from 0.20, and changes nothing. **0.20.0 did not look at each map:** with two held, a
   file that names one lifted the other. **Before 0.20 it lifts the hold:** a deploy from
   `wasmkeep.toml` takes away what the file does not name, also a hold that was set with `--no-project --config`, and
   the shards then take writes in the middle of a repair. So set it in the file, or stop every automatic deploy until
   the map is clean and the hold is lifted.

   Wait 31 s after the deploy, also before a `repair` without a restore.
   With 0.20.1, a `repair` sooner than that can leave a range that clients find nowhere: a change that it
   cancelled reaches the map late, and the map then names a shard that does not serve the range. **No row is lost:** the
   shard from before has them all. `check` says `unnamed N RANGE` beside `aside M RANGE`. Hold the map, wait 31 s, run
   `check` **again under the hold**, and do what it says then: export, clear the rows aside of shard `M`, `repair`. Do not
   accept a list of rows of shard `N` before that: both copies would be aside.
2. **Restore,** one part or several, each to a moment after the last split or merge that it was in (the
   keeper's `status` lists the last 64):

   ```bash
   wasmkeep actor restore kv/users.3 --app acme/shop --bucket s3://live/prod --at 2026-12-24T11:30:00Z
   ```

   The command refuses a moment that would cost something, says what, and offers a better one
   ([all its reasons](#when-actor-restore-refuses)). Deploy nothing until it says that it is done.
3. **Find the highest shard number.** The restored directory and keeper can omit a shard
   that still serves; the bucket cannot:

   ```bash
   wasmkeep actor list acme/shop kv --map users --bucket s3://live/prod
   # kv/users.0 ... then: highest: 7
   ```

   It reads the bucket's listing of the class's histories and nothing else. A name it
   cannot read back (one shortened with a hash) is an error, never skipped.
4. **Run `operator.check(7)` and read the `advice` of its answer,** from the app, behind its own access
   rule (the example's `POST admin/check?highest=7` prints both). The advice says what to do
   next, as calls and commands to copy. For about 31 s a restored part answers nobody:
   `check` says `silent 3`, `no-keeper` or `no-map`. Run it again.
   **From the command line, for every map of the app** (from 0.21), with nothing of your own to deploy:

   ```bash
   wasmkeep map check acme/shop --bucket s3://live/prod
   # Found kv/users, highest shard number 7, directory directory/shard:users
   # kv/users: NOT CLEAN
   #   unconfirmed
   #   ... what to do next
   ```

   It finds the maps and their highest shard numbers in the bucket (so step 3 is part of it), and a node calls the
   operator of each. It changes no map. Exit code 0: all are clean; 2: one is not, or could not be checked.
5. **Do what the advice says, and run `check` again, until it says "Clean. Next: lift the hold".**
   Mostly that is one `operator.repair(7)` (the example's `POST admin/repair?highest=7`), or nothing at all.
   The operator must be deployed:
   with the map, in the deploy that sets the hold, or once the restore says that it is done; never between.
6. **Lift the hold:** take the map out of the value, and deploy with `--lift-hold kv/users` (0.20.0: `--lift-hold kv`;
   before 0.20, without a flag). With several maps held, only those that are clean: the others stay in the value. Run `check` once more, and turn the policy on again
   (`Admin::auto`), if there is one: it stays stopped until you do.

`check` says what is still open after a restore. **If it asks you for the same step again and again, and nothing changes,
that is a fault in WasmKeep:** keep the map held and report it, with the output of `check`.

**What `check` says on the way:**

| Put back | `check`, once it answers | What to do |
| --- | --- | --- |
| a shard, to after its last split or merge | clean | step 6 |
| the keeper, or the directory to after the last split or merge | `unconfirmed` | `repair`, then clean |
| the keeper, to before the map was set up | `unconfirmed` | `Admin::setup(1)`, which makes it again and leaves the map as it is, then `repair` |
| the directory, to before a split or a merge | `unconfirmed`, `unnamed N RANGE` | **put it forward again.** The advice gives the command and the moment. Nothing is wrong with the shards, and a `repair` now takes their ranges out of service |
| a shard, to before it was given a range | `none RANGE` or `lost ...`, and mostly `aside` | the shard's older rows are no use. The advice names the shard and the moment to put it back to |
| a shard on a node, or with an SDK, from before 0.19 | `unnamed N RANGE`, `change ...` | it does not know that it was put back, and serves. `repair` sets those rows aside, once you have accepted the list |
| a shard that was in a split or a merge then | `waits N RANGE`, `change ...`, `blocked ...` | the change ends by itself after the lift, or once the rows aside are cleared |

##### When a repair stops with a list

It has changed nothing (`newer` of the operator's answer has the list). Those
shards have rows that the map leaves behind: newer ones, or keys that a client has deleted since. Read its text
first: it says so if putting the directory forward loses nothing. Otherwise export the shards that it names
(`wasmkeep actor export`), and go on with that very list: give the answer's `accept` to the next `repair`.
Keep the map held from the list to that call. From 0.20 it stops again, with a new list, if one of those rows has
changed since; before, a row that a client wrote in between is left behind unseen.

**`not-compared N RANGE M`**, at the end of a `repair`: shard `N` has rows in a range that the map gives shard `M`, and
one of the two is built with TypeScript or with an SDK before 0.19, which cannot say whose rows are newer. Export that
range of both and compare before you delete any of it. Without the hold the line can also mean that a shard,
busy with its clients, gave no answer in time.

**`left-behind N RANGE M KEYS`**, at the end of a `repair` of a map that is not held: shard `N` has that many keys in a
range that the map gives shard `M`, which lacks them or has something else, and nobody has accepted that. Clients
write meanwhile, so there is nothing to accept yet. To look into it, hold the map and run `repair`.

**`aside N RANGE`** are rows that a shard keeps and does not serve. They do not make the report unclean, but keep out
a later merge. Export them and compare: versions do not say which write came last. Then
`operator.clear_aside`, with the numbers of the advice, deletes them. Once the hold is lifted, write again
through the map what only the export has.

**A `repair` that returned an error has not ended. Keep the map held and run it again until it returns and `check` is
clean.** Also if `check` was clean before: its last step, the keeper's counters, can fail. The same if it timed out, or you
stopped it. Between two of its steps two shards can serve one range: only the hold keeps
clients away from it. **Call `repair` from an app that is built with an SDK of this version**, whatever the
shards' class is built with. One of an SDK from 0.17.0 to 0.18.5 that stops there can cost rows, also when it runs again
and `check` is clean: the node does not change that.

#### A whole app from a backup

Put the hold into the configuration before the app serves again. **Every part of its maps knows that it was put
back, so each map serves nothing until you have repaired it:** `check` says `unconfirmed`, and `none` and `waits` for
the ranges. Then the same steps, from 3 on. A backup copies one actor after the other, so it can have the
directory from just before a split and the shards from just after: `check` once more after the lift, and if it
says `unnamed`, hold the map again, wait 31 s and run `repair`. Nothing is lost.

#### With classes in TypeScript, or an SDK before 0.19

Such a shard goes on as it was at that moment, and serves what another shard serves too. So `actor restore`
asks for `--accept-old-rows` each time. **Follow all of this, in this order.** Otherwise the map can lose
acknowledged writes, or a range's only copy, and `check` does not see every case
([each known case](../adr/0058-a-restore-brings-back-rows-not-rights.md#the-known-ways-to-lose-writes-case-by-case)):

The keeper of such a map takes no running change over: with the keeper put back too, `repair` cancels a change that waits
for rows aside, both copies are aside then, and you choose one.

**Classes in TypeScript must have been built with an SDK from 0.19.1 to 0.21,** the last that has them. If they are older,
move the map [to the components](../kv-and-queues.md#from-the-typescript-classes-to-the-components) first, and only then restore a
part. Three faults that could cost rows after a restore are fixed there, and only between two shards that both have the fix.
Below, `check` and `repair` are those of the map's operator (`map-operator.wasm`): `shard.Operator` in TypeScript.

1. **Hold the map, and wait 31 s,** as above, with a policy too: hold it before the restore, not after. A call
   already on its way can still arrive, and a held shard obeys it.
2. **Restore one actor, to a moment when no split or merge was running,** at least 31 s from any
   begin or end in the keeper's `status`, **and after the last one that moved this shard's rows.** Put back to before
   that, it serves old rows, and `check` is clean. To go back further, restore the whole map, or the
   app, to one moment.
3. **Wait until it answers again,** about 31 s on nodes of 0.19.
4. **Run `check`, then `repair`,** even if `check` is clean, until it is clean after it. If three runs in a row say that `repair` is moving a
   range, and the lines of `check` stay the same, it does not end: export the shards, and restore the whole map to
   one moment when no split or merge was running.
5. **Then the next actor,** if there is one, after another 31 s.
6. **Only then lift the hold,** and run `check` once more. While it says `lost`, a shard may delete the last copy as
   soon as the hold is gone. If it does not get clean, stay held: export the shards that it names, and restore again
   to another such moment.

**Why one at a time.** A call that `repair` gave up on can still arrive that late, and a held shard
obeys it. Wait as long before you put the same actor back again. With
several put back before one `repair`, an old copy on one shard can hide that
another holds the only new one: `repair` deletes the new copy, and `check` is
clean ([#943](https://github.com/WasmKeep/wasmkeep/issues/943)). **Do not go on to
the next actor while `check` is not clean:** that loses the rows too. Put the same
one back to another moment, or stay held.

**If you already put several back before one `repair`,** compare before you trust
the map, even with a clean `check`:

1. Hold the map again. It keeps the rest from changing while you compare.
2. Export each shard that you did not put back, as it was just before the
   `repair` (`wasmkeep actor export --at`). Its history has the rows that
   `repair` deleted, as long as it is retained.
3. Export the shard that the directory names for those keys twice: as it was just
   after the `repair`, and as it is now.
4. Lift the hold. Write a key again, through the map, only if both are true:
   - its row is the same in both exports of step 3, or in neither: one that
     changed was written by a client since;
   - its `version` in the export of step 2 is higher, or the map has no such key.
     **Do not skip this one:** a shard can also hold old rows, and they would
     replace newer ones.

   Make each write conditional on the version that you saw in the export of now
   (or on the key being absent), so that a client's newer write wins. Leave out
   what your restore was meant to undo.

Do not put the shard back to before the `repair` instead: the next `repair`
deletes the same rows again.

#### When `actor restore` refuses

From 0.18, `wasmkeep actor restore` refuses a shard, the keeper or the directory
of a map in these cases, says why, and writes nothing:

- the deployed configuration of the shards' class does not hold the map;
- it does, but was deployed less than 31 s ago, or at a time that cannot be read;
- a split or a merge ran less than 31 s from the moment you chose, held or not. It
  then offers a moment before and one after, if this actor's history has them;
- from 0.19: it is a shard, and a split, a merge or a move of `repair` has moved
  rows to or from it since the moment you chose, held or not. It then offers the
  first good moment after the last of them, and never one before;
- from 0.19: it is a shard, and nobody can say whether its rows have moved since.
  The keeper's list no longer reaches back that far, cannot be read, or the keeper
  was itself put back or deleted: its list is then whole only from 80 minutes after
  that was asked for. What goes wrong here shows nowhere afterwards. **With automatic
  splits, expect this often:** the list keeps the last 256 requests, and the refused
  ones take places too, so a restore to an older moment will often need
  `--accept-old-rows`.
  Its last state is let through, since that loses nothing: the request then names
  that position, and if the shard has written before a node carries it out, it ends
  as a conflict and changes nothing;
- from 0.19: it is the directory, and a split or a merge has changed the map since the
  moment you chose, or nobody can say. The shards do not go back with it: each still
  serves what the later map gave it, the older one gives that to others, and `repair`
  then takes healthy ranges out of service. A moment after the last change loses
  nothing and is not refused. That is also the way out if it was put back already:
  put it forward again.

From 0.19 the command also asks for `--accept-old-rows` where the shard, the keeper
or the directory is not known to follow the rules for a restore of one actor
([ADR 0058](../adr/0058-a-restore-brings-back-rows-not-rights.md)). Without them two
shards can serve one range afterwards, as in 0.18: hold the map, and run `check` and
`repair` until it is clean before you lift the hold. There are two causes:

- the map's classes do not have the rules: those in TypeScript, or built with an SDK
  before 0.19;
- the actor has not run since they were deployed. Run `Admin::check` once, and try
  again.

The flag does not stand for the hold: without it the command refuses all the same. After a
rollback to an older SDK the command does not ask, though the rules are gone: the
tables by which it knows them stay.

From 0.19 an actor that is **named** like a shard or a directory (`users.3`,
`shard:users`), and whose database could not be read to tell whether it is one, is
refused too. If the bucket did not answer, run the command again. If the actor is in no
map, or is damaged and has to go back, give both `--accept-lost-writes` and
`--accept-old-rows`.

A split or a merge that was cancelled moved no rows, and does not count. The version
of the map shows it. Where that does not show, as when the directory was itself put
back since, the command says that the change **may** have moved rows, and refuses.
It does so too where the directory's class has `writes = "peer-held"`: leave that
class `strict`, the default.

**From 0.19, run no `repair` and no `clear_aside` until the restore is done.** Both move
or delete rows while the map is held. After a repair that this part of the map was in,
the node refuses the restore and replaces nothing: run `check`, and ask again if it is
still needed. So it does after another restore of the same part. It knows this by the
counters that the part keeps; the command warns where a class built with an old SDK
lacks some, and a repair may then not be found out. A part whose database cannot be read
is refused, unless you give both `--accept-lost-writes` and `--accept-old-rows`: then no
repair is found out. **After a `clear_aside` with `Drop` it does not:** the shard that serves
those rows then goes back to a moment that can lack them, and they are left in the
histories only. A restore that was asked for is done once `wasmkeep actor restore
--resume` says so.

**Deploy nothing until then either.** The request, which can wait up
to 50 minutes, is of the deploy that held the map: after another deploy or a rollback of
the app the node refuses it and replaces nothing, since the hold may have been lifted
in between. Hold the map and ask again. It does not see a hold that a node's own
`--env` lifts.

With `actor restore --from`, the moment is the one at which the backup began, by the
clock of the archive's bucket, also with an `--at` after it. **Of a backup made before
0.19 it is by the clock of the machine that made it:** if that was more than 31 s fast,
the command can place the backup after a split or a merge that it does not hold. **A
command before 0.19 judges a later `--at` as it stands,** though the rows are the
backup's: a split that ran during the backup is then not seen. Give no `--at` later than
the backup there.

It knows such an actor by the tables in its database, and the changes by the
actor's own state and the keeper's list. For the keeper, it says so when it cannot
tell whether a change ran at the moment, and goes on. So it does for the directory if
the map of that moment is of a later version than the one it has now. **It does not see a node's own `--env`, nor a secret:** a
`WASMKEEP_SHARD_HOLD` there wins over the deployed one, and can lift the hold.

`--accept-old-rows` lets a shard go back to before its rows moved. It then serves
the rows of that moment, or gives them away, and `check` cannot tell: only if what
was written to them since is of no value, or if you know that no change has moved
them. For the directory it gives the older map described above. A moment within the
31 s before such a change needs `--accept-lost-writes` too.

`--accept-lost-writes` restores in the other cases. The only restores that need it with
the map held are those of [what is left to you](#what-is-left-to-you).

Rows lost this way stay in the history of the shard that had them, as long as it
is retained: `wasmkeep actor export` reads an earlier moment.

#### What `check` reads, and what `repair` does

`Admin::check(Some(highest))` reads every
shard from `0` to that number, the keeper and the directory, and reports
each range served by two shards (`two`), by none (`none`), held
`incoming` with no change bringing it (`incoming`), or served by a shard
the directory does not name (`unnamed`); a range whose change was past
its commit, its source's rows cleaned, that no shard serves because its
target was put back to before it opened (`lost`), or that the
target serves from a point before the change, its source holding the
newer rows (`stale`); a keeper's grant whose source
has no change (`grant`), a change the keeper does not hold (`ungranted`),
a target's change no source names (`orphan`). It is never `clean`
without the number, or when a shard, the keeper or the directory does
not answer (`no-number`, `silent N`, `no-keeper`, `no-map`), or when the
map names a shard above the number (`beyond`). A change in progress that
every side agrees on (`change`) is resumed once the hold is lifted, and
does not make the report unclean; nor does a range set `aside`. A shard
number above the real highest is created as an empty actor by the
visit.

With the Rust classes of 0.19 there are four lines more. `unconfirmed`: the keeper or its directory was put back, and no
split or merge runs until a `repair` has confirmed it. `noted OP`: the map still notes a change that no shard is in; `repair` takes the
note out. `blocked N OP`: shard `N` keeps rows aside over a range that a change is to bring it, and the change waits for
them to go. Export them, clear them as the advice says, and lift the hold. Until then the shard that gives the range
away keeps all its rows, mostly no shard serves the range, and the map makes no other split or merge. `waits N RANGE`: a restored shard waits for the map's word; this one does not make the report unclean.

`Admin::repair(highest)` applies one rule: the directory decides who serves, rows travel only by the
protocol, and nothing is deleted outside it.

- A shard serving a range the directory gives to another shard, which
  holds nothing of it, becomes the source of a move of that range
  there: a change without the directory's step, the only one that runs
  while the map is held.
- Of two shards serving one range, the one the directory does not name
  sets the range `aside`: refused, kept, never deleted by `repair`,
  and listed by `check` for you to export (`wasmkeep actor export`).
  No rule can choose between two copies that both took writes. Once
  exported, `Admin::clear_aside` (map held) drops it if another
  shard serves all of it, or reopens it on the shard the map names.
  To drop, give the number of rows that `check` showed when you exported.
  If the range holds more by now, nothing is deleted: export again, then
  give the new number. (Up to 0.18.2 the number was ignored: run `check`
  again just before you drop.) **If you restore the shard after the export, export
  again before you drop:** the range can then hold other rows, but no more
  of them, and the number does not show that.
- An `incoming` range no change brings is never dropped: it can be the
  only copy left. Sealed by its last page and named by the directory,
  it is opened; otherwise it is set aside.
- The keeper's grant whose source has no change is ended; a change the
  keeper does not hold is cancelled, or, past its commit, finished; the
  keeper's counters are raised past every operation and shard number
  the shards and the bucket know.
- A change it ends never drops its target's copy: the source forgets the
  change, then the copy the target has not opened is set `aside`. If the source was
  put back, that copy can hold writes newer than the source's restore
  point, and `repair` cannot tell that from a keeper put back. Export
  the aside rows and compare them with what the source serves; the
  comparison is yours, no tool makes it. Rewrite through the map any
  key the copy holds newer, then drop the copy with
  `Admin::clear_aside`.
- A change still copying, or still asking for its grant, whose target
  holds a copy of it is cancelled (or its ask forgotten) the same way,
  the copy set aside after it, though `check` reads it as a change in
  progress. Once the hold was lifted, the source would find that
  copy ahead of it and empty it. A change running when the map was
  held, with nothing restored, is cancelled too: rerun it after the
  repair.
- On a report `check` reads clean, two other changes in progress are
  ended under the hold too: one still asking for its grant that
  the keeper does not grant is forgotten, as a refusal would; and a
  `sealed` source whose target opened the range, the directory naming
  that target, is finished from its commit, as it would be once the
  hold is lifted. Neither moves a row. A change it forgets is yours to
  ask again.
- On a clean report with a shard not held, `repair` returns the report
  and changes nothing; any other failure to plan is an error, never a
  clean map.

It runs `check` again after its steps and returns the last report;
run it again, the map still held, if it says a move is still running
or stops on an error. The hold is lifted on a clean `check` only.

### What is left to you

What `repair` leaves in the report is yours. Do this by hand, then run
`check` again:

(Some of these put a shard back into a change, or beside one. `wasmkeep actor
restore` refuses such a moment, since it is a mistake anywhere else. Here it is the
way: keep the map held, and give `--accept-lost-writes`. If it was in another change
since then, or in one that began just after the moment, the command asks for
`--accept-old-rows` too, and says which change: export first what the shard holds
now.)

| Line | What to do |
| --- | --- |
| `none` after an `aside` | The range was set aside where no complete copy serves it. Export the aside rows, then put back the shard the directory names to a point where it served the range, or restore the map to a point with no change in progress. After a cancelled change, both the source's range and its target's copy can be aside, when the directory names the target: neither is complete. `Admin::clear_aside` refuses to reopen the target's copy, which was never opened, while the source still holds a range over it: the copy lacks what was never sent to it. It also refuses to reopen anything while `check` is not complete (`silent`, `beyond`, `no-number`, `no-keeper`, `no-map`), since a shard that did not answer could hold that range. Export both, restore the map to a point before the change so that the directory names the source, reopen the source's range with `Admin::clear_aside`, rewrite through the map the keys the target's export holds newer, then drop the target's copy. |
| `aside` after a cancelled change | The target's copy of a change `repair` cancelled: kept, since it may hold writes the source lost in its restore. The report is clean. Export it and compare it with what the source serves; rewrite any newer keys through the map, then drop the copy with `Admin::clear_aside`. |
| `two`, `unnamed` | Put back the shard the directory does not name (`wasmkeep actor restore`) to a point after its change ended, or restore the whole map to a point with no change in progress. Export its rows first (`wasmkeep actor export`) if both shards may have taken writes since: no rule can choose between them. |
| `lost S OP RANGE` | The source `S` has deleted some or all of the range's rows, and the shard the map names serves none of it: writes the source deleted after the target's copy are on no shard. A source still `cleaning` stops deleting once its target refuses `open`, but not while the target answers that it ended the change, so export what the source holds first (`wasmkeep actor export`). Put back the change's target (the map names it) to a point after it opened the range. Putting back the source `S` to its `committed` step does not bring the range back: writes after the commit went to the target, and the source's copy lacks them. When several changes are past their commit over the range, the line names the newest. `repair` refuses while the report has this line. |
| `stale S OP RANGE` | The change's target was put back to a point where it served the range itself, before the change: it serves rows older than the source `S` holds, or held until it deleted them at its last step (`finishing`: seen since 0.18.2). Export the target's rows of the range if it took writes since, then put the target back to a point after it opened the range, or to one after the change it was put back before. If `S` has deleted its rows and neither history has such a point, the newer rows are gone, and no command of this version takes the line away: to lift the hold is then to keep the target's rows, knowingly, and the map can refuse further splits and merges. `repair` refuses while the report has this line. |
| `none`, `incoming` | Put back the shard the directory names to a point after the change that brought it the range ended. Never delete an `incoming` range: it can be the only copy left. |
| `grant`, `ungranted`, `orphan` | Put back the keeper, or the shard named, to a point where it agrees with the other side (the keeper's `status` and the shards' `status` name the change). |
| `silent`, `no-keeper`, `no-map` | Make the actor reachable, then check again. |
| `beyond`, `no-number` | Give the highest number `wasmkeep actor list --map` prints. |

### When an idle limit deleted parts of a map

**Up to 0.18.2,** `expire-after-idle` on a class of a sharded map deletes its shards,
its keeper and its directory one by one, each once nobody has used it for that long
([idle expiry](../cluster-operations.md#idle-expiry)). A shard's keys then read as
absent (`404`), and it takes new writes. The history goes at the same time, whatever
the retention window: **only a backup has the rows.** From 0.18.3 the limit does not
apply to a map.

**First stop it.** Take the limit off **both** classes of the map, the shards' and the
directory's, with one deploy. The nodes take it without a restart:

```bash
wasmkeep deploy --app acme/shop --bucket s3://live/prod \
  --expire-after-idle kv= --expire-after-idle directory=
```

or take the lines out of the project file and deploy. Then upgrade. An upgrade alone
stops it only once *every* node runs 0.18.3: until then an older one can go on deleting.

**Has it happened?**

- The log of the nodes: `deleted after being idle`, with the name of a shard
  (`kv/users.3`), a keeper (`kv/users`) or a directory (`directory/shard:users`).
  `wasmkeep_actor_deletes_total{how="expired"}` counts them with those of every other
  class.
- `Admin::summary` says `last_ended` 0 for a map that has more than one range: the
  keeper was deleted, and maybe nothing else.
- `check` tells little. It says `no-map` without the directory, and `unnamed` for a
  shard that began again in a map that was split. **It says `clean` when the only shard
  of a map was deleted, when the keeper was, or once `setup` has made a new map.** With the Rust
  classes of 0.19, and an app of 0.19, it says `unconfirmed` for a keeper that was deleted.

**Only the keeper is gone, and every key is there:** no row is lost, and none is at
risk. Lift the limit and go on. `setup` makes the keeper again and leaves the map as it
is. It counts its changes from the start, and the shards refuse a number that they have
seen: the next splits or merges end without effect, one for each that the map has had.
Ask again until one is made.

**Rows are gone:**

1. Hold the map (step 1 above). Export what each shard holds now (`wasmkeep actor
   export`): the writes that the map has taken since.
2. Find the newest backup from before the first of those log lines: `wasmkeep backup
   list`, where each run's id begins with its time.
3. Put back **every** actor of the map from that one run: the shards, the keeper and
   the directory. One shard alone does not fit what the others have become. **The
   directory needs `wasmkeep` 0.18.3:** before, the command does not find it in the
   backup.

   ```bash
   for actor in kv/users.0 kv/users.1 kv/users directory/shard:users; do
     wasmkeep actor restore "$actor" --app acme/shop --bucket s3://live/prod \
       --from s3://archive/prod --run 20261220T030000Z-1f0c2d3e
   done
   ```

   From 0.19 the command may ask for `--accept-old-rows`, since the keeper was deleted
   and cannot vouch for the time before. It is right here: all go back together. Or put
   back the whole app (`wasmkeep backup restore`).
4. Go on as after any restore: `check`, then `repair`, until it is clean. Then write
   the newer rows of step 1 again, and lift the hold.

## Inspect one actor

```bash
wasmkeep actor history acme/shop counter/alice --bucket s3://live/prod --json
wasmkeep actor history acme/shop counter/alice --bucket s3://live/prod --deep
wasmkeep actor export acme/shop counter/alice --bucket s3://live/prod -o alice.db
```

Shallow history uses only LIST. Deep history replays the head and reports its
capture time and replacement label (or “probably deleted” for an empty database
without a label). The app argument follows the existing positional export/SQL
syntax. See [actor data access](../actor-data-access.md).

## Stopped-cluster copies

The remaining sections describe copies made by an S3 tool, not the online
archive format. A running-bucket `rclone` copy is still not established as
restorable. A restore drill remains the proof of your operational procedure.

## What is in the bucket

Everything under the prefix given to `--bucket s3://BUCKET/PREFIX`. Each
app's actor state is under its own root, `state/<tenant>/<app>/` (written
`R` below; `default/default` for nodes started with `--actor`,
[ADR 0022](../adr/0022-app-owned-state-and-the-one-time-migration.md)):

| Keys | What | Written |
| --- | --- | --- |
| `R actors/<class>/<name>/wal/` | One object for every write an actor committed (a segment) | Created once, never changed |
| `R actors/<class>/<name>/snapshot/` | The whole database, every 64 writes | Created once, never changed |
| `R owners/<class>/<name>` | Which node holds the actor, with a generation that grows by one at every hold | Replaced when the actor changes hands |
| `usage/<tenant>/<app>/<YYYY-MM-DD>/<node>-<start>` | [App counters](../monitoring.md#saved-app-usage) for one process and UTC day | Replaced every five minutes and at a clean stop. Kept for 13 months |
| `nodes/<id>` | Each node's heartbeat, which is its lease | Replaced every 2 s |
| `R alarms/...` | The index of pending alarms, by due time | Created and deleted as alarms change |
| `R moves/...` | Requests to move one actor (`actor move`) | By the operator; deleted when done or 5 minutes old |
| `R deletes/...` | Requests to delete one actor (`actor delete`) | By the operator; deleted once the delete is recorded, or an hour old |
| `apps/<tenant>/<app>/<version>/` and `apps/<tenant>/<app>/current` | Deployed versions (components, access rules, configuration) and the pointer to the current one | Versions created once; `current` replaced by a deploy |
| `apps/<tenant>/<app>/secrets/` | The app's secrets, sealed, and their own `current` | As above |
| `cluster/secret` | The secret nodes sign their calls to each other with | Created once |
| `control/drain/` | Drain requests | By the operator's commands |
| `control/changed` | Rewritten after every drain, undrain or move request, so nodes list the requests when they change | By the operator's commands, and by a node that completes a move |
| `R restores/...` | Requests to restore one actor (`actor restore`), with the staged database and the outcome | By the operator; deleted after 50 minutes |
| `R blobs/...`, `R blob-usage` | The app's [files](../files.md), and their hourly count | When the app writes a file |
| `R ended/...` | The index of ended actors, whose records are removed ([ADR 0054](../adr/0054-ownership-records-that-are-removed.md)) | When an actor ends |
| `R generation-floor` | The generation that the app's new actors start above ([ADR 0045](../adr/0045-the-generation-floor-of-a-restored-app.md)) | By a restore, a removal, and an app's first actor |
| `R restored-to` | What the last `backup restore` brought back, so that each actor it put back counts it ([ADR 0058](../adr/0058-a-restore-brings-back-rows-not-rights.md#amendment-of-2026-12-26-a-restore-of-the-whole-app-counts)) | By a restore of the whole app |
| `R was-restored` | What an operator said of an earlier restore, by a version that wrote no `restored-to` ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)) | By `state was-restored`, of an encrypted app |
| `formats/<tenant>/<app>/` | The app's [upgrade floor](../cluster-upgrades.md#versions-the-upgrade-floor-and-finalize), its recorded-head setting and its data keys | By the operator's commands; the floor of a new app by its first node |
| `cluster/migration`, `cluster/migrated/<tenant>`, `cluster/removed/<tenant>` | Left by the one-time move of the bucket's data to 0.4.0 ([how](upgrading-before-0.15.md)) | By `cluster migrate` of 0.4 to 0.8; read only since |
| `R leases/<class>/<name>` | One small marker per actor, left by nodes up to 0.9 | No longer; nodes ignore them |
| `probe/` | The object a node's start check writes to test conditional writes, and the one a command writes under `probe/clock/` to read the bucket's clock | Deleted right after |
| `probe/delete/<tenant>/<app>` | When `app delete` last began to delete objects of that app; `deploy --recreate` waits for it | By `app delete`; one small object that stays |
| `diagnose/` | Scratch objects of `wasmkeep cluster diagnose` ([buckets](buckets.md)) | Deleted when the run ends |

An app backup excludes `usage/`. A restore leaves any saved usage at the
destination alone. So do `app delete` and a new deploy under the same name.
A copy of the entire bucket prefix or data directory includes usage.
Keep that directory separate when copying an app back.

History objects are deleted only by garbage collection, by the node that
holds the actor, after a newer snapshot of its own was acknowledged, and
only once they are older than `--history-retention-secs` (one hour by
default). A deleted actor's history is erased at once
([History in the bucket](../cluster.md#history-in-the-bucket),
[ADR 0012](../adr/0012-bucket-garbage-collection.md)).

Not in the bucket, to keep with the backup:

- the secrets key (`--secrets-key`). Without it the sealed secrets in a
  copy cannot be opened;
- each node's `--env` files, the stateless component if you serve one, and
  the `serve` command lines (the systemd units);
- with `--actor` instead of `--app`, the components themselves.

A copy holds every actor's data and the cluster secret in the clear.
Protect it like the bucket ([security model](../security.md)).

## What a restorable copy needs

To restore an actor, a node lists the actor's prefix, takes the newest
segment of the highest generation as the head, and walks back from it,
segment by segment, to the first snapshot on the way
([ADR 0007](../adr/0007-replication-protocol.md)). So a copy restores an
actor if it holds that snapshot and every segment after it up to the
head. Objects besides those do no harm. A segment missing in the middle
is an error, not a rollback: the actor answers `500` until the history is
repaired, and the other actors are not affected.

`wasmkeep cluster verify --bucket s3://BUCKET/PREFIX` checks exactly that
for every actor, on the live bucket or on a copy, without writing:
[Verifying a bucket](../cluster-operations.md#verifying-a-bucket). With `--deep` it
also reads each of those objects and checks its checksums. It is not
`backup verify`, which checks an online archive's own contents.

### With the cluster stopped: restorable

Stop every node cleanly and wait until `wasmkeep cluster status` exits
with 1 (no live node). A clean stop gives each actor up to 10 s to finish
its queued events and their uploads before the node gives it up. A node
that logs `shutdown: some actors did not finish in time` cut some events
short: a plain `exec` among them may not be in the bucket, and is then
not in the copy either. Once every process has exited nothing writes or
deletes any more, as long as nobody runs `wasmkeep deploy` or
`wasmkeep secrets` meanwhile, and the copy is the bucket at one moment.
Of the copies made by an S3 tool, this is the one the code shows to be
restorable. Its cost is the
cluster being down while the copy runs.

### With the cluster running: not established

A copy made object by object reads a listing first and the objects
afterwards, while nodes keep writing and collecting. From the code:

- Segments and snapshots are never changed after they are created, so an
  object that was copied is a good object.
- Garbage collection can delete an object between the listing and its
  copy. Take an actor whose last snapshot is older than the retention
  window. It reaches 64 writes during the copy, uploads a new snapshot
  and deletes the old one with the segments after it that are older than
  the window. The copy then has the newer segments the listing named,
  without the snapshot they start from and without the new one, which
  the listing did not name. That actor does not restore from that copy.
- A second copy into the same destination, started right after the first
  and without deleting anything there, brings the new snapshot and what
  follows it. Everything created since the first listing is younger than
  the retention window, so collection cannot delete it while the second
  pass runs, if both passes end within the window (an actor deleted
  meanwhile is erased at once, whatever the window). Extra objects in the
  destination do no harm to a restore. By that reasoning two passes into
  an empty destination close the gap for history. That is reasoning, not
  a test: nothing in the repository restores a cluster from such a copy.
- The other objects are copied at other moments than the history. An
  ownership record copied before a takeover, next to segments copied
  after it, carries a lower generation than those segments, and the next
  hold would use a generation that is already in the history. An alarm
  index copied before or after its actor's database can list an alarm
  the database does not have, or miss one it has. What a cluster
  started on such a copy does in each of these cases is not established.

So: a copy of a running cluster is better than none, and most actors in
it restore. It is not a backup the code shows to be restorable. If the
cluster cannot stop, use [`backup create`](#online-archives). Bucket
versioning is another way, with unknowns of its own.

### Bucket versioning

With versioning turned on in the bucket (AWS S3, and the S3-compatible
stores that implement it), a delete or a replace keeps the earlier
version of the object. Collection then removes nothing for good, and the
state of every key at one past moment can be rebuilt from the versions,
without stopping anything. The state at one moment is what a cluster
whose nodes all died at that moment would leave: nodes that die give
nothing up, and the next ones take their actors from the bucket, which is
what failover does.

What it costs and what is not checked:

- Rebuilding "every key as it was at time T" into another prefix is a job
  for the provider's tools or a script over the version listing. WasmKeep
  has no command for it, and nothing in the repository runs a cluster on
  a versioned bucket or restores one from versions: the paragraph above
  is what versioning promises, not something measured here.
- Start the nodes on it with **an empty data directory**, also if you put the
  objects back under the same prefix. A database file that a node kept from
  after that moment can have the number of a later, different write, and the
  node would go on from the file.
- Nothing is deleted any more, so the bucket grows until a lifecycle rule
  expires old versions. That rule's age is how far back you can restore.
- A deleted actor's data stays in the old versions until that rule
  removes it. `delete-self` erases nothing for good before then.

## An example copy

An example with [rclone](https://rclone.org), one S3 tool among several.
It is an example, not a tested procedure: nothing in the repository runs
it, against any provider. Check how your tool lists, retries and verifies
on your store, then prove the copy with a restore drill.

```bash
# The cluster is stopped: this must print no live node and exit with 1.
wasmkeep cluster status --bucket s3://acme-wasmkeep/prod

# Copy the prefix to another bucket, into a new folder per day.
rclone copy src:acme-wasmkeep/prod dst:acme-wasmkeep-backup/2026-11-12/prod

# Compare sizes and checksums of both sides.
rclone check src:acme-wasmkeep/prod dst:acme-wasmkeep-backup/2026-11-12/prod
```

Keep the copy in another account or at another provider than the bucket,
with credentials the nodes do not have: whoever can write the bucket can
also delete it. Start the nodes again when the check has passed.

## Restoring

1. **Stop every node** and wait until `wasmkeep cluster status` exits
   with 1. Never restore under running nodes: they hold a newer deploy
   and newer secrets in memory than the copy names. They keep running
   the newer deploy, and they refuse the older secrets: 503 for the app
   after 30 s, until they are restarted
   ([Secrets in the bucket](../cluster-deploying.md#secrets-in-the-bucket)).
2. **Copy the backup into an empty prefix**, not over the damaged one.
   Objects written after the backup carry higher positions and
   generations than the copy's, and a restore takes the highest as the
   head: left in place, they win over what you copied back. Keeping the
   damaged prefix also keeps a way back.

   ```bash
   rclone copy dst:acme-wasmkeep-backup/2026-11-12/prod src:acme-wasmkeep-restored/prod
   ```

   Keep the prefix's name (`prod` here) and change the bucket if the app
   has secrets in the bucket: a sealed secret opens only under the
   prefix, tenant and app it was sealed for. Under another prefix,
   write the secrets again with `wasmkeep secrets reset`.
3. **Move each node's data directory aside** (`--data-dir`), or decide to
   keep it knowingly. A node replaces a local database that is not at the
   bucket's head, keeping the old file as `<name>.db.replaced.<n>` (`n` is
   the time in milliseconds; a copy never replaces another, and each stays
   until the actor is deleted or you remove it); a file that
   is an exact copy of a point of the restored history is removed
   instead, since the bucket holds all of it. But for
   an actor the bucket knows nothing about, the local database becomes
   its first snapshot: with the old directories in place, actors created
   after the backup come back from disk, on whichever node has their
   file (once the app is finalized at 0.15 and its generation floor is
   above 0, as after any removal of an ended actor, such a file is set
   aside as `<name>.db.replaced.<n>` instead).
4. **Start the nodes** with `--bucket` naming the restored prefix, and
   with the same node ids as before. Not before the copy is complete: until
   `formats/` is there, nothing says that an app is encrypted. For such an
   app, a data directory that was kept also remembers how far its encryption
   went: if the copy is older than that, the node refuses the app, and its log
   names the file to remove.
5. **Check**: `wasmkeep cluster status` lists every node live, and the
   deployed version and `seq` of the backup. Request a few actors you
   know.

What a restored cluster is:

- **The state of the backup.** Every write since is gone, durable or not.
- **The deploy and the secrets of the backup.** `apps/.../current` names
  the version that was current then. Deploy again for a newer one, and
  set again any secret changed since.
- **Free to take.** In a copy made with the cluster stopped, the node
  leases say `released`, and a record that still names one of those
  nodes is free: the first request for an actor starts it. In a copy made
  while nodes ran, the leases say `live` and records name the processes
  of that time. A node started under the same id replaces its lease after
  the start check (about 15 s when the copy's lease says `live`), which frees
  the records naming its old process. An id nobody starts again is fenced
  by the other nodes, or with `wasmkeep cluster fence <node>`.
- **Alarms that came due since the backup fire** soon after the start,
  and anything the actors did outside between the backup and the restore
  (a webhook sent, an email, a call to your API) is unknown to the
  restored state and may happen again. Alarms are at least once; a
  restore makes that visible.
- **Drain requests of the backup apply again**: a node that was draining
  when the copy was made drains again. `wasmkeep cluster undrain <node>`
  withdraws it. A move request in the copy may apply again too, for up
  to 5 minutes after the restore copy: a node counts a move request's age
  from the object's date in the bucket, which a copy normally sets anew
  (not tested). It expires by itself.

To put back one actor alone, use `wasmkeep actor restore`
([how](../actor-data-access.md#restore-one-actor-while-its-cluster-runs)).
Copying one actor's old objects under a running cluster changes
nothing, since its current history has the higher positions.

## A restore drill

A backup that has never been restored is a hope. Do this before you need
it, and again after every WasmKeep upgrade:

1. Copy last night's backup into an empty prefix of a scratch bucket,
   with the same prefix name. `wasmkeep cluster verify --deep` on that
   prefix says whether the copy is whole before any node starts on it.
2. Start one node on it, on a machine that is not part of the cluster,
   with an empty data directory, the same app and the secrets key:
   `wasmkeep serve --app acme/shop --bucket s3://scratch/prod --node-id drill ...`.
   Restored actors fire their overdue alarms and call out, and outbound
   HTTP reaches public addresses by default: if the actors send webhooks
   or call an API, first block that machine's outbound traffic except to
   the scratch bucket's endpoint (a firewall rule that allows only the
   bucket), and give it no `--allow-outbound`. The node itself must
   still reach the bucket: without it, it never starts serving.
3. Request a sample of actors, including the largest databases and some
   that had not been written for a long time. A `500` is an actor that
   did not restore: look at the node's log for the missing object.
4. Compare what they answer with what you expect at the time of the
   backup.
5. Write down how long the copy and the first requests took. That is
   your restore time.

The live-node checks cover the actors requested. For online archives, run
full `backup verify` as well: replay verification and serving restored
actors test different parts of recovery.

## Automated fixture drill

`./scripts/check.sh --s3` runs `scripts/drills/backup-restore.sh` against
its moto server, or the configured `WASMKEEP_TEST_S3_BUCKET`. It creates
a two-node fixture cluster and four counters, acknowledges durable writes,
and continues modest writes during online backup, full verification and
restore. The restore uses a fresh prefix, data directory and loopback ports.
Every sampled counter must answer with at least the durable count captured
before backup began. This is a per-actor lower bound, not an app-wide snapshot;
acknowledgements after backup started are outside that bound.

Prerequisites are the normal Rust/wasm32-wasip2 toolchains, Python 3 and
AWS CLI. **Additional tool justification:** AWS CLI supplies authenticated,
paginated scratch-object enumeration and deletion without adding a Rust or
Python package dependency. It uses the same credentials and `AWS_ENDPOINT`
as the node.

The drill creates a random top-level scratch prefix and refuses overlap
with an externally supplied source. Only the standalone fixture setup writes
to its source. The drill only reads a supplied soak source. Cleanup stops
all owned nodes before deleting the exact scratch prefix and the temporary
data directory, on success and ordinary failure/interrupt. Cleanup errors
fail the drill. SIGKILL or machine loss cannot run cleanup; operators must
remove that run's `restore-drill-<random>/` prefix afterwards. Use dedicated
test credentials and a test bucket; a versioned bucket may retain old object
versions after deletion.

For a soak, set `SOAK_RESTORE_DRILL=1 ./bench/soak.sh`. It runs one drill
alongside the existing writers and kills, snapshots their maximum acknowledged
durable counts into `drill-acks.json`, and makes a drill failure fail the soak.
The local soak deploys its fixture before starting nodes when this option is
set. A remote soak additionally needs `WASMKEEP_SOAK_BUCKET=s3://BUCKET/PREFIX`
and an already deployed `restore-drill/fixture` app served with `--app` with class `t`, built from the
same test-actor source. The hook never deploys to the remote source. To invoke
the hook manually while that source is running:

```sh
./scripts/drills/backup-restore.sh --source s3://test/soak-run --acks drill-acks.json
```

The drill also deploys the local `blob-actor` fixture and a static asset to
separate roots under its owned scratch prefix, including in `--source` mode.
It checks both after whole-app restore, then checks that actor restore keeps
newer file contents and, after deletion, the current file namespace. This
fixture never changes the externally supplied soak source.

The acknowledgement file is a nonempty JSON object mapping routes such as
`/actor/t/s123-0/durable` to positive integer counts. Capture it before the
command starts. The automated soak hook captures it from client responses,
not by reading the source after backup.

**Alarm isolation and fixture limits:** the restored nodes start with
`--no-alarms`, leaving alarms pending without firing them. This drill
accepts only archived components byte-identical to the
local test actor, refuses other classes and fronts, and starts the local
fixture with `--app restore-drill/fixture` after replacing the scratch
deploy with an exact local fixture project (no archived configuration or front). Its alarm handler only
changes its own database and alarm; it cannot send a webhook. Archived
configuration and fronts are not executed. Listeners are loopback-only and
there are no external client requests. This is not a general-purpose drill
for arbitrary applications: those still need the outbound firewall isolation
in the manual procedure above: `--no-alarms` does not prevent side effects
from requests. The nodes follow restore fences; this drill does not
validate secrets.

Each successful run writes a unique CSV in `bench/results/` (or `--output`),
after cleanup succeeds. It records create, verify, restore and startup times,
checked actors, acknowledged floors, and the restored node's
`wasmkeep_bucket_requests_total` counters at the end of actor checks. Those
are ObjectStore operation counts, including startup/background work: one
listing counts once even if it spans pages, and a multipart upload counts
once when it starts. They exclude the backup CLI, source nodes, fixture
validation downloads and cleanup. They are **not** total billed S3 requests
or a measurement of the entire backup cost. Fleet timing and full request
cost still require a real-bucket run.

Whole-app restores print their journal's operation ID before waiting. Use
`--resume ID` with the same restore options to recover its status or continue
its journal; see [operation recovery](../operations.md).
