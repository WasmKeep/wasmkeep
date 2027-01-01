# Back up and restore

`wasmkeep backup` copies a running app from the cluster's bucket to another
bucket, the archive. Nothing stops. You can restore one actor, one app, or every
app of a cluster from it.

| I want to | Go to |
| --- | --- |
| Set up a nightly backup | [Back up every night](#back-up-every-night) |
| Know that my backup works | [Check that a backup can be restored](#check-that-a-backup-can-be-restored) |
| Get data back now | [Restore](#restore) |
| Finish a restore that failed | [If a restore stops half-way](#if-a-restore-stops-half-way) |
| Remove old backups | [Keep and remove old backups](#keep-and-remove-old-backups) |

**Keep a copy of these yourself. They are not in the archive:**

- the secrets key (`--secrets-key`). Without it nobody can open the app's
  secrets, or anything of an encrypted app. Store it away from the archive, for
  as long as you keep the backups made with it;
- each node's settings: the `serve` command line or node file, the `--env`
  files, and the stateless component if you serve one;
- the component files, for an app that you start with `--actor` instead of
  `--app`.

## Back up every night

`backup schedule` makes a backup at a fixed time, then reads it back from the
archive and checks every actor and every file. Run one process for each app, on
one machine. The nodes can be up or down. If a cron job or timer already backs
up the app, stop it first.

1. **Create the archive** in another bucket, with another account. An account
   that can write the cluster's bucket can also delete it.

   | Account | Rights |
   | --- | --- |
   | The cluster's bucket | LIST, GET |
   | The archive | LIST, GET, PUT |

2. **Write one settings file for each account**, with its `AWS_*` settings as
   `NAME=value`, one per line: here `/etc/wasmkeep/source.env` and
   `/etc/wasmkeep/archive.env`. Only the account that runs the backup may read
   them.

3. **Save this unit** as `/etc/systemd/system/wasmkeep-backup-shop.service`:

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

   - Create the `wasmkeep-backup` account first.
   - Leave out `--secrets-key` if the app is not encrypted. While you change the
     key, give both files.
   - Leave out `--metrics-file` if you do not use node_exporter. Otherwise point
     its `--collector.textfile.directory` at that folder, and let the account
     write there.
   - Each app needs its own unit, `--state` directory and archive prefix. Give
     them different times.
   - Temporary files hold data in the clear. Keep them on an encrypted local
     disk.

4. **Start it:**

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now wasmkeep-backup-shop.service
   sudo journalctl --no-pager -n 10 -u wasmkeep-backup-shop.service
   ```

   The first backup runs at the next planned time. The log then has its ID, how
   long it took and `verified actors=N`.

Use `--every-hours N`, 1 to 24, instead of `--daily-utc` for shorter intervals.
They count from midnight UTC on 1 January 1970: with 1, 2, 3, 4, 6, 8, 12 or 24
the hours are the same every day. After downtime only the last missed backup
runs. If the archive does not answer while a backup is checked, the check is
tried again. A backup whose copy fails waits for the next time.

Backups stay until you remove them. To keep seven days, see [Keep and remove old
backups](#keep-and-remove-old-backups).

### Get an alert when backups stop

```bash
state_root=$(systemd-path system-state-private)
sudo -u wasmkeep-backup wasmkeep backup schedule --status \
  --state "$state_root/wasmkeep-shop" --alert-after-hours 26
```

It exits with an error if there is no verified backup yet, or if the last one is
older than the limit or dated in the future. 26 hours is the default: a day, and the time a backup
takes. The age counts from when the copy began (`copy_began`), not from when its
check ended (`last_verified`).

With `--metrics-file`, the `WasmKeepBackupStale` rule in
`deploy/prometheus/alerts.yml` does the same. Give `--alert-after-hours` to the
service to change its limit. Also alert on a missing series for each app: a
runner that never started reports nothing.

### Back up by hand

```bash
wasmkeep backup create --bucket s3://live/prod --app acme/shop \
  --to s3://archive/shop --to-env archive.env --cache backup-cache
# With the archive account's AWS_* settings in the environment:
wasmkeep backup list --from s3://archive/shop
wasmkeep backup verify --from s3://archive/shop --run RUN_ID
```

- `--all` copies every deployed app, in place of `--app`.
- `--secrets-key FILE` is needed for an [encrypted app](#an-encrypted-app).
- `--cache` keeps files for the next run. They are in the clear, unless the app
  is encrypted.
- **`create` that fails, or says that actors failed, is not a backup.** Restore
  refuses it. Run it again. It can still be the latest run of the archive: until
  the next good backup, give `--run RUN_ID` of an older one to a restore.
- **If a file's data key does not open**, `create` stops. The key is there: give
  each secrets key that the app has had. Do not delete the file.

### What a backup holds

- **Each actor at its own moment.** There is no single moment for the whole app.
  If two actors must agree, check that after a restore.
- Every write that was in the bucket when that actor was read. A write that only
  a second node holds (`writes = "peer-held"`) can be missing.
- The app's [files and static assets](#files-and-assets), its last six versions,
  and its sealed secrets.
- **Data that you deleted later.** See [Delete a person's
  data](delete-a-persons-data.md).

By default a backup has the present state of each actor. `--history all` also
keeps the earlier moments that the bucket still has, so that you can restore to
one of them. It fails if some of them could not be copied, unless you add
`--require-continuous false`. If the cluster runs with another
`--history-retention-secs` than 3600, give `create` the same value.

## Check that a backup can be restored

Do this before you need it, and again after each upgrade of WasmKeep.

**1. Check the archive.** The nightly backup does this already. By hand:

```bash
wasmkeep backup verify --from s3://archive/shop
```

`Verified N/N actors in RUN_ID` means that every actor was rebuilt from the
archive, and every file read. It downloads the whole backup.

| Option | What it does |
| --- | --- |
| `--run RUN_ID` | Checks another run. The default is the latest backup, never an undo run |
| `--sample N` | Checks only N actors, and N objects of the files. Not a full check |
| `--skip-file-bodies` | Checks that each file is there with its size, but does not read it |
| `--deep` | Also opens [encrypted files](#an-encrypted-app) |

`verify` finds damage. It is no proof against somebody who can rewrite the whole
archive: the checksums are in there too, and nothing is signed.

**2. Restore it as a trial**, into an empty prefix of a scratch bucket. A trial
sends no HTTP request to the outside and fires no alarm: [Try a change on a
copy](#try-a-change-on-a-copy) has the commands. Start its node on a machine
that is not part of the cluster.

**3. Ask for some actors:** the largest ones, and some that nobody has written
to for a long time. A `500` is an actor that did not restore. The node's log
says why. Compare the answers with what you expect at the time of the backup.

**4. Write down how long it took.** That is your restore time.

**5. Delete the copy.** It holds real data.

A trial leaves the app's secrets out. To test them too, do an [ordinary
restore](#restore-an-app-elsewhere) into the scratch bucket instead. **Then its
actors can reach the real world:**

- start every node of the copy with `--no-alarms`, or both copies fire the same
  alarms and scheduled jobs;
- block the machine's outbound traffic, except to the bucket. `--no-alarms` does
  not stop what a request does.

## Restore

**A restore loses every write made after the backup**, durable or not. If only
one actor is wrong, restore only that one.

| What happened | Restore |
| --- | --- |
| One actor has wrong data, or was deleted | [One actor](#restore-one-actor), while the cluster runs |
| A whole app has wrong data | [One app, in place](#restore-one-app) |
| You want to look at the backup first | [An app elsewhere](#restore-an-app-elsewhere) |
| The whole bucket is gone | [A whole cluster](#restore-a-whole-cluster) |

In all the commands below, the `AWS_*` environment has the settings of the
cluster's bucket, and `--from-env` those of the archive. Leave `--from-env` out
if one account serves both. The archive's account needs LIST, GET and **PUT**.
For the cluster's bucket, also grant the [change history
right](../deploy/buckets.md#rights-for-the-record-of-changes).

Each command prints `Operation ID: ...` first. Keep it: you need it to
[resume](cluster-operations.md#resuming-an-interrupted-delete-or-restore).

### Restore one actor

Nothing stops. The other actors go on.

1. Find the moment to go back to. If it is less than an hour ago, the live
   bucket mostly still has it, and you need no backup:

   ```bash
   wasmkeep actor history acme/shop cart/u-1842 --bucket s3://live/prod
   ```

2. Restore, from the live history or from a backup:

   ```bash
   wasmkeep actor restore cart/u-1842 --app acme/shop --bucket s3://live/prod \
     --at -15m
   wasmkeep actor restore cart/u-1842 --app acme/shop --bucket s3://live/prod \
     --from s3://archive/shop --from-env archive.env --run RUN_ID
   ```

3. Wait for `Restored to txid ...`. The actor answers again about 31 seconds
   later. Until then it answers `503`.

**`no such actor`?** A day or more after a delete, nothing of the actor is left
in the bucket. Send it a request that writes something, then restore it from the
backup.

Its files are not restored. [More on restoring one
actor](actor-data-access.md#restore-one-actor-while-its-cluster-runs).

**Is it part of a sharded map** (a shard, the keeper or the directory)? [Hold
the map first](#a-sharded-key-value-store-hold-then-check).

### Restore one app

This replaces the state of the app where it is. Other apps can keep running.

1. Choose the backup. Each ID begins with its time:

   ```bash
   # With the archive account's AWS_* settings in the environment:
   wasmkeep backup list --from s3://archive/shop
   ```

2. **Stop every node of the app.**
   `wasmkeep cluster status --bucket s3://live/prod` must show none of them
   live. With `writes = "peer-held"`, first help [each actor that waits for its
   witness](cluster-operations.md#an-actor-that-waits-for-its-witness). A write
   that only a second node has is lost for good: the undo has only what is in the
   bucket.

3. Restore. **Everything written since the backup is replaced.** The command
   first makes a backup of the present state, so that you can [undo
   it](#undo-a-restore-in-place).

   ```bash
   wasmkeep backup restore --from s3://archive/shop --from-env archive.env \
     --run RUN_ID --app acme/shop --bucket s3://live/prod --in-place
   ```

   Add `--secrets-key FILE` if the app is [encrypted](#an-encrypted-app). The
   app keeps its present code and secrets. Add `--deploy backup` to bring back
   those of the backup too.

4. Wait for `Restored acme/shop from RUN_ID`. **If it stopped before that,** do
   not start a node: [If a restore stops
   half-way](#if-a-restore-stops-half-way).

5. If it names sharded maps, [repair them](#repair-the-map) before you start the
   nodes.

6. Start the nodes, and check:

   - `wasmkeep cluster status` lists each node as live;
   - a few actors that you know answer with what you expect.

### Restore an app elsewhere

The same, into a place where the app has nothing yet: another bucket, or another
prefix. It refuses a place where the app has actors, code or secrets. If only
the code and secrets are there, `--deploy keep` keeps them, and
`--in-place --deploy backup` replaces them after a backup of them. Both need a
deploy there: if there are only secrets, deploy the app first.

```bash
wasmkeep backup restore --from s3://archive/shop --from-env archive.env \
  --run RUN_ID --app acme/shop --bucket s3://new-bucket/prod
```

- The code and the secrets of the backup come with it. The nodes need the
  secrets key that these secrets are sealed under. The restore names it, unless
  you gave it with `--secrets-key`.
- **Keep the name of the prefix** (`prod` here) and change the bucket. The app's
  secrets open only under the prefix they were made for. Under another one, set
  them again with `wasmkeep secrets reset`.
- If the first app still runs, both copies fire the same alarms. Start the copy
  with `--no-alarms`.

Then go on as from step 4 above.

### Restore a whole cluster

There is no single command for it. Restore each app into the new bucket, then
start the nodes on it. Each command is tested; the steps together are not yet.
Try them once before you need them.

1. Create an empty bucket. [Check it](../deploy/buckets.md). Use the same prefix
   name as before.
2. For each app, run the command of [Restore an app
   elsewhere](#restore-an-app-elsewhere). If it names sharded maps, [repair
   them](#repair-the-map) before you start the nodes.
3. On each node, move the old data directory aside. Do not delete it yet: it may
   have writes that the backup lacks.
4. Start the nodes with the new `--bucket`, the same secrets key and the same
   settings.
5. Check: `wasmkeep cluster status` lists every node and app, and
   `wasmkeep cluster verify --deep --bucket s3://new-bucket/prod` finds nothing
   wrong. Add `--secrets-key FILE` for encrypted apps: without it the command
   exits 2, no verdict. Then call a few actors of each app.

An app started with `--actor` instead of `--app` (`default/default`) cannot be
restored this way. For it, use [a copy made with another
tool](#a-copy-made-with-another-tool).

### What to expect after a restore

- **Due alarms fire, some for the second time.** A webhook or an email sent
  after the backup can be sent again. `serve --no-alarms` starts a node that
  fires none: they wait until a node without the flag runs.
- **A scheduled job** has the same `run_id` for the same date. Use it as the
  provider's idempotency key.
- **Deleted data can be back.** Apply your [list of
  deletions](delete-a-persons-data.md) again before you open the app.
- Old links to files no longer work. WebSocket clients reconnect.
- [Idle expiry](cluster-operations.md#idle-expiry) counts from the restore. An
  actor that nobody calls is deleted once its limit has passed.
- Saved usage counters are not in a backup. What is in the target stays.

If a copy under another name reports that a scheduler row belongs to another
app, delete that row **in the copy**, with the copy's app and bucket, and deploy
again. This loses the job's history, its pause and its request IDs.

```bash
wasmkeep actor delete _jobs/NAME --app acme/copy --bucket s3://new-bucket/prod
```

### Undo a restore in place

`backup restore --in-place` puts a backup of the replaced state in the same
archive, the *undo run*. Its ID is in the archive, in the object
`before-restore/<operation-id>`. Stop the nodes and restore it:

```bash
wasmkeep backup restore --from s3://archive/shop --from-env archive.env \
  --run UNDO_RUN_ID --app acme/shop --bucket s3://live/prod \
  --in-place --deploy backup
```

**The undo run is now the latest run of the archive,** until the next backup is
made. A restore takes it only by its ID: `backup restore` and
`actor restore --from` without `--run` refuse, and name it. `backup verify`
without `--run` checks the last backup before it, and says so.

`--force` lets a restore go on when some actors could not be copied into the
undo run. **It names them: you cannot get those back.** To restore such an undo
run, give `--force` again, also once the first restore is done. `--force` never
allows a running node.

### If a restore stops half-way

**Keep the nodes stopped, and do not delete `apps/acme/shop/restoring` in the
bucket.** It keeps nodes from serving half of the data. As long as it is there,
no node starts the app.

1. **Run the same command again**, with the same options and `--resume ID`, the
   operation ID that it printed. It goes on where it stopped, with the same
   backup, or says `done` if the restore had finished. **Without `--resume`, a
   finished restore starts again**, and replaces what was written since.
2. **If it says `operation already locked`**, a command was killed. Make sure
   that it no longer runs, wait at least 40 seconds, delete only the object
   `apps/acme/shop/restore-lock`, and go back to step 1.
3. **If it cannot finish, or you lost the ID**, read `apps/acme/shop/restoring`.
   It names the `phase`, the `run`, the undo run (`before_restore`) and the ID
   (`nonce`).

| Phase | Restore into an empty place | Restore in place |
| --- | --- | --- |
| `prepare` | Retry, or abort | Nothing is removed yet. Retry, or abort. `--force` accepts an incomplete undo run |
| `clear`, `copy` | Retry, or abort | **The old state is partly gone.** Retry, or restore the undo run as [above](#undo-a-restore-in-place). Abort is refused |
| `abort` | Run the abort again. The restore can no longer go on | |
| No such object | The restore is done, or never began. Look at the state before you start another | The same |

```bash
wasmkeep backup restore --abort --from s3://archive/shop \
  --bucket s3://live/prod --app acme/shop
```

- **Abort of a restore into an empty place** deletes what was copied, with the
  app's code and secrets there unless you gave `--deploy keep`. In `prepare`
  nothing was copied, and it deletes nothing. It needs no access to the archive.
  **If a `wasmkeep` older than 0.31.1 began the restore**, and the app had code
  or secrets there before, an abort in `copy` deletes those too.
- **Abort in place** works only in `prepare`, and keeps the app as it was, files
  included. If it refuses because it cannot keep the files, finish the restore,
  then restore the undo run.
- While an undo is itself cut off, run the exact same undo command again. No
  other run is accepted then.
- If the undo run cannot be read, get access to it back first. Neither `--abort`
  nor `--force` can bring back what is missing.

Do not deploy, change secrets, delete the app or prune the archive during a
restore. This is not supported. A backup of the app fails meanwhile. The next
one after the restore works.

### When a restore is refused

| It says | What to do |
| --- | --- |
| A node of the app still runs, or is not surely stopped | Stop it. If it is gone, `wasmkeep cluster fence NODE`. For a node without a lease, `wasmkeep cluster forget NODE` |
| The app has state there | Add `--in-place` to replace it, or choose another prefix |
| The app has a deploy or secrets there | `--deploy keep` to keep them, `--in-place --deploy backup` to replace them, or another prefix |
| The app has no deploy there | Leave out `--in-place` if nothing of the app is there. Else deploy the app there first |
| The latest run is an undo run | Give `--run RUN_ID` |
| Actors are provisional | [Provisional actors](#provisional-actors) |
| The run is partial or damaged | Choose another run |
| The app was deleted there | Choose another prefix. To use the name again, see [Deleting an app](cluster-operations.md#deleting-an-app) |
| The upgrade floor or a version | [Versions](#versions-and-the-upgrade-floor) |

### How long a restore takes

With *t* the time that your bucket takes to answer one small request:

> 100 × *t*, then (4 × objects + 2 × actors) × *t* / 32

At 200 ms, that is 20 s, then 25 s for each 1,000 objects and 12 s for each
1,000 actors. So 100,000 actors of one object take a little over an hour. That
size was not measured. Add four times the size of the databases over your
bandwidth.

- **In place takes longer:** the old state is backed up and checked first.
- **Progress** goes to stderr every 10 seconds.
- **Disk:** two copies of the largest database and its history, plus 200 MiB, in
  `TMPDIR`. **Memory:** about twice the largest object.
- **A slow link:** each upload must end within 30 seconds. That needs 2.3 Mbit/s
  for an object of 8 MiB, and 85 Mbit/s for one of 300 MiB. Files go in parts of
  16 MiB, which need 4.5 Mbit/s.
- **A bucket that throttles** (`429`, `503 SlowDown`) slows the restore down. It
  adapts by itself.

`verify` takes about (objects + actors) × *t* / 32. `actor restore --from` reads
one index object for each actor of the run: about actors × *t* / 32.

### What the restore waits for

- **Up to 41 seconds after the app's nodes stopped**, before it changes
  anything: a write that a node had sent may still arrive. It does not wait if
  no node of the app ever ran in that bucket.
- **Up to 40 seconds at the end**, if one of its own requests got no answer.
- `--abort` always waits 40 seconds twice.

[ADR
0033](../adr/0033-data-access-export-and-online-backup.md#5-restoring-a-whole-app-from-a-backup)
has the reasons.

### Versions and the upgrade floor

- A restore never lowers the app's [upgrade
  floor](upgrading.md#versions-the-upgrade-floor-and-finalize). It keeps the
  higher one of the backup and the target. **A floor that it raised stays**,
  also after an abort: older nodes can no longer serve the app.
- A `wasmkeep` older than that floor, or than the backup's format, refuses.
  Upgrade the machines that run backups before you finalize an upgrade.
- Each version that it installs is checked like a deploy. If one needs a higher
  floor, finalize the target first, or use `--deploy keep`.
- For a version with scheduled jobs, check the
  [requirements](../build/scheduled-jobs.md).
- If the backup has a class with `writes = "peer-held"` and the target does not
  record heads, [turn that on](upgrading.md#the-recorded-head-ownership-format)
  first. Run no backup meanwhile.

## Keep and remove old backups

Nothing is removed by default. **A removed backup cannot be brought back.**

**With the nightly backup:** add
`--keep-days 7 --prune-env /etc/wasmkeep/prune.env` to it. That file has another
access key for the archive, with LIST, GET, PUT and DELETE, at the same
endpoint. Old backups are removed only after a new one was checked. Incomplete
ones stay: remove them by hand.

**By hand**, with that account's `AWS_*` settings in the environment:

```bash
wasmkeep backup prune --from s3://archive/shop --keep-runs 7
```

`--from` is the prefix that you gave to `--to`. The command keeps the newest 7
finished backups, and the newest 7 without failed actors: only those can be
restored. It also always keeps:

- the latest one;
- every one younger than 24 hours. The time comes from the bucket, so keep the
  clock of your machine right;
- every one that a restore used or made as its undo run. These *pins* never
  expire (`restoring/<run>` and `before-restore/<id>` in the archive). Delete a
  pin only if you will never need to finish or undo that restore.

Prune refuses while an incomplete backup is younger than 24 hours, and if it
finds objects that no backup writes. A backup that runs at the same time as a
prune fails: run it again.

**If `prune-lock` is left behind** by a command that was killed: stop that
command, wait at least 40 seconds, delete **only** `prune-lock`, and prune
again. Do not delete `prunes/` or `prune-done/`.

## Try a change on a copy

A trial is a restored copy that cannot touch the outside world. Use it to test a
new version, or to check a backup. **It holds real personal data.** Keep the
node private, and delete the copy when you are done.

1. Make the copy, in an empty prefix:

   ```sh
   wasmkeep backup create --bucket s3://live/prod --app acme/shop \
     --to s3://archive/prod --secrets-key live.key
   wasmkeep secrets new-key --out trial.key
   wasmkeep backup restore --trial --from s3://archive/prod --app acme/shop \
     --bucket s3://scratch/t42 --from-secrets-key live.key --secrets-key trial.key
   wasmkeep cluster status --bucket s3://scratch/t42
   ```

   `cluster status` shows `trial of RUN`. Add `--run RUN` for an older backup.
   Leave the keys out if the app has no secrets and is not encrypted.

   **Guard `trial.key` like the live key.** For an encrypted app, whoever has it
   and the copy can also open the live app's objects.

2. Give the secrets that the restore lists as missing, with test values. It
   never copies real ones.

3. Start one node, on this machine only. In another shell, deploy your change.
   List every class that you want to keep; this app has one:

   ```sh
   wasmkeep serve --app acme/shop --bucket s3://scratch/t42 --secrets-key trial.key \
     --data-dir ./t42 --listen 127.0.0.1:8181 --node-id trial \
     --advertise http://127.0.0.1:8181 --cluster-plaintext accept
   wasmkeep deploy --app acme/shop --bucket s3://scratch/t42 --actor cart=cart.wasm
   ```

4. When you are done, stop the node and delete the copy:

   ```sh
   wasmkeep app delete --app acme/shop --bucket s3://scratch/t42
   ```

   Then delete the data directory, `trial.key` and, with your bucket's own tool,
   everything left under the prefix.

**What works in a trial:** calls between the app's actors, and its files. **What
does not:** outbound HTTP, database connections, the PostgreSQL change feed,
certificates, alarms, scheduled jobs and `app jobs run`. A browser that opens
the copy's pages can still follow links and run their scripts: use a separate
browser profile, without access to your network.

A trial stays one, whatever you deploy. You cannot restore over it, or use
`--in-place` with it. If it stops half-way, keep `--trial` when you
[resume](#if-a-restore-stops-half-way). Use commands of the same version as the
node.

## Special cases

### An encrypted app

An app whose [state is encrypted](../deploy/encrypting-an-app.md) stays
encrypted in its backups. Give the secrets key to `create`, `verify` and
`restore`:

```bash
wasmkeep backup create --bucket s3://live/prod --app acme/shop \
  --to s3://archive/prod --to-env backup.env --secrets-key secrets.key
# With the archive account's AWS_* settings in the environment:
wasmkeep backup verify --from s3://archive/prod --deep --secrets-key secrets.key
# With those of the cluster's bucket again:
wasmkeep backup restore --from s3://archive/prod --from-env backup.env \
  --app acme/shop --bucket s3://live/recovery --secrets-key secrets.key
```

**If you lose the secrets key, all these backups are lost.** The key opens them
without the live bucket, so keep it away from the archive.

**Checking**

- `--deep` also opens every encrypted file. Do it before a restore. It does not
  go with `--sample`, `--skip-file-bodies` or `--digests-only`.
- Without the key, `verify` checks only that each object is the one that was
  archived, and exits 2: no verdict. `--digests-only` accepts that, and exits 0.
- File names, sizes, times and static assets are never encrypted.

**Restoring**

| Case | What to do |
| --- | --- |
| Into a cluster with another secrets key | `--secrets-key target.key --from-secrets-key secrets.key` |
| The secrets key was changed since the backup | In place, the new key is enough. Elsewhere, and for `verify`, give the old one: `--from-secrets-key` for a restore |
| The backup is older than the encryption, and the app still accepts plain data | It works, but **what comes back is not encrypted** until you convert it. The output counts it |
| The backup is older than the encryption, and the app accepts only encrypted data | Refused. Restore it into another prefix, and encrypt the app there |
| The backup is encrypted, and the target is not | The target is encrypted from then on, for good. Undo and abort do not change that |
| All files of the backup are encrypted, and the target has one in the clear | Refused in place. Abort, and restore into another prefix |
| A node then refuses the app with `went-back` | Restart that node |
| Two buckets behind the same address, such as a tunnel to `localhost` | Give the second another address. If not, the copy shares its data key with the original |

- **The app's secrets keep the key that sealed them.** If the code and secrets
  come from the backup and your nodes no longer have that key, set the secrets
  again with `wasmkeep secrets reset`.
- You can refresh a copy from its app as often as you like, in place. It keeps
  its own keys.
- **A copy elsewhere gets its own data key. If a data key leaked, change it in
  each copy too**, or delete the copy.
- If the leaked key is older than the backup, whoever held it could have written
  false objects into the archive. The restore warns when it relies on such a
  key.
- After a restore in place, an app that accepted only encrypted data can accept
  plain data again. The output says so, with the command that ends it.
- The target's account needs GET, LIST and PUT on `formats/<tenant>/<app>/`. The
  account that `backup create` reads the cluster's bucket with needs GET and
  LIST on `formats/<tenant>/<app>/state-keys/`. Without them it makes no backup
  of an encrypted app.
- Check that the key you give is one that your nodes hold. A new app cannot
  tell.

**If `create` stops at a file that it cannot open**, delete nothing yet. First
give every secrets key that the app has had, and check your rights. If a data key
is missing, bring it back from an earlier backup, or from the bucket's old
versions. Only if nobody has it is the file lost: then delete it.

**On your machine:** while a command runs, `TMPDIR` holds databases in the
clear. They go when it ends. After a power cut or `kill -9` they stay until the
next backup command with the same `TMPDIR`. Use an encrypted disk, local to the
machine: two machines that share the folder could delete each other's files.

**Backups made before the encryption stay readable**, and so does an old
`--cache`. Delete them when you no longer need them.

### Files and assets

A backup has the app's [files](../build/files.md) and [static
assets](../build/static-assets.md). Files over 5 GiB stop it: the command names
them.

- **A file can be newer than the row that names it**, or gone. Files are copied
  after the databases. After a restore, check a file with `head` before you
  trust its row, and run the app's own cleanup of pending uploads ([a row and
  its file](../build/files.md#a-row-and-its-file)).
- A restored file has a new `etag` and date.
- `backup verify` downloads every file, and your provider may bill that.
  `--skip-file-bodies` avoids it, but finds no damaged byte.
- A restore in place reads the backup's files **before** it removes anything,
  and stops at a damaged one. With `--skip-file-bodies` it finds one only once
  the old state is gone.
- A file is restored only if the database of its actor is, and has it.
- If the app uses files and the backup has no list of them, the restore warns
  and goes on.
- A big room can come back with parts that do not agree. It repairs itself.

`runs/<id>/verified` in the archive is the report of the last check that came to
a verdict, at the time `at_ms`. It was a full one if `sample` is `null`,
`file_bodies` equals `files`, and there is no `refused` and no `verdict`.

### A sharded key-value store: hold, then `check`

A sharded map (`kv::Client::on_map`, preview) is several actors: its shards, its
keeper and its directory. A restore puts each one back at its own moment, and a
split or a merge moves rows between them. So after a restore, two parts can
disagree.

**After any restore of a part of a map, or of the whole app, repair the map
before clients use it.** *Holding* a map means that it answers `503` to its
clients until you lift the hold. Deploy nothing else meanwhile.

The map's [operator](../build/sharded-maps.md#check-and-repair-a-sharded-map)
does the work. Deploy it with the app, not on the day of a restore. If it has
`OPERATOR_CALLERS` set, add `_command` to it.

#### Repair the map

One command repairs every map of the app, or those that you name with
`--map CLASS/MAP`:

```bash
wasmkeep map repair acme/shop --bucket s3://live/prod          # what it would do
wasmkeep map repair acme/shop --bucket s3://live/prod --yes
```

- **After a restore of the whole app,** run it before you start the nodes. It
  holds the maps, tells you when to start them, and goes on by itself.
- It leaves a map alone that is clean and open. It holds the others, repairs
  them, lifts the hold and checks again. That takes about a minute.
- **It worked if** it exits 0: every map is clean and open. 2 means that one is
  not. The last lines say which maps are still held, and what to do.
- Stop it at any time with Ctrl-C. What is held stays held. Run it again to go
  on. After a run that was killed, add `--take-over`, once it no longer runs.
- It waits for a node that is silent and not known to have stopped. If that node
  is gone, run the `wasmkeep cluster fence NODE` that it prints.
- It does not lift a hold that you set yourself. But it does open a map that an
  earlier run of it held, if that map has been held ever since. If it cannot
  tell, for example after a rollback or if that run was of a `wasmkeep` before
  0.32, the map stays held: lift that with
  `wasmkeep deploy --lift-hold CLASS/MAP`.

**It can stop with a list of rows** that the map would leave behind: newer ones,
or keys that a client has deleted since. It has done nothing to them, and wrote
the list to a file.

1. Read its text first. It says so if there is a way that loses nothing, mostly
   to put the directory forward again. Take that way.
2. Otherwise export the shards that it names, with `wasmkeep actor export`.
3. Run it again with `--accept FILE`. It goes on with exactly these rows, and
   stops again if one has changed.
4. Those rows are now *aside*: kept, but not served. Compare the export with the
   map, and write again through the map what only the export has.

**If an error ends a repair, keep the map held and run it again.** Between two
steps, two shards can serve the same range. If the same step comes back again
and again, that is a fault in WasmKeep: keep the map held, and report it with
the output of `wasmkeep map check`.

#### If `map repair` leaves a map alone

Its shards are built with older classes that cannot notice a restore. They serve
at once. **Hold that map by hand** (step 1 [below](#restore-one-part-of-a-map))
before you start a node, **and keep it held.** Two shards could serve the same
range and lose acknowledged writes, even when `check` says clean. Move to [the
map components](../build/sharded-maps.md#deploy-a-sharded-map).

#### Restore one part of a map

1. **Hold the map.** Set `WASMKEEP_SHARD_HOLD` to its name in the configuration
   of the shards' class, and deploy it. Use commas for several maps, and not `*`:
   `map repair` refuses that.

   ```bash
   wasmkeep deploy --app acme/shop --bucket s3://live/prod --config kv=hold.env
   ```

   The file replaces the whole configuration of the class. With a project file,
   set `config = "hold.env"` under `[classes.kv]`. Never set the hold in one
   node's `--env` file: another node would serve the map.

2. **Wait 31 seconds,** so that no call from before the hold is still under way.

3. **Restore the part,** to a moment after the last split or merge that it was
   in:

   ```bash
   wasmkeep actor restore kv/users.3 --app acme/shop --bucket s3://live/prod \
     --at 2026-12-24T11:30:00Z
   ```

   **Deploy nothing, and run no repair, until it says that it is done.** The node
   then refuses the restore, or, with a shard built by an older SDK, can miss the
   repair and lose rows. Run no `clear_aside` either: after one that dropped rows
   the restore is *not* refused, and those rows can be lost.

4. **Check.** For about 31 seconds the restored part answers nobody, so `check`
   says `silent`, `no-keeper` or `no-map`. Run it again.

   ```bash
   wasmkeep map check acme/shop --bucket s3://live/prod
   # Found kv/users, highest shard number 7, directory directory/shard:users
   # kv/users: NOT CLEAN
   #   unconfirmed
   #   ... what to do next
   ```

5. **Do what it says,** mostly
   `wasmkeep map repair acme/shop --bucket s3://live/prod --yes`. Check again,
   until it says `Clean. Next: lift the hold`.

6. **Lift the hold.** Take the map out of `WASMKEEP_SHARD_HOLD` and deploy with
   `--lift-hold kv/users`. Check once more. Turn automatic splits on again
   (`Admin::auto`), if the map has them.

You can also call `check` and `repair` from your app. The advice names Rust's
calls: `Admin::repair(7)` is `operator.repair(7, ...)`, where 7 is the highest
shard number that
`wasmkeep actor list acme/shop kv --map users --bucket s3://live/prod` prints.
**Never use both the operator and the app SDK's own `check` and `repair` on one
map.**

#### When `actor restore` refuses a part of a map

It changes nothing and says why. It mostly offers a better moment: take it.

| Reason | What to do |
| --- | --- |
| The map is not held, or for less than 31 s | Hold it, wait, ask again |
| A split or a merge ran within 31 s of that moment | Choose another moment |
| Rows moved to or from this shard since that moment, or nobody can tell | Choose a moment after the last change. With automatic splits, expect this often |
| It is the directory, and the map has changed since | Choose a moment after the last change |
| The part does not follow the rules for a restore of one actor | If it has not run since the last deploy, run `check` once and ask again. Otherwise it needs `--accept-old-rows`: then two shards can serve one range, so keep the map held until it is clean |
| The database cannot be read | Run it again if the bucket did not answer. If the actor is in no map, or is damaged and has to go back, give both flags below. No repair is noticed then |

Two flags go on all the same. **Both can lose acknowledged writes, and nothing
shows it afterwards.**

- `--accept-old-rows`: the shard goes back to before its rows moved. Use it only
  if what was written to them since has no value, or if you know that nothing
  moved.
- `--accept-lost-writes`: the map is not held, or the moment is in the middle of
  a change. With the map held, only [what is left to you](#what-is-left-to-you)
  needs it.

Rows lost this way stay in the history of the shard that had them, as long as
that is kept: `wasmkeep actor export --at` reads it. With `--from`, the moment
is when the backup began. Keep the directory's class on `strict` writes, the
default: with `peer-held` the command can tell less, and refuses more.

#### What `check` says

| Line | Meaning | What to do |
| --- | --- | --- |
| `unconfirmed` | The keeper or the directory was put back. No split or merge runs | `repair`. If the keeper went back to before the map existed, `Admin::setup(1)` first |
| `unconfirmed` and `unnamed N RANGE` | The directory went back to before a change. The shards are fine | **Put the directory forward again**, with the command in the advice. A `repair` now takes good ranges out of service |
| `aside N RANGE` | Shard N keeps rows that it does not serve | Export, compare, then `clear_aside`. They block a later merge |
| `blocked N OP` | A change waits for rows aside to go | Export and clear them, then lift the hold |
| `waits N RANGE`, `change ...` | A shard waits, or a change goes on, after the hold | Nothing |
| `noted OP` | The map notes a change that no shard is in | `repair` |
| `not-compared N RANGE M` | Shard N has rows in a range of shard M, and nobody can tell whose are newer | Export both and compare, before you delete any |
| `left-behind N RANGE M KEYS` | The map was not held, and M lacks keys that N has | Hold the map, then `repair` |
| `silent N`, `no-keeper`, `no-map` | An actor did not answer | Wait 31 s after a restore, or make it reachable. Check again |
| `beyond`, `no-number` | The highest shard number is missing or too low | Give the number that `actor list --map` prints |

A clean `check` compares ranges, not rows. It does not say that the newest rows
are the ones served. [How check and repair
work](../protocols/sharded-maps.md#holding-checking-repairing) has every step.

**`clear_aside` with `Drop` deletes rows for good**; with `Reopen` it serves them
again. Export them first, with the map held.
Give the number of rows that `check` showed: if there are more by now, nothing
is deleted. If you restore the shard after the export, export again.

### What is left to you

`repair` leaves some lines in the report. Fix them by hand, with the map held,
then run `check` again. Export first (`wasmkeep actor export`) what a shard
holds, if it may have taken writes. These restores need `--accept-lost-writes`,
and the command says when they need `--accept-old-rows` too. A held map takes no
writes: write newer keys again once it is clean and you have lifted the hold.

| Line | What to do |
| --- | --- |
| `two`, `unnamed` | Two shards serve the range, or the wrong one does. If the directory was put back, put it forward first (above). Otherwise put back the shard that the directory does not name, to after its change ended. Or restore the whole map to a moment with no change in progress. No rule can choose between two copies that both took writes |
| `none`, `incoming` | No shard serves the range. Put back the shard that the directory names, to after the change that brought it the range. **Never delete an `incoming` range: it can be the only copy** |
| `none` after an `aside` | No complete copy is left in service. Export the rows aside, then put back the shard that the directory names to when it served the range, or the map to when no change ran. See below if the change was cancelled |
| `aside` after a cancelled change | The report is clean. The copy can have writes that the source lost. Export it, and drop it with `clear_aside`. Lift the hold, compare, and write the newer keys again through the map |
| `lost S OP RANGE` | The source `S` has deleted rows that its target does not serve. Export what `S` has left. Put back the **target**, to after it opened the range. Putting back `S` does not help: later writes went to the target. `repair` refuses until this is done |
| `stale S OP RANGE` | The target went back to before the change, and serves older rows than `S` has, or had. Export its rows, then put it back to after it opened the range, or to after the change. If neither history has such a moment, the newer rows are gone, and no command removes the line: lifting the hold then means that you keep the older rows. The map can refuse later splits and merges. `repair` refuses until this is done |
| `grant`, `ungranted`, `orphan` | The keeper and a shard disagree on a change. Put back the one that is wrong, to a moment when both agree. `status` of the keeper and of the shards names the change |

**`none` after a cancelled change:** the range of the source and the copy at the
target can both be aside, and neither is complete. `clear_aside` does not reopen
the target's copy then, nor anything while `check` is incomplete.

1. Export both.
2. Restore the map to before the change, so that the directory names the source.
3. Reopen the source's range with `clear_aside`.
4. Drop the target's copy with `clear_aside`.
5. Once `check` is clean, lift the hold. Write again through the map the keys
   that are newer in the target's export.

### If part of a map was deleted

`check` shows `no-map` without the directory, `unnamed` for a shard that began
again in a split map, or `unconfirmed` for a missing keeper. A clean `check`
does not prove that no rows are gone: a deleted shard answers `404` for its
keys, and takes new writes.

**Only the keeper is gone, and every key is there:** no row is lost.
`Admin::setup` makes it again. The next splits or merges end without effect, one
for each that the map ever had. Ask again until one is made.

**A shard is gone: only a backup has its rows.**

1. [Hold the map](#restore-one-part-of-a-map). Export what each shard has now.
2. Find the newest backup from before the deletion: `wasmkeep backup list`.
3. Put back **every** actor of the map from that one backup. One shard alone
   does not fit the others.

   ```bash
   for actor in kv/users.0 kv/users.1 kv/users directory/shard:users; do
     wasmkeep actor restore "$actor" --app acme/shop --bucket s3://live/prod \
       --from s3://archive/prod --run 20261220T030000Z-1f0c2d3e || break
   done
   ```

   **Go on only when all four say `Restored to txid`.** For one that says
   `Restore requested`, run it again with `--resume ID` in place of `--from` and
   `--run`.
   If it asks for `--accept-old-rows` because the keeper was deleted, give it:
   all go back together here. Restoring the whole app works too.
4. [Repair the map](#repair-the-map), then lift the hold.
5. Write the newer rows of step 1 again through the map.

### An archive in another account, region or endpoint

`--from-env FILE` gives the archive its own settings. The target has those of
the `AWS_*` environment:

```bash
wasmkeep backup restore --from s3://archive/prod --from-env backup.env \
  --run RUN_ID --app acme/shop --bucket s3://live/recovery
```

`backup restore` and `actor restore --from` take it. `backup list`, `verify` and
`prune` open only the archive: put its settings in the environment.

- **It is the file of `backup create --to-env`.** Put the region, the endpoint
  and the keys in it: no `AWS_*` variable of the environment applies to the
  archive.
- **Keep it private** (`chmod 600`). It can have 1 MiB at most. An error names
  its line, and never repeats what is in it.
- **Give the same file again** when you retry, resume or undo. The keys in it
  can change, the endpoint cannot.
- The archive's key needs no DELETE. Also allow `s3:AbortMultipartUpload`, or a
  failed upload can leave parts until a rule of the bucket removes them.

**Refused, before any request:**

- a bucket name in the settings (`AWS_BUCKET`, `AWS_BUCKET_NAME`, `bucket`,
  `bucket_name`);
- any virtual-hosted-style setting, even `false`, and an endpoint that has the
  bucket name in its host. Use the endpoint of the service, such as
  `https://<account>.r2.cloudflarestorage.com` or
  `https://s3.<region>.io.cloud.ovh.net`;
- an endpoint with a path, a query or credentials in it;
- the same bucket name on both sides with the same or overlapping prefixes, also
  at another endpoint. Only AWS and AWS China are known to be apart. Use another
  bucket name or prefix.

### An archive copied under another prefix

You can copy an archive to another prefix or bucket, and use the copy like the
original. Copy everything under its prefix, then run `backup verify` on the
copy. `prune` counts ages from the copy: it keeps every backup for 24 hours, and
refuses for as long if one is incomplete.

### Provisional actors

When a node dies, it can leave an upload that arrives later. Until another node
settles where the actor's history ends, a backup marks that actor *provisional*:
it may lack the last writes that a node had confirmed, or have some that the app
left out. All others are *certified*.

`create`, `list` and `verify` say how many there are, and the log of the nightly
backup too: `verified actors=900 provisional=2 on_witness=1`. A backup with
provisional actors is complete, and `create` exits 0.

- **`backup restore` refuses such a backup.** Take another one. Or add
  `--accept-provisional` to restore these actors as they are.
  `actor restore --from` asks only for its one actor.
- **To settle an actor,** write to it, or let it wake and sleep once. A node
  also settles sleeping ones in the background, up to 500 every half hour. Then
  make another backup.
- **If all of them are provisional,** the backup account cannot read `owners/`,
  or an older `wasmkeep` made the backup.
- If `create` cannot read `formats/` or `nodes/`, it makes no backup. Run it
  again.

**`on_witness`** counts actors whose last writes only a [second
node](../build/what-saved-means.md#peer-held-writes) has. No restore refuses
them. To have these writes in the archive, start that node, call each actor
once, and make another backup.

[Which history is the
actor's](../protocols/hand-over.md#which-history-is-the-actors) explains the
rule.

### Limits of a backup

| Limit | If you reach it |
| --- | --- |
| 2 GiB for a database, 5 GiB for a file | The backup fails, and names it |
| 32 MiB of object listing for one actor. A test had 73,126 objects | Reduce its write rate, or the cluster's `--history-retention-secs`, let the cleanup run, and retry |
| 8 MiB of metadata for one actor | The same |
| 1 GiB of actor metadata for one backup, 64 MiB for each index | Back up the apps one by one |
| 24 hours to finish | Start again |

A backup copies up to 16 actors at once. If the cluster removes history while
the backup reads it, the backup lists the actor again, up to 8 times. Keep
`--history-retention-secs` at an hour, the default, for databases up to 1 GiB.
An app deleted or created again during the backup fails it.

## A copy made with another tool

`backup create` is the way to copy a running cluster. You can also copy the
whole bucket with an S3 tool, **if every node is stopped**. It is the only way
for an app started with `--actor`. The example uses
[rclone](https://rclone.org). No test runs it: prove your copy with a restore.

### Copy the bucket

1. Stop every node cleanly.
   `wasmkeep cluster status --bucket s3://acme-wasmkeep/prod` must show no live
   node and exit with 1. If a node logged
   `shutdown: some actors did not finish in time`, some plain writes can be
   missing.
2. Run no `wasmkeep deploy` or `wasmkeep secrets` meanwhile. Copy, and compare:

   ```bash
   rclone copy src:acme-wasmkeep/prod dst:acme-wasmkeep-backup/2026-11-12/prod
   rclone check src:acme-wasmkeep/prod dst:acme-wasmkeep-backup/2026-11-12/prod
   ```

3. Check it:
   `wasmkeep cluster verify --deep --bucket s3://acme-wasmkeep-backup/2026-11-12/prod`.
   An encrypted app opens only under its own prefix (`prod`): check it once it is
   restored, with `--secrets-key FILE`.
4. Start the nodes again.

**A copy of a running cluster is not a backup.** Some actors in it may not
restore, and records can disagree. Nothing tests such a copy.

### Restore such a copy

**Every write since the copy is gone.**

1. **Stop every node.** `wasmkeep cluster status` exits with 1.
2. **Copy into an empty prefix, never over the damaged one.** Newer objects left
   there would win over those of the copy. Keep the prefix's name (`prod`).
   Under another one an encrypted app does not open, and secrets need
   `wasmkeep secrets reset`.

   ```bash
   rclone copy dst:acme-wasmkeep-backup/2026-11-12/prod src:acme-wasmkeep-restored/prod
   ```

3. **Move each node's data directory aside.** If you leave it, actors created
   after the copy can come back from the disk. A node that has seen an app more
   encrypted than the copy says refuses it, and names the file to remove.
4. **Start the nodes** on the new prefix, with the same node IDs, once the copy
   is complete.
5. **Check.** `wasmkeep cluster status` shows every node live, and the version
   of the copy. Call a few actors that you know.

Alarms that came due since then fire. The copy's secrets and version are back
too. A node that was draining drains again: `wasmkeep cluster undrain NODE` ends
that. An actor that names a node which never comes back waits until that node is
[fenced](cluster-operations.md#fencing-and-forgetting-a-node).

Copying one actor's old objects under a running cluster changes nothing. Use
[`actor restore`](#restore-one-actor).

### Bucket versioning

With versioning, a bucket keeps what was deleted or replaced, so the provider's
tools can rebuild every key as it was at one moment. WasmKeep has no command for
this, and no test. If you do it:

- Start the nodes with **an empty data directory**, even under the same prefix.
  A node could otherwise go on from a newer file on its disk.
- Set a rule that removes old versions. Without one the bucket only grows. Its
  age is how far back you can go.
- **Deleted data stays in the old versions** until that rule removes it.

## What is in the bucket

Everything is under the prefix of `--bucket`. `R` is `state/<tenant>/<app>/`,
one for each app (`default/default` for `--actor`).

| Keys | What |
| --- | --- |
| `R actors/<class>/<name>/wal/`, `.../snapshot/` | The actor's history: its writes, and its whole database every 64 writes. Never changed, only [cleaned up](cluster.md#history-in-the-bucket) |
| `R owners/` | Which node holds each actor |
| `R blobs/`, `R blob-usage` | The app's [files](../build/files.md), and their count |
| `R alarms/` | Pending alarms |
| `R moves/`, `R deletes/`, `R restores/` | Requests of your commands. They go when done or expired |
| `R ended/`, `R generation-floor`, `R restored-to`, `R was-restored`, `R leases/` | Records of ended actors and of restores |
| `apps/<tenant>/<app>/` | Versions, configuration, sealed secrets, and which version is current |
| `formats/<tenant>/<app>/` | The [upgrade floor](upgrading.md#versions-the-upgrade-floor-and-finalize), format settings and data keys |
| `usage/<tenant>/<app>/` | [Usage counters](monitoring.md#saved-app-usage), kept for 13 months |
| `changes/` | [Who changed what](changes.md) |
| `nodes/`, `control/`, `cluster/` | Nodes and their leases, drain requests, the secret between nodes |
| `probe/`, `diagnose/` | Test objects. They go right after, except one small object for each app that was deleted |

**Whoever can read the bucket, or a copy of it, can read every actor that is not
encrypted, and the secret between nodes.** Protect both the same way
([security](../reference/security.md)).

An archive has another layout. Never start a node on it.

## The drill that tests WasmKeep

`./scripts/check.sh --s3` runs `scripts/drills/backup-restore.sh`: it backs up a
small cluster under writes, restores it elsewhere, and checks that every durable
write confirmed before the backup is there. [Its
times](../about/measurements.md#a-restore-drill-against-a-real-bucket) on a real
bucket are in the benchmarks. It tests its own small app, not yours, and no
secrets.

- It needs the Rust toolchain with `wasm32-wasip2`, Python 3 and the AWS CLI.
  Use a test bucket and test credentials (`WASMKEEP_TEST_S3_BUCKET`).
- If it is killed, delete its `restore-drill-<random>/` prefix by hand.
- `SOAK_RESTORE_DRILL=1 ./bench/soak.sh` runs it during a soak. A remote soak
  also needs `WASMKEEP_SOAK_BUCKET=s3://BUCKET/PREFIX`, with the app
  `restore-drill/fixture` deployed there: class `t` alone, the same component
  file, no front.
- To run it against a soak that is already going, give it the counts that were
  confirmed before it starts, as JSON (`{"/actor/t/s123-0/durable": 41}`):

  ```sh
  ./scripts/drills/backup-restore.sh --source s3://test/soak-run --acks drill-acks.json
  ```
