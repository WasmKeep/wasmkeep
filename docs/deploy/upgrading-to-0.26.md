# Upgrading to 0.26

This page covers the upgrade from 0.25 to 0.26. The previous page is
[upgrading to 0.25](upgrading-to-0.25.md).

**First finalize at 0.25, then 0.26, one node at a time** ([the order](#the-order)). A node of 0.26 does not start for an
app whose upgrade floor is still 0.24, nor beside a node of 0.24.

**If you do nothing but the upgrade, your apps run on as they are.** Nodes need no new right on the bucket, nothing in it
changes its form, and every component that you deployed runs as before. Everything [new](#what-is-new) is off until you choose it.

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [After a node's death](#after-a-nodes-death) | Its actors are free after about 15 to 16 s, and no longer up to 21 | You have alerts or tests that go by the old time |
| [Connections to the bucket](#connections-to-the-bucket) | A node prefers the quick ones, and closes slow idle ones | You limit or count connections to your bucket |
| [Clocks](#clocks) | Nodes compare them and warn; a clock that is set back gives a node no more time | Your machines set their clock by `systemd-timesyncd`, or by none |
| [Creating an encrypted app again](#creating-an-encrypted-app-again) | `deploy --recreate` needs the secrets key | You ran `state seal`, and delete apps to use their name again |
| [Alerts](#alerts) | New ones, for certificates, clocks and scheduled backups | You use our alert rules |

## The order

1. **Finalize every app at 0.25,** with the `wasmkeep` of 0.25, once every node runs it:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. **Ask the new command, before you install 0.26 on a node.** On any machine that has the `wasmkeep` of 0.26:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   It only reads. Each app says `floor: 0.25`. One that says `floor: 0.24` was not finalized: no node of 0.26 starts
   for it.
3. **Make a backup** ([back up and restore](backup-and-restore.md)).
4. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.26
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

5. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
6. **Finalize again,** with the `wasmkeep` of 0.26, when every node runs 0.26 and you will not go back.
7. **Only then** choose what is new: [what needs step 6](#what-is-new).

While both versions run, both serve, an actor moves from one to the other, and deploys work with the command of either.
No actor is moved to even out the load until every node has one version.

### Going back

| From this moment | You cannot | You still can |
| --- | --- | --- |
| An app is finalized at 0.25 (step 1) | Start a node of 0.24 for it | Stay on 0.25 for as long as you want |
| A node runs 0.26 (step 4) | Nothing is lost by that alone | Put that node back to 0.25, the same way, one node at a time |
| An app is created by 0.26 while no node of 0.25 is live under the prefix | Serve **that app** with 0.25: it begins finalized at 0.26 | Put the nodes back for every other app |
| An app is finalized at 0.26 (step 6) | Start a node of 0.25 for it | Restore a backup from before into another prefix, and serve that with 0.25 |

So create no app between steps 4 and 6 with every node of 0.25 stopped, if you may still go back.

**Going back with an app that has queues.** This is about your app's code, and not about the nodes. A queue class that you
build with the SDK of 0.26 adds a column to its table. You can deploy the build with the SDK of 0.25 again, at any time and
as often as you like: it leaves the column alone, no message is lost, and a worker can still acknowledge what it holds
([what happens to leases](../kv-and-queues.md#consistency-and-failure)). What comes back are the faults of the old queue: a
lease that is forgotten in a crash, a push that waits for the next send, and a message close to 16 MiB that stops its
queue. If such a large one was already moved to the dead letters, the old SDK cannot list them.

**Before you put a node back, take what is new out of its settings.** 0.25 does not know it, and does not start:

- the options for HTTPS (`--https-listen`, `--http-listen`, `--tls-cert`, `--tls-key`, `--acme-webroot`,
  `--https-public-port`, `--max-connections-per-address`), and in a node file `https`, `http`, `acme-webroot`,
  `max-connections-per-address` and `[[certificate]]`. Your proxy has to be back first;
- `requests-per-second`, `request-burst`, `actor-cpu-budget-ms`, `sql-cpu-budget-ms` and `max-sql-in-flight` in a node file.

## What changes by itself

### After a node's death

The other nodes used to look at a dead node's lease every 3 s. Now they look at the moment when it ends. So its actors are
free 15 to about 16 s after its last heartbeat, where it was 15 to about 21 s. Then comes the restore, as before.

**An actor with a long history is back sooner.** If the bucket takes 100 ms or longer for a page of 1,000 objects, the
restore asks for all parts of the list at once. With a bucket in another town, 10,000 objects were listed in 0.8 s in
place of 4.2. Each part counts in `wasmkeep_bucket_requests_total`, so the `list` numbers rise a little; what the bucket
bills is one request more for such a restore.

**A quick restart is quick.** From 0.21 to 0.25 a stop within 40 s of a start never counted as complete, on a bucket that
honours `If-Match` on a delete, and the next start waited about 15 s for the lease before it.

Two new metrics, `wasmkeep_takeover_seconds` and `wasmkeep_restore_part_seconds`, say what the pause is made of
([monitoring](../monitoring.md)).

### Connections to the bucket

A node measures up to 32 connections to its bucket, a command up to eight, and sends small requests on the quick ones. It
closes an idle one that stays slow, at most one in 30 s. It makes no request more, and a request never waits for a
connection. If this hurts, set `WASMKEEP_BUCKET_PREFER_FAST=0` and restart
([how a connection is chosen](buckets.md#connection-choice)).

## What to look at

### Clocks

**Set the clock of every machine by a time service.** At the default timings nodes stay safe while their clocks are
less than 7 s apart.

- **A clock that is set back no longer gives a node more time.** While its bucket was away, a node whose clock somebody
  set back could go on for longer than its lease, and another node could take its actors meanwhile. It now
  counts by a second clock too, which nobody can set. You have nothing to do.
- **Know what sets your clocks.** `systemd-timesyncd` sets a clock at any time, back as well, once it is 0.4 s off.
  `chrony`, as Debian sets it up, does so in its first three updates only, and later slows the clock down or speeds it up.
- **A node now says how far its clock is off** from the others: a line in its log from 1 s on, a line of
  `wasmkeep cluster status`, and the metric `wasmkeep_clock_offset_milliseconds`. It does nothing else about it
  ([details](../protocols/leases.md#a-clock-that-is-off)). Nodes of 0.25 say nothing, so it is complete once all run 0.26.

### A witness on an almost full disk

This is for apps with `writes = "peer-held"`. A node keeps 4 MiB beside what it holds for other nodes, so that it can still
let go of it, and hand it over, when its disk is full. Until it has them it holds nothing new, and a write waits for the
bucket: in [our kill test of 0.25.0](../../bench/results/2026-12-28-v0.25.0-kill-test/verdict-starts.txt) that took 92 ms in
the median, in place of 7. A node of 0.25 went on until the disk was full.

**So look at the disk of each node before you upgrade.** With less than 1 GiB free, or a twentieth of the disk if that is less, a
node cannot set the 4 MiB aside, and holds nothing for others until it can. It then logs so once, and `wasmkeep_witness_reserve_missing` is 1
([details](../protocols/witnesses.md#a-full-disk)).

### Creating an encrypted app again

An app whose state was encrypted, deleted and created again under the same name, still opened the old app's state, if
somebody who can write to your bucket had kept a copy and put it back. `deploy --recreate` now draws a new data key, and
the new app takes nothing under an older one. For that it needs the secrets key:

```bash
wasmkeep deploy --app acme/shop --bucket s3://BUCKET/PREFIX --recreate --secrets-key /etc/wasmkeep/secrets.key ...
```

- **Put the option into your scripts.** Without it the command refuses, and changes nothing.
- **Use the command of 0.26.** An older one still creates the app without a new data key.
- **Did you create an encrypted app again with 0.22 to 0.25?** `rotate-key` and its `--finish` close it from then on.
  [What they cannot tell you](encrypting-an-app.md#deleting-the-app-and-using-its-name-again) is whether somebody put something back before.
### Alerts

Our [rules](../monitoring.md#alerts-worth-having) have new ones:

- `WasmKeepCertificateEnding`: a certificate ends within 14 days and was not renewed;
- `WasmKeepCertificateRefused`: a node has not taken the new files of a certificate for an hour;
- `WasmKeepClockOff`: a node's clock is more than a second off from the others' for five minutes;
- one for [scheduled backups](backup-and-restore.md) without a verified run for 26 hours.

## What is new

Each is off until you choose it.

| What | From when on |
| --- | --- |
| **[HTTPS without a proxy](https.md):** a node serves it with a certificate that you bring | As soon as that node runs 0.26 |
| **[Limits for each app](several-apps.md):** requests per second, CPU for each event, and SQLite work, in the node file | Once every node runs 0.26. One without the limits passes requests on without counting them |
| **[Scheduled jobs](../scheduled-jobs.md):** an app calls its actors on a cron schedule | Once the app is finalized at 0.26 |
| **[An app encrypted with its files](encrypting-an-app.md#a-new-app-with-its-files):** one that begins so, `deploy --encrypt` | Once every node that is to serve it runs 0.26, and every machine that backs it up. Its first deploy sets its floor to 0.26 by itself. The files of an app that is there cannot be encrypted yet |
| **[Backups on a schedule](backup-and-restore.md):** `backup schedule` makes one, reads all of it back and says when the last good one was | At once; it needs no node |

**Jobs and encrypted files need the floor of 0.26,** and that floor never goes down. So decide about going back before you
finalize: an app with either cannot be served by 0.25 again.

## What of this was run

**With the binaries,** the published 0.25.0 and a build of 0.26 before its release, three nodes on one machine and an S3
server for tests: each node moved to 0.26 while clients read, wrote and stayed connected; one put back to 0.25.0 and
moved again; nodes killed while a peer held their newest writes, and every write that was confirmed was in the bucket
afterwards; deploys, secrets and drains by the commands of both; the finalize, which refuses while a stopped node of
0.25.0 is all there is; after it a node of 0.25.0 stops by itself. An app that 0.25.0 had encrypted was backed up by
0.25.0, and that backup was checked by the command of 0.26.

**Not run in this test:** the features of 0.26 on a cluster of both versions, HTTPS and limits among them; a bucket of a
provider; keys with fewer rights on the bucket than all; a disk put back from an older copy.
