# Upgrading to 0.25

This page covers the upgrade from 0.24 to 0.25. The previous page is
[upgrading to 0.24](upgrading-to-0.24.md).

**First finalize at 0.24, then 0.25, one node at a time** ([the order](#the-order)). A node of 0.25 does not start for an
app whose upgrade floor is still 0.23, nor beside a node of 0.23.

**Before you upgrade the `wasmkeep` command, give its keys one more right** ([a record of changes](#a-record-of-changes)).
Without it, a deploy or a change to secrets is refused. Backups are not concerned.

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [A record of changes](#a-record-of-changes) | Commands that change something write to `changes/` first | The keys of your operators or of CI may write to parts of the bucket only |
| [Usage per app](#usage-per-app) | Nodes write to `usage/` every five minutes | The keys of your nodes may write to parts of the bucket only |
| [A node with an older disk](#a-node-with-an-older-disk) | It waits, where it answered without the last writes | You use `peer-held` classes and restore machines from snapshots |
| [Downloads through a node](#downloads-through-a-node) | At most 512 at once | You serve many files through node links |

## The order

1. **Finalize every app at 0.24,** with the `wasmkeep` of 0.24, once every node runs it:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. **Ask the new command, before you install 0.25 on a node.** On any machine that has the `wasmkeep` of 0.25:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   It only reads. Each app says `floor: 0.24`. One that says `floor: 0.23` was not finalized: no node of 0.25 starts
   for it.
3. **Make a backup** ([back up and restore](backup-and-restore.md)).
4. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.25
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

5. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
6. **Finalize again,** with the `wasmkeep` of 0.25, when every node runs 0.25 and you will not go back.

While both versions run, both serve, an actor moves from one to the other, and deploys work with the command of either.
No actor is moved to even out the load until every node has one version.

| From this moment | You cannot | You still can |
| --- | --- | --- |
| An app is finalized at 0.24 (step 1) | Start a node of 0.23 for it | Stay on 0.24 for as long as you want |
| A node runs 0.25 (step 4) | Nothing is lost by that alone | Put that node back to 0.24, the same way, one node at a time |
| An app is created by 0.25 while no node of 0.24 is live under the prefix | Serve **that app** with 0.24: it begins finalized at 0.25 | Put the nodes back for every other app |
| An app is finalized at 0.25 (step 6) | Start a node of 0.24 for it | Restore a backup from before into another prefix, and serve that with 0.24 |

So create no app between steps 4 and 6 with every node of 0.24 stopped, if you may still go back.

## What to change

### A record of changes

Give the keys that run `deploy`, `secrets` and the other [recorded commands](changes.md#what-the-cli-records) the right to
create objects under `changes/`: `s3:PutObject` with `If-None-Match: *` ([example](buckets.md#change-history)). Do it before
you upgrade the command. If a rollback cannot wait for the right, `--allow-unrecorded` goes on without a record.

Name yourself with `--operator` or `WASMKEEP_OPERATOR`. Otherwise the record has the login name of the machine.

### Usage per app

Nodes save what each app used under `usage/`. A node whose keys may not write there says so once an hour in its log and
serves as before. Nothing is lost but these numbers.

### A node with an older disk

If you put a node's machine back from a snapshot, its newest writes for other nodes may be missing. It finds that out now
before it answers, and an actor that needs the right disk answers 503 until that is back.
[What to do](../cluster-operations.md#a-witness-with-an-older-disk).

### Downloads through a node

A node serves at most 512 downloads at once through its links, and answers `503` with `Retry-After` to the next. If you
need more, set `--max-open-downloads`.

## What is new

- **[Who changed what](changes.md):** `wasmkeep app changes`.
- **[What each app uses](../monitoring.md#live-app-usage):** live on the metrics page, and by day or month with
  `wasmkeep app usage`.
- **[21 alerts](../monitoring.md#alerts-worth-having)** in place of 12. The twelve keep their names and limits.
- **Seeking in a video and resuming a download** through a node's links ([files](../files.md#parts-of-a-file)), and
  `wasmkeep app files`, which counts what an app stores.

## What of this was run

**With the binaries,** the published 0.24.0 and a build of 0.25 before its release, three nodes on one machine and an S3
server for tests: each node moved to 0.25 while clients read, wrote and stayed connected; one put back to 0.24.0 and
moved again; nodes killed while a peer held their newest writes; deploys, secrets and backups by the commands of both; the
finalize, which refuses beside a node of 0.24.0; after it a node of 0.24.0 stops by itself, and one of 0.23.1 does not
start. The keys had every right on the bucket, no app was encrypted, and no disk was put back from an older copy.
