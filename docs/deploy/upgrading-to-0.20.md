# Upgrading to 0.20

This page covers the upgrade from 0.19 to 0.20. The previous page is
[upgrading to 0.19](upgrading-to-0.19.md).

**First 0.19, then finalize, then 0.20.** 0.20 takes an app over from 0.19 on, and no longer has the code
for what older versions left. An app that was not finalized at 0.19 is refused, and nothing is written.
From 0.19.0, go to 0.19.1 or later first.

Your components run on 0.20 as they are. What changes in your code when you build it with the SDK of 0.20 is in the
[notes of 0.20](../../CHANGELOG.md), by language. This page is about the nodes, the bucket and the commands.

**Look at each line of this table before the first node:**

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [Apps that are not finalized at 0.19](#the-order) | A node, a server and a command that writes refuse them | Every app in a bucket, also one that no node serves |
| [A data directory from before 0.4](#what-only-019-can-still-do) | 0.20 does not start over it | It has a folder `actors/TENANT/` |
| [`cluster records backfill`](#what-only-019-can-still-do) | It is gone | You want the last objects of actors that ended before 0.15 removed |
| [`cluster verify`](operating.md#2-a-cluster-verify) | It ends with 3, not 0, while writes may be on the disk of a live witness only | A job looks at its exit code, and a class is `peer-held` |
| [`cluster status`](#while-both-versions-run) | It shows six words at most for a node, not all | A script looks for one, such as `restore-wait` |
| `cluster upgrade status --json` | `too_old` in place of `markers` | A script reads it |
| Alerts and dashboards | `wasmkeep_node_lease_removals_total` has no `outcome="blocked"`; [the reason](../monitoring.md) for an app that a node may not serve has another text | You match one of them |
| [The hold of a sharded map](backup-and-restore.md#a-sharded-key-value-store-hold-then-check) (preview) | A deploy with the `wasmkeep` of 0.20 lifts it only with `--lift-hold`. One of 0.19 still lifts it by leaving it out, and one of 0.20.0 opens each map that the value names no more | An app has a map. Upgrade no node while one is held |
| [The operator of a sharded map](../kv-and-queues.md#the-operator-of-a-map) (preview) | Go, Python, C and Zig have no `repair` of their own any more. It has to be there before a restore | An app has a map. Deploy it with the map |
| A restore of the whole app | Each actor notices it, if both the command and the nodes are of 0.20 | You restore apps whose actors count something: do it after step 6 |

## The order

1. **Go through the table above, and finalize every app at 0.19,** with the `wasmkeep` of 0.19 (0.19.1 or later), once every node runs it:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

   An app that no node serves needs it too: start it once on 0.19 first.
2. **Ask the new command, before you install 0.20 on a node.** On any machine that has the `wasmkeep` of 0.20:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   It only reads. It ends with every app that 0.20 would refuse, dormant ones included, each with the reason
   and the way on, and exits with 1 if there is one ([apps from before
   0.19](../cluster-operations.md#apps-from-before-019)).
3. **Do what only 0.19 can still do,** if it concerns you ([below](#what-only-019-can-still-do)).
4. **Make a backup** ([back up and restore](backup-and-restore.md)).
5. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.20
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

6. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
7. **Finalize again,** with the `wasmkeep` of 0.20, when every node runs 0.20 and you will not go back.

## What cannot be undone, and from when

| From this moment | You cannot | You still can |
| --- | --- | --- |
| An app is finalized at 0.19 (step 1) | Start a node older than 0.19 for it | Stay on 0.19 for as long as you want |
| A node runs 0.20 (step 5) | Nothing is lost by that alone | Put that node back to 0.19 (0.19.1 or later), the same way, one node at a time |
| An app is created, or restored into a place that held nothing, by 0.20 while no node of 0.19 is live under the prefix | Serve **that app** with 0.19: it begins finalized at 0.20 | Put the nodes back for every other app |
| An app is finalized at 0.20 (step 7) | Start a node of 0.19 for it | Restore a backup from before into another prefix, and serve that with 0.19 |

So create no app between steps 5 and 7 with every node of 0.19 stopped, if you may still go back.

## What only 0.19 can still do

**The data directory of a server from before 0.4.** A folder `actors/TENANT/` in a data directory holds
databases that no version since 0.4 has moved. Start once on 0.19 with the same options. 0.20 refuses to start
over it, names the folder, and changes nothing there. If you do not need that data, move the folder out of the
data directory.

**The records of actors that ended before 0.15.** `wasmkeep cluster records backfill` is gone. It put those
actors on the list by which the nodes remove an ended actor's last objects. Without it, they stay in the bucket: small, and
harmless. If you want them removed, run it on 0.19, for each app
([more](../cluster-operations.md#the-records-of-actors-that-ended)).

**An app in the bucket layout from before 0.4.** 0.20 refuses it as too old, like any app that was not finalized
at 0.19.

## While both versions run

`actor restore` works, with the command of either version. For an actor that a node of 0.19 holds, it can
wait up to 41 s after that node started, as before; a node of 0.20 carries it out at once. A restored actor waits
31 s before it runs again, on both.

The `cluster status` of 0.20 shows fewer words for every node: only those that a setting, a missing listener or a
missing key can take away. Every node of 0.19 or later has the others.
