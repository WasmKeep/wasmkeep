# Upgrading to 0.23

This page covers the upgrade from 0.22 to 0.23. The previous page is
[upgrading to 0.22](upgrading-to-0.22.md).

**First finalize at 0.22, then 0.23, one node at a time** ([the order](#the-order)). A node of 0.23 does not start for an
app whose upgrade floor is still 0.21, nor beside a node of 0.21.

**If you do nothing but the upgrade, nothing changes.** Nodes serve as before, nothing in the bucket changes its form, and
every component that you deployed runs on as it is. 0.23 is about building an app: what is new is in the SDKs and in the
`wasmkeep` command on your own machine.

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [The page's client of a big room](#the-pages-client-of-a-big-room) (`RoomClient`, TypeScript) | It stops when its access has ended, and has two more states | You build a page with it |

## The order

1. **Finalize every app at 0.22,** with the `wasmkeep` of 0.22, once every node runs it:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. **Ask the new command, before you install 0.23 on a node.** On any machine that has the `wasmkeep` of 0.23:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   It only reads. Each app says `floor: 0.22`. One that says `floor: 0.21` was not finalized: no node of 0.23 starts
   for it.
3. **Make a backup** ([back up and restore](backup-and-restore.md)).
4. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.23
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

5. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
6. **Finalize again,** with the `wasmkeep` of 0.23, when every node runs 0.23 and you will not go back.

While both versions run, both serve, an actor moves from one to the other, and deploys work with the command of either.
No actor is moved to even out the load until every node has one version.

| From this moment | You cannot | You still can |
| --- | --- | --- |
| An app is finalized at 0.22 (step 1) | Start a node of 0.21 for it | Stay on 0.22 for as long as you want |
| A node runs 0.23 (step 4) | Nothing is lost by that alone | Put that node back to 0.22, the same way, one node at a time |
| An app is created by 0.23 while no node of 0.22 is live under the prefix | Serve **that app** with 0.22: it begins finalized at 0.23 | Put the nodes back for every other app |
| An app is finalized at 0.23 (step 6) | Start a node of 0.22 for it | Restore a backup from before into another prefix, and serve that with 0.22 |

So create no app between steps 4 and 6 with every node of 0.22 stopped, if you may still go back.

## What to build again

Nothing, for the upgrade. When you build a page or a front with the SDK of 0.23, look at the next part.

### The page's client of a big room

`RoomClient` tried for ever to join a room that it was no longer let into. It stops now, and `onState` says why:

| State | When | What to do |
| --- | --- | --- |
| `signed-out` | The front answered `401` or `403` twice in a row to the history, which the client also asks after two joins that failed; or `401` twice to a message that it sent | Let the user sign in again, then call `connect()` |
| `ended` | The room closed the connection with 4403, as `disconnect` does | The same, once this user is let in again |

- **Let your front judge the history as it judges the join.** A browser cannot see why a join was refused, so the client
  asks the history. If that is open to somebody whose join you refuse, the client goes on trying, as before.
- If you `switch` over the states in TypeScript, add these two.

## What is new

- **[A test kit](../build/testing.md):** your app on a real node that dies at the write you choose, in your own test runner,
  from six languages. It needs the `wasmkeep` command of the same version.
- **[Live data in a page](../designing-for-hot-actors.md#the-pages-half):** `live` and `openRoom` in `@wasmkeep/sdk/browser`,
  with React hooks. They need three routes of your front, which [one call](../designing-for-hot-actors.md#the-fronts-half)
  serves in every language. The room's classes that you have deployed stay.
- **An install script for Linux,** `scripts/install.sh` of the repository, for one machine or, with `--server`, for
  [one node](single-node.md). It does no upgrade of a cluster: it leaves a service that runs alone, and refuses an older
  version over a newer one.

## What of this was run

**With the binaries,** the published 0.22.0 and a build of 0.23 before its release, three nodes on one machine and an S3
server for tests: each node moved to 0.23 while clients read, wrote and stayed connected; one put back to 0.22.0 and
moved again; deploys and secrets by the commands of both; the finalize, which refuses beside a node of 0.22.0; after it a
node of 0.22.0 is refused, and so is one of 0.21.1. No app in it was encrypted.
