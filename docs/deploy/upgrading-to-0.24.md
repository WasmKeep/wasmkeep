# Upgrading to 0.24

This page covers the upgrade from 0.23 to 0.24. The previous page is
[upgrading to 0.23](upgrading-to-0.23.md).

**First finalize at 0.23, then 0.24, one node at a time** ([the order](#the-order)). A node of 0.24 does not start for an
app whose upgrade floor is still 0.22, nor beside a node of 0.22.

**If you do nothing but the upgrade, nothing changes.** Nodes serve as before, nothing in the bucket changes its form, and
every component that you deployed runs on as it is.

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [The error of an outgoing request](#the-error-of-an-outgoing-request) | It is a type that says what happened, no longer a text alone | You build again in Rust, C or Zig, and your code calls `http::fetch` |
| [What you build with the new SDK](#build-again-after-the-nodes) | It may need a node of 0.24 | You use something new of 0.24 |
| [An encrypted app](#an-encrypted-app) | A node that comes back after a pause asks the others first | You ran `state seal` |

## The order

1. **Finalize every app at 0.23,** with the `wasmkeep` of 0.23, once every node runs it:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. **Ask the new command, before you install 0.24 on a node.** On any machine that has the `wasmkeep` of 0.24:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   It only reads. Each app says `floor: 0.23`. One that says `floor: 0.22` was not finalized: no node of 0.24 starts
   for it.
3. **Make a backup** ([back up and restore](backup-and-restore.md)).
4. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.24
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

5. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
6. **Finalize again,** with the `wasmkeep` of 0.24, when every node runs 0.24 and you will not go back.

While both versions run, both serve, an actor moves from one to the other, and deploys work with the command of either.
No actor is moved to even out the load until every node has one version.

| From this moment | You cannot | You still can |
| --- | --- | --- |
| An app is finalized at 0.23 (step 1) | Start a node of 0.22 for it | Stay on 0.23 for as long as you want |
| A node runs 0.24 (step 4) | Nothing is lost by that alone | Put that node back to 0.23, the same way, one node at a time |
| An app is created by 0.24 while no node of 0.23 is live under the prefix | Serve **that app** with 0.23: it begins finalized at 0.24 | Put the nodes back for every other app |
| An app is finalized at 0.24 (step 6) | Start a node of 0.23 for it | Restore a backup from before into another prefix, and serve that with 0.23 |

So create no app between steps 4 and 6 with every node of 0.23 stopped, if you may still go back.

## What to change

### Build again after the nodes

Deploy a component that uses something new of 0.24 only once every node runs 0.24. A node of 0.23 does not have the
functions that it calls, and cannot run it. What you built before runs on both.

### The error of an outgoing request

- **Rust:** `http::fetch` and `fetch_all` return `http::FetchError` in place of `String`. `?` still works in a function
  that returns a string as its error, and `.into()` makes the string. A response that your code writes out field by field
  needs the new field `truncated`.
- **C and Zig:** build your code again together with the headers of the SDK of 0.24.

The error has a kind and says whether the request may have been sent
([outgoing HTTP](../reference/api.md#outgoing-http)). Before you repeat a payment, look at that.

### An encrypted app

Upgrade every node soon: what is mended holds only once every node runs 0.24. After a pause that is longer than its lease,
and at each start, a node reads one object more and lists the nodes before it acquires actors. If it cannot, it asks
again, and the other nodes serve. [ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)
says what stays open.

## What is new

- **[Workflows with named steps](../named-steps.md)** in Rust, Python, Go, C and Zig. Deploy `workflow.wasm` of the
  release as the engine.
- **[Calling outside APIs](../apis-outside.md):** requests that say what happened, streamed answers and checked webhooks, with a
  [shop](../../examples/shop) as an example.
- **[An external S3 bucket](../connect-s3.md)** for actors and fronts.

## What of this was run

**With the binaries,** the published 0.23.1 and a build of 0.24 before its release, three nodes on one machine and an S3
server for tests: each node moved to 0.24 while clients read, wrote and stayed connected; one put back to 0.23.1 and
moved again; nodes killed while a peer held their newest writes; deploys, secrets and backups by the commands of both; the
finalize, which refuses beside a node of 0.23.1; after it a node of 0.23.1 is refused, and so is one of 0.22.0. The
components were built with 0.23.1. No app in it was encrypted, and none called an outside service.
