# Upgrading to 0.21

This page covers the upgrade from 0.20 to 0.21. The previous page is
[upgrading to 0.20](upgrading-to-0.20.md).

**First 0.20.1 or later, then finalize, then 0.21.** A node of 0.21 does not start for an app whose upgrade floor is still
0.19, nor beside a node of 0.19. Nothing in the bucket changes its form, and every component that you deployed runs on
as it is. (0.20.0 was tagged and never published.)

**Look at each line of this table before the first node:**

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [Apps that are not finalized at 0.20](#the-order) | A node of 0.21 does not start for them | Every app that was upgraded from 0.19. One that 0.20 created begins at 0.20 |
| [An app made again with `deploy --recreate`](#what-cannot-be-undone-and-from-when) | No node of 0.19 serves it any more | You still have a node of 0.19 |
| [A room, a counting tree or a database whose class is written in TypeScript](#classes-in-typescript-move-to-components) | The classes are deprecated, and a release has them as components | You call `broadcast.define`, `definePusher`, `defineEdge`, `defineRelay`, `aggregate.define`, `db.define`, `db.handle` or `db.migrate`. There is no hurry: they work in 0.21 |
| [A sharded map](../kv-and-queues.md) (preview) | [`wasmkeep map check` and `map repair`](backup-and-restore.md#a-sharded-key-value-store-hold-then-check) do from the command line what you did by hand after a restore | An app has a map. Where you set `OPERATOR_CALLERS`, add `_command` |
| The hold of a map in `--env` or a secret of one node | It can hold more maps, and no longer takes a deployed hold away | You lifted a hold so. Lift it with a deploy |
| [Files over 16 MiB](../files.md#writing-over-a-file) | A write that another one overtook at its very end is `unavailable`, and leaves nothing | Your app writes one large file from two places. It should try again |
| [The bucket's rule for uploads that were cut](../files.md#writing-over-a-file) | Nodes do not remove their parts, as before; the page says so now | You have files over 16 MiB, and no rule that aborts incomplete multipart uploads |
| `--cache-dir` | A node keeps there what it compiles for a deploy while it runs, not only at its start | The directory is on a small disk, or the node cannot write to it |

## The order

1. **Finalize every app at 0.20,** with the `wasmkeep` of 0.20, once every node runs it:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. **Ask the new command, before you install 0.21 on a node.** On any machine that has the `wasmkeep` of 0.21:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   It only reads. Each app says `floor: 0.20`. One that says `floor: 0.19` was not finalized: the command warns that
   no node of 0.21 starts for it, says what to do first, and ends with 1. Start it once on 0.20, and finalize.
3. **Make a backup** ([back up and restore](backup-and-restore.md)).
4. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.21
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

5. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
6. **Build again what needs it** ([below](#what-to-build-again)), and deploy it.
7. **Finalize again,** with the `wasmkeep` of 0.21, when every node runs 0.21 and you will not go back.

## While both versions run

- Both serve, and an actor moves from one to the other. Deploys work with the command of either version.
- **No actor is moved to even out the load** until every node has one version: `cluster status` says `paused (mixed
  versions)`.
- **`map check` and `map repair` need nodes of 0.21.** `map check` with only older ones live ends with 2 and says which did
  not answer. `map repair` goes on only when every live node of the app runs 0.21. If you restore a map before that,
  repair it [by hand](backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
- **Move no class from TypeScript to a component yet.** That works, but a fault is easier to place when one thing
  changes at a time.
- **The mend for late requests of files works on nodes of 0.21 only:** on a node of 0.20, a delete or a large write
  whose event was cut can still take away a newer file.

## What cannot be undone, and from when

| From this moment | You cannot | You still can |
| --- | --- | --- |
| An app is finalized at 0.20 (step 1) | Start a node of 0.19 for it | Stay on 0.20 for as long as you want |
| A node runs 0.21 (step 4) | Nothing is lost by that alone | Put that node back to 0.20, the same way, one node at a time |
| An app is deleted and made again with `deploy --recreate` by the `wasmkeep` of 0.21 | Serve **that app** with a node of 0.19, from then on | Serve it with 0.20. The command names the nodes that it keeps out, if they had the app before |
| An app is created by 0.21 while no node of 0.20 is live under the prefix | Serve **that app** with 0.20: it begins finalized at 0.21 | Put the nodes back for every other app |
| Your code uses something that is new in 0.21, such as `migrations` of a database client | Use it with a database class from before 0.21, which refuses the request and runs nothing | Deploy the version before |
| An app is finalized at 0.21 (step 7) | Start a node of 0.20 for it | Restore a backup from before into another prefix, and serve that with 0.20 |

So create no app between steps 4 and 7 with every node of 0.20 stopped, if you may still go back.

## What to build again

Nothing has to be built again for the upgrade itself. These get a mend only when you build them with the SDK of
0.21 (0.20.2 has the first three too) and deploy them:

| Your app has | Why |
| --- | --- |
| An actor in C or Zig that uses one header's value after it read another header | The first value could read as the other one's text |
| A room class in Rust that calls `handler::init(true)` | It broadcast before a message was durable, once the actor had hibernated, moved or restarted |
| A sharded map: your own shard class in Rust, or a release's `sharded-kv.wasm` | A `repair` soon after a hold could leave a range that no shard serves |
| `map-operator.wasm` of a release | It says what to add when `OPERATOR_CALLERS` leaves its caller out |

When you build with the SDK of 0.21, look at these:

- **Rust and TypeScript:** `join` of a big room without a name for the client is an error. Give each client one.
- **TypeScript:** `room.join(room, directory, client, after)` is deprecated: write `new room.Client(room).join(directory,
  client, after)`. A front that throws answers `internal server error`, where it was `internal error`.
- **C and Zig:** the error texts of sharded maps and counting trees have no newline at their end.
- **The names that 0.20 deprecated are still there,** where its comments and notes said that they go in 0.21. They go
  in 0.22: move away from them now.

## Classes in TypeScript move to components

A release has `big-room.wasm`, `tree.wasm` and `db.wasm`, for apps in every language. The data stays, and nobody is
disconnected. TypeScript's own classes go in 0.22, so move once every node runs 0.21:

| From | To | How |
| --- | --- | --- |
| `broadcast.define`, `definePusher`, `defineEdge`, `defineRelay` | `big-room.wasm`, as all four classes | All four in one deploy, the options as configuration. **Build your classes with 0.20.1 or later and deploy them first.** A room with a fixed list of edges must name it in `EDGES` ([steps](../designing-for-hot-actors.md#from-typescripts-own-classes)) |
| `aggregate.define` | `tree.wasm`, as the leaf and the sum class | Both in one deploy; `flushEveryMs` becomes `FLUSH_EVERY_MS` ([steps](../designing-for-hot-actors.md#add-into-an-aggregation-tree)) |
| `db.define`, `db.handle`, `db.migrate` | `db.wasm` | **Two deploys:** first the client with the same list of migrations, then the component. Your own code beside `db.handle` in one transaction has no place there ([steps](../database.md#from-a-class-of-your-own-to-the-component)) |

The way back is a deploy of the old classes. For a room, delete the pusher after it
(`wasmkeep actor delete pusher/ROOM`): the old one does not read what the new one wrote. For a database, it is the same
two deploys the other way round.

## What of this was run

**With the binaries,** 0.19.3, 0.20.1 and a build of 0.21 before its release, on one machine and an S3 server for tests:

- 0.21 refuses an app that is not finalized at 0.20, and starts once it is; it refuses to start beside a node of 0.19.
- A node of 0.20.1 and one of 0.21 serve one app, with deploys by either command. The node of 0.21 goes back to 0.20.1
  before the finalize, and is refused after it.
- An app made again by 0.21 is refused by 0.19.3 and served by 0.20.1, and the command names the node of 0.19.3.
- `map check` and `map repair` with nodes of 0.20.1 only, of both, and of 0.21 only, on a map that is clean.

**By the tests of this version:** each move from a TypeScript class to a component, on data that the class wrote, also with
two nodes of which one hears of the deploy late (both of 0.21); the way back for a tree and a room.

**Read in the code, and not run between 0.20 and 0.21:** files over 16 MiB, a hold in `--env`, the compile cache.
