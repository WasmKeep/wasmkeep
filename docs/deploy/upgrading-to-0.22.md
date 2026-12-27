# Upgrading to 0.22

This page covers the upgrade from 0.21 to 0.22. The previous page is
[upgrading to 0.21](upgrading-to-0.21.md).

**First finalize at 0.21, then 0.22, one node at a time** ([the order](#the-order)). A node of 0.22 does not start for an
app whose upgrade floor is still 0.20, nor beside a node of 0.20. Nothing in the bucket changes its form, unless you
encrypt an app.

**New: an app's state can be encrypted in the bucket,** and it is off until you turn it on.
[What to know before](#encrypting-an-apps-state). The upgrade alone encrypts nothing. A node looks from now on whether its app is encrypted: if its credentials may not
read `formats/TENANT/APP/state-keys/` it logs a warning, and serves the app as before.

**What 0.20 and 0.21 deprecated is gone.** It concerns your code when you build it again with the SDK of 0.22. Every
component that you deployed runs on as it is, on nodes of 0.22 too.

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [The TypeScript classes behind a sharded map, a counting tree, a big room and a database](#classes-in-typescript-are-gone) | The SDK has none of them | You call `kv.defineMapped`, `directory.define`, `aggregate.define`, `broadcast.define`, `definePusher`, `defineEdge`, `defineRelay`, `db.define`, `db.handle` or `db.migrate`, or write a shard class on `shard` |
| [`check`, `repair`, `advice` and `clearAside` of `shard.Admin`](#check-and-repair-a-map) in TypeScript | `shard.Operator` has them | You call them. Look before you build: they are what you need after a restore |
| [Some old names](#old-names) in TypeScript, Go, C and Zig | The name that every SDK has stays | You use one |

**What does not change:** the clients stay as they are.

## The order

1. **Finalize every app at 0.21,** with the `wasmkeep` of 0.21, once every node runs it:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. **Ask the new command, before you install 0.22 on a node.** On any machine that has the `wasmkeep` of 0.22:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   It only reads. Each app says `floor: 0.21`. One that says `floor: 0.20` was not finalized: no node of 0.22 starts
   for it.
3. **Make a backup** ([back up and restore](backup-and-restore.md)).
4. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.22
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

5. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
6. **Finalize again,** with the `wasmkeep` of 0.22, when every node runs 0.22 and you will not go back.
7. **Only then encrypt an app,** if you want to. `state seal` refuses before that.

While both versions run, both serve, an actor moves from one to the other, and deploys work with the command of either.
No actor is moved to even out the load until every node has one version.

| From this moment | You cannot | You still can |
| --- | --- | --- |
| An app is finalized at 0.21 (step 1) | Start a node of 0.20 for it | Stay on 0.21 for as long as you want |
| A node runs 0.22 (step 4) | Nothing is lost by that alone | Put that node back to 0.21, the same way, one node at a time |
| An app is created by 0.22 while no node of 0.21 is live under the prefix | Serve **that app** with 0.21: it begins finalized at 0.22 | Put the nodes back for every other app |
| An app is finalized at 0.22 (step 6) | Start a node of 0.21 for it | Restore a backup from before into another prefix, and serve that with 0.21 |

So create no app between steps 4 and 6 with every node of 0.21 stopped, if you may still go back.

## Encrypting an app's state

`wasmkeep state seal` encrypts the state of one app's actors in the bucket, and so in the backups made once that has ended
([from start to end](encrypting-an-app.md)). **Files and static assets are not encrypted**
([#967](https://github.com/WasmKeep/wasmkeep/issues/967)). The app is served all the while.

| From this moment | Nothing older can |
| --- | --- |
| `wasmkeep cluster upgrade finalize` at 0.22, with any app | start a node for the app, or write to it. The command refuses an app before this |
| `wasmkeep state seal`, with that app alone | read its state with a `wasmkeep` before 0.19: its `backup create` ends with an error for **every** app that it was to cover. **There is no way back for the app.** Only if the command stopped before anything was encrypted, `state give-up-sealing` leaves the app as it was |

**Keep a copy of the app's secrets key somewhere else first.** Whoever loses that key loses the app's state and every backup
of it, for good: the command asks for the path of the copy and tries it.
[Before you encrypt](encrypted-state.md) has the rest: rights on the bucket, keys on the nodes, jobs with a `wasmkeep`
of their own.

## Classes in TypeScript are gone

A release has these classes as components, for apps in every language. **The data stays.** Move each before you build your
app with 0.22:

| From | To | How |
| --- | --- | --- |
| `kv.defineMapped`, `directory.define` | `sharded-kv.wasm`, `directory.wasm` | Both in one deploy, with `map-operator.wasm` ([steps](../kv-and-queues.md#from-the-typescript-classes-to-the-components)) |
| A shard class of your own on `shard` | A class in Rust, or `sharded-kv.wasm` if it is a key-value store | Nothing moves the rows of a class of your own: test it on a copy first |
| `aggregate.define` | `tree.wasm`, as the leaf and the sum class | Both in one deploy; `flushEveryMs` becomes `FLUSH_EVERY_MS` ([steps](../designing-for-hot-actors.md#add-into-an-aggregation-tree)) |
| `broadcast.define`, `definePusher`, `defineEdge`, `defineRelay` | `big-room.wasm`, as `room`, `pusher`, `edge` and `relay` | All four in one deploy. **Your classes must have been built with 0.20.1 or later.** A fixed list of edges goes into `EDGES` ([steps](../designing-for-hot-actors.md#from-typescripts-own-classes)). An edge of your own that closed one user's connections: `disconnect` of the client does that ([how](../designing-for-hot-actors.md#take-a-clients-access-away)) |
| `db.define`, `db.handle`, `db.migrate` | `db.wasm` | **Two deploys, the first with the SDK of 0.21:** the client with the list of migrations, then the component ([steps](../database.md#from-a-class-of-your-own-to-the-component)) |

**A build says so.** The type checker finds none of these names. A build without it stops at one that is called while the
module loads, and says which it is and what to deploy: `kv.defineMapped went in 0.22: deploy the release's
sharded-kv.wasm as this class`. One that is called in a request fails there with the same words, so let the type
checker look first.

**You cannot move yet?** Stay on the SDK of 0.21 for that component. It runs on nodes of 0.22, and each class can be built
with a release of its own.

## Check and repair a map

An app that is built with 0.22 has no `check` and no `repair` on `shard.Admin`. **Deploy `map-operator.wasm` in the same
deploy** and call it, also while the map's shards are still TypeScript's:

```ts
const operator = new shard.Operator("kv", "users");
const found = operator.check(5n);     // the highest shard number, as `wasmkeep actor list --map` prints it
const done = operator.repair(5n);     // with the map held
```

It does for shards in TypeScript what `shard.Admin` did: tested with shards that were built with 0.19.0 and with 0.20.2,
one of them put back to before a split. It found the range that two shards served, and repaired the map; then the shards
moved to `sharded-kv.wasm`. `wasmkeep map check` and `map repair` leave a map alone whose shards do not follow the rules
for a restore, those in TypeScript among them: call the operator from your app
([in which order](backup-and-restore.md#with-classes-in-typescript-or-an-sdk-before-019)).

## Old names

| SDK | Gone | Instead |
| --- | --- | --- |
| TypeScript | `actors.self()` | `actors.selfAddress()` |
| TypeScript | `room.join(room, directory, client, after)`, and the same in `broadcast` of a front | `new room.Client(room).join(directory, client, after)` |
| TypeScript | `changed` in what `mysql.exec` answers | `rows`. A statement of a `batch` still answers `changed` |
| Go | `wasmkeep.Self()` | `wasmkeep.SelfAddress()` |
| C | The field `answered` of `wk_kv_map` | `wk_kv_map_last_answered(&map)` |
| Zig | `kv.MapClient.answered`, `withDirectoryClass` | `lastAnswered`, `directoryClass` |

**Look for `changed` yourself in JavaScript:** without the type checker it reads as `undefined`, and nothing fails.

## What of this was run

**With the binaries,** the published 0.21.1 and a build of 0.22 before its release, three nodes on one machine and an S3
server for tests: each node moved to 0.22 while clients read, wrote and stayed connected; one put back to 0.21.1 and
moved again; deploys and secrets by the commands of both; the finalize, which refuses beside a node of 0.21.1; after it a
node of 0.21.1 is refused, and so is one of 0.20.2.
