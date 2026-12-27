# Upgrading to 0.22

This page covers the upgrade from 0.21 to 0.22. The previous page is
[upgrading to 0.21](upgrading-to-0.21.md).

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
