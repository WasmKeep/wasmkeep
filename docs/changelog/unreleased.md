# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

What 0.20 and 0.21 deprecated is gone ([upgrading to 0.22](../deploy/upgrading-to-0.22.md)). **Components that you deployed
run on as they are:** this is about code that you build again. TypeScript's type checker has none of these names. A
build that calls one while the module loads stops, and says what to deploy instead.

- **TypeScript: the classes behind a sharded map, a counting tree, a big room and a database.** Deploy the components of
  the release in their place; the data stays.
  - Maps: `kv.defineMapped`, `kv.mapped`, `kv.KvStore`, `kv.MAX_MAPPED_VALUE`, `directory.define` (and its `init` and
    `handle`), and what a shard class of your own was made of: `shard.init`, `admit`, `ranges`, `serving`, `onAlarm`, `drive`, `serveWith`,
    `serveKeeperWith`, `node`, `host`, `hostDir`, `HOLD_VAR`, `HOLD_RECHECK_MS`, `holdNames`, `heldIn`, `heldAnswer`,
    `decide`, `nextCounts`, `middleOf`, `decisionText`, `Config`, `defaultConfig`, `contains`, `check`, `corrupt`,
    `refusal`, `shapeCuts`, `parseRole`, `newChange`, `nextAction`, `retry`, `pageGap`, `pageDecision`, `olderRound`,
    `askMoving`, `walkCursor`, `parseCursor`, `u64s`, `one`, `WALKED`, `PAGE_ROWS`, `PAGE_BYTES`, `CLEAN_ROWS`,
    `PAGE_GAP_FACTOR`, `PAGE_GAP_MIN_MS`, `PAGE_GAP_MAX_MS`, and the bytes
    that a shard or a keeper reads and writes: `decodeAsk`, `putOpen`, `encodePage`, `decodePage`, `encodeProgress`,
    `decodeProgress`, `encodeShardStatus`, `encodeKeeperStatus`.
  - Check and repair of a map: `check`, `repair`, `advice` and `clearAside` of `shard.Admin`, `shard.Report`, `analyze`, `blocks`,
    `lineText`, `reportClean`, `encodeShardView`, `decodeShardView`, `shardViewSize`, `repairPlan`, `repairRun`,
    `stepText`, `encodeStep`, `decodeStep`, `stepShard`, `NewerError`, `newerText`, `NEWER_KEYS` and `AsideHow`. **`new
    shard.Operator(class, map)` has all of it,** through `map-operator.wasm`. It also repairs shards that are still
    TypeScript's.
  - Trees: `aggregate.define`, `init`, `handle` and `alarm`.
  - Rooms: `broadcast.define`, `definePusher`, `defineEdge`, `defineRelay`, `Core`, `serve`, `Round`, `local`, `Pulled`, `Source`,
    `errorMessage`, `ROW_COST`, `IDLE_EXPIRY`, `JSON_PAGE`, `JSON_ROWS`, `JSON_BYTES` and `ScaleOptions`.
    An edge of your own that closed one user's connections: `room.Client` has `disconnect` for that
    ([#1119](https://github.com/WasmKeep/wasmkeep/issues/1119)).
  - Databases: `db.define`, `handle`, `migrate`, `MigrationError`, `controlsTransaction`, `DEFAULT_LIMITS` and `Limits`.
  - And the types that only these took or gave: `aggregate.DefineOptions`; `broadcast.RoomOptions`, `PusherOptions`, `Store`,
    `Pull`, `Raw` and `Row`; `db.HandlerOptions`; `kv.MappedOptions` and `KeyOp`; `shard.Action`, `Adopt`, `ChangeRow`,
    `ChangeView`, `Cut`, `Db`, `Decision`, `Dir`, `Env`, `Line`, `Me`, `Newer`, `NewerKey`, `Page`, `PageDecision`,
    `PairCount`, `Progress`, `Range`, `RangeView`, `RepairIo`, `RepairStep`, `Reply`, `Role`, `Row`, `ShardView`, `Sized`,
    `Step` and `Store`.
- **Names that were left beside the one that every SDK has:** `actors.self` and `room.join` in TypeScript, `changed` in what
  `mysql.exec` answers there (it is `rows`), `wasmkeep.Self` in Go, the field `answered` of `wk_kv_map` in C, and
  `answered` and `withDirectoryClass` of Zig's `kv.MapClient`.

### Added

- **The state of an app's actors can be encrypted in the bucket** ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)),
  and so in the backups made once that has ended, with a key that the bucket does not hold. It is off until you turn it on, app by app,
  and there is no way back. **Files and static assets are not encrypted**
  ([#967](https://github.com/WasmKeep/wasmkeep/issues/967)), nor names, sizes and times, nor a node's own disk. What was in
  the clear before stays in earlier backups and in the bucket's old versions, if it keeps any.
  - `wasmkeep state seal` begins it while the app is served. The nodes then write what was there before again, encrypted,
    and `state seal --finish` ends it: from then on nothing in the clear is taken.
  - `state rotate-key` changes the data key, `secrets rotate-key` the secrets key; `state try-copy` tries a copy of it.
    **Whoever loses the secrets key loses the state and its backups.**
  - `state give-up-sealing` leaves an app as it was that could not be encrypted, `state was-restored` helps with one that
    was restored by a version before 0.20.
  - `cluster status`, `state status`, `cluster verify` and `cluster diagnose --app` say how an app stands and what is missing.
  - **To do if you want it:** every node at 0.22 and the app finalized, a copy of the key elsewhere, every machine that runs
    `wasmkeep backup` at 0.19 or later ([before you encrypt](../deploy/encrypted-state.md),
    [from start to end](../deploy/encrypting-an-app.md)). Nothing to do if you do not.
- **A client of a big room can be disconnected at once** (#1119), when its access is taken away:
  `room::Client::disconnect` in Rust, `room.Client.disconnect` in TypeScript and Python, and the same in Go, C and Zig.
  It closes every connection that the client has to the room, with the code 4403, and says how many. Let your front
  refuse the client first ([guide](../designing-for-hot-actors.md#take-a-clients-access-away)).
  - **What to do to use it:** build the front with this version, and deploy this version's `big-room.wasm` (or your own
    classes, built with it) for the room, its pusher, its edges and its relays. While one of them is of an older version,
    the call is an error that names it, never "nobody was connected".

### Changed

- **A node looks whether its app's state is encrypted,** with one or two requests: when it starts, when its lease begins anew,
  and when the app changed (a deploy, or a command that changed its secrets or keys); none at rest. If its credentials may not
  GET or LIST `formats/TENANT/APP/state-keys/` it looks once a minute, logs a warning, and serves the
  app as before ([rights](../deploy/encrypted-state.md#1-rights-on-the-bucket)).
- **A node's heartbeat says fewer words.** The 25 that only a node of 0.19 of the same app read are gone. `multi-app` stays, for
  a process of 0.19 that serves several apps under the same prefix; it goes in a later version. Nothing to do.

### Fixed

- **TypeScript: a map's policy takes up to 4,096 shards** (`maxShards` of `Admin.auto`), as in every other SDK. It
  refused more than 64.
- **A bucket that was away no longer makes a witness hard to reach.** Once it answered again, a node with some hundred
  `peer-held` actors told their witness of every segment that landed in a call of its own, all at once. That could take
  every connection of the witness's cluster port (1,024) for up to 30 s. Other nodes did not reach it then, and an actor
  taken over from a node that was cut off could answer `503` for that long. No write was lost. A node makes one such
  call at a time for each actor now, and at most 32 at once to one witness, however many actors it has
  ([#1130](https://github.com/WasmKeep/wasmkeep/issues/1130)).
