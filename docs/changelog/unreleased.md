# Unreleased

[All versions](../../CHANGELOG.md)

**Before you upgrade:** finalize every app at 0.20 first. A node of 0.21 does not start for one that is not
([upgrading to 0.21](../deploy/upgrading-to-0.21.md)).

### Breaking changes

- **Rust and TypeScript: `join` of a big room with an empty client name is an error,** `a client needs a name to join`.
  Such a client was sent back to the front for ever. Give each client a name of its own.

### Added

- **`wasmkeep map check TENANT/APP` finds the sharded maps of an app and checks each,** with its bucket and nothing of your
  own to deploy: which maps there are, their highest shard numbers, and what the operator of each says and advises
  ([after a restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)). It needs a node of this
  version, and `map-operator.wasm` deployed with the app. It changes no map.
- **`wasmkeep map repair TENANT/APP` repairs the sharded maps of an app after a restore, in one command:** it holds them,
  waits until no node runs anything from before the hold, has the operator repair each, opens those that are clean, and
  checks them once more. It stops at rows that a map would leave behind, writes their list to a file, and goes on with
  `--accept FILE`. Without `--yes` it says what it would do. A map answers `503` while it is held
  ([how](../deploy/backup-and-restore.md#with-the-rust-classes-of-019)). Every node must run this version.
- **A version says which holds of sharded maps it lifted,** in its folder in the bucket (`lifted-holds`): for whoever looks
  later why a map was opened.
- **Python, Go, C and Zig are clients of a database kept by one actor,** as Rust and TypeScript are: `query`,
  `exec`, and several statements at once, all kept or none (`wasmkeep.db`, the package `sdks/go/db`, `wk_db_*`,
  `wk.db`; in C and Zig, add `wasmkeep_db.c` to the build). The errors and their texts are the same, and they bring the
  schema of a `db.wasm` as well. A class of your own that owns the tables stays in Rust or TypeScript
  ([the client](../database.md#python-go-c-and-zig), [#1092](https://github.com/WasmKeep/wasmkeep/issues/1092)).
- **A database, a counting tree and a big room need no class of yours any more:** a release carries `db.wasm`, `tree.wasm`
  and `big-room.wasm`, signed like the others. Name them in `wasmkeep.toml` beside your app, in whatever language it is
  ([database](../database.md#the-database-class), [tree](../designing-for-hot-actors.md#add-into-an-aggregation-tree),
  [room](../designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream)). Their settings are
  configuration of the class; one that is wrong is named in the answers and in the log.
- **The client of a `db.wasm` brings the schema:** a list of statements, each applied once and before the first request
  that needs it; `migrate` applies them in a deploy step
  ([how](../database.md#the-database-class)). `new db.Client(address, { migrations })` in TypeScript,
  `db::Client::new(address).migrations(&[...])` in Rust, and the same in Python, Go, C and Zig.

- **Python, Go, C and Zig write the app's front,** as Rust and TypeScript do: `wasmkeep.Front`, `wasmkeep.ServeFront`,
  `wasmkeep_front.h` and `wk.front`. A client's WebSocket, its channels and its place in a big room are handed to
  actors as in the others. `wasmkeep new --front` writes one in Python and Go too
  ([which language to take](../languages.md#which-language-for-a-front),
  [#1093](https://github.com/WasmKeep/wasmkeep/issues/1093)).
- **A front has the SDK's clients:** key-value stores, queues, workflows, databases, directories and sharded maps. In Rust
  they need no feature, and TypeScript has them in `@wasmkeep/sdk/front`. They were an actor's only.
- **A request's body can be read up to a limit, in every SDK:** `req.bytes(limit)` in Python, `ReadBodyUpTo` in Go,
  `wk_request_body_read_up_to` in C and `readBodyUpTo` in Zig, as Rust and TypeScript had it.

### Changed

- **A restart after a deploy compiles nothing again.** A node that took a new version over while it ran kept the compiled
  components in memory only, so its next start compiled them once more: seconds for one that carries a JavaScript
  or Python engine, for each app. They go into `--cache-dir` now, and a deploy compiles only the components that it changes.
- **`wasmkeep cluster upgrade status` says for which app no node of its own version would start,** since the upgrade before
  was never finalized, and what to do first. **It ends with 1 then,** where it ended with 3. Ask with the new `wasmkeep`
  before you install it on a node.
- **What 0.20 deprecated is still there, and goes in 0.22:** its notes said 0.21.
- **TypeScript: `room.join(room, directory, client, after)` is deprecated, and goes in 0.22.** Write `new
  room.Client(room).join(directory, client, after)`.
- **Error texts that are the same in every SDK now:** a TypeScript front that throws answers `internal server error`
  (it was `internal error`); a sharded map without a directory says `directory: directory 404: ...` in TypeScript; a
  `join` whose directory gives no answer says `call to ADDRESS failed: ...`; those of maps and trees have no newline at
  their end in C and Zig. Look at alerts that match a text.
- **A node's own `--env`, or a secret, no longer takes a deployed `WASMKEEP_SHARD_HOLD` away:** it can only hold more maps.
  One node without the hold served what the others did not, also in the middle of a repair. The new server is enough.
  If you lifted a hold so, lift it with a deploy.
- **The operator of a map says what to add when `OPERATOR_CALLERS` leaves its caller out:** the name of the class, `_front`
  for the front, or `_command` for `wasmkeep map check` and `map repair`. It said `only actors of the app that may
  repair`. Deploy this version's `map-operator.wasm` for it.
- **TypeScript: the classes behind a tree, a big room and a database are deprecated, and go in 0.22:**
  `aggregate.define`, `broadcast.define`, `definePusher`, `defineEdge` and `defineRelay`, `db.define`, `db.handle` and
  `db.migrate`. Give the same classes the component of the release: totals, history and tables stay, and a room's
  clients stay connected ([trees](../designing-for-hot-actors.md#add-into-an-aggregation-tree),
  [rooms](../designing-for-hot-actors.md#from-typescripts-own-classes),
  [databases](../database.md#from-a-class-of-your-own-to-the-component)). A room needs its classes built with 0.20.1 or
  later first, and one with a fixed list of `edges` must name it in `EDGES`; a database, its client with the list first.
  **Nothing stops working in 0.21:** move once every node runs it
  ([step by step](../deploy/upgrading-to-0.21.md#classes-in-typescript-move-to-components)).

### Fixed

- **Files: a delete, or the end of a write over 16 MiB, takes nothing from a later write of the file.** When an event was cut
  while it did one (a time limit, a move, a stop), that request could arrive late and take away a newer file that was
  already acknowledged ([#1048](https://github.com/WasmKeep/wasmkeep/issues/1048)).
  - On one server the next write of the file waits for it, five seconds at most, and is `unavailable` after that: try
    again. If the bucket gives no answer, the file can stay closed for up to 40 seconds after a cut, and for up to 70
    while the event waits. A delete of a file that this server did not write last costs one more request.
  - From another server the bucket refuses it, if it honours `If-Match` there: AWS S3 and OVHcloud document it for both,
    Cloudflare R2 for large writes only. `wasmkeep cluster diagnose` tells you about yours
    ([how](../files.md#writing-over-a-file)).
- **Files over 16 MiB: a write is `unavailable`, and leaves nothing, if another write of the file came first at its very
  end.** Write it again. Give the bucket a rule that aborts incomplete multipart uploads after a day
  ([files](../files.md)).
- **A `repair` of a sharded map that cancels a change past its commit,** since the map was put back, first has the directory
  shut out a commit that was made again and is still on its way (Rust SDK). It could arrive after the target had dropped its
  copy, and nobody served the range then. Build the shards' class with this version.
