# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **A deploy no longer lifts the hold of a sharded map by leaving it out.** While a class has
  `WASMKEEP_SHARD_HOLD`, a deploy or rollback to a version that does not name it is refused and changes
  nothing: from the file or with flags, for example one that CI runs in the middle of a repair. Name the hold
  in the class's configuration, or lift it with the new `--lift-hold CLASS`. A script that lifted it by
  leaving it out needs that flag ([after a
  restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **`repair` of a sharded map goes on only with exactly the rows that you accepted** (Rust and TypeScript). It
  compared the shards and the range alone: rows that a client wrote after the hold was lifted and set again were
  left behind without a word. `Newer` has the digest, the map's version, the incarnations of the keeper
  and the directory, and the moment of the comparison besides, so code that builds one by hand must give them; hand back the list as `repair` gave it. A
  list that a keeper of 0.19 kept is asked for again.
- **A repair whose keeper is not confirmed shows its list before it does anything, and shows more:** every row that
  the map leaves behind, also of a change that would still have brought it, and each range that a shard serves
  though the map names another, also if no row differs. Accepting the list is the word that it may take that range from
  the shard that serves it: put the directory forward instead if it was put back by mistake. `Newer` has the field
  `serves` for it.
- **Errors in Rust keep the text of the actor that refused:** `Forbidden` and `Conflict` of
  `shard::Error`, `Full`, `Forbidden` and `Conflict` of `aggregate::Error`, `NotFound` and `Forbidden` of
  `directory::Error`. Write `Forbidden(_)` where you match them. And every `Error` of the clients and
  connectors (`kv`, `queue`, `workflow`, `db`, `directory`, `aggregate`, `shard`, `pg`, `mysql`, `redis`,
  `nats`) is `#[non_exhaustive]` now: a `match` on it needs a last arm (`e => ...`), and kinds to come
  break nothing.
- **The errors of a directory and of a counting tree say why, in every SDK:** `directory 403: not the
  owner`, where they said `directory 403: directory refused request`. The kinds and the statuses are the
  same: match on those.
- **This version takes over an app from 0.19 on.** An app that has actors in the bucket, or registered
  nodes, and is not finalized at 0.19 is refused: by a node, by a server with `--app` and a bucket, and by
  every command that writes to it. Nothing is written. Before you install this version:
  1. start each app once on 0.19 (0.19.1 or later), also an app that no node serves now, and one of a version before 0.18
     on each minor version in turn;
  2. run `wasmkeep cluster upgrade finalize` with that `wasmkeep`.

  After the install, `wasmkeep cluster upgrade status` names each app that is still too old, and then
  exits with 1. An old app can still be deleted (`app delete`) and saved (`backup create`), and a backup
  of any age restores, into an app that holds nothing: over an app from before 0.19 a restore is
  refused ([apps from before 0.19](../cluster-operations.md#apps-from-before-019)).
- **`cluster upgrade status --json` has the key `too_old`** (the apps above, each with the reason) in
  place of `markers`, whose per-actor markers no app of 0.19 has.
- **`wasmkeep_node_lease_removals_total` has no `outcome="blocked"` any more:** nothing blocks the
  removal of a released lease now. Take it out of a dashboard or an alert that names it.
- **An expiry of 0 ms expires a key at once in Go, D and MoonBit too,** as in the other SDKs; it was
  dropped, and the key then never expired. In Go, `kv.PutOptions.TTLMs` is a pointer now: write
  `kv.TTL(60_000)`, or nothing for a key that stays.
- **An integer read by a query that failed is not 0 in C and D any more:** `wk_query_int` and
  `queryInt` end the event, also when there is no row. `wk_try_query_int` and `tryQueryInt` are new and
  return false for both; use them where a row can be missing. In Zig, `queryInt` gives `error.Sql`
  without a row, where it gave 0. In Goose and Blood, `query_int` fails without a row too.
- **An actor without a hook for WebSockets refuses the connection in TypeScript, Python, C and Zig,**
  with close code 1008. Such a connection stayed open, and nothing ever answered on it. An actor
  that only sends needs an open hook that accepts.
- **A repeated header reads as its first value in TypeScript and Python too.** The `headers` record of
  a request or of an actor's answer had the last one, and that of `http.fetch` had them joined with
  commas (TypeScript) or the last (Python). `headers` is deprecated: `fields` finds a name in any case
  and has every value (`getAll`, `get_all`).
- **A timeout or a limit of 0 for a request out is the default in Rust, TypeScript and Python too:** 10 s
  and 16 MiB. A timeout of 0 failed every request, and a limit of 0 kept nothing of the body in Rust and
  TypeScript: ask for 1 byte where only the status counts.
- **`Admin::cancel` of a sharded map takes the number of the change,** the one that `split` or `merge` answered or
  that `status` says, in every SDK. Asked again after an error, it could cancel another change that had begun
  meanwhile. It answers `false` if that change is not in progress.
- **A `match` on `shard::Line` needs a last arm `_ => ...`** (Rust, sharded maps). It has the variant `NotCompared`
  more, and it is `#[non_exhaustive]` from now on, so that the next one breaks nothing. In TypeScript, the union has
  the kind `not-compared` more.

- **A write that may have happened is not `refused` any more.** When a node is lost under a call, the host
  answers with `x-wasmkeep-outcome: unknown`: the request may have run. The clients of key-value stores,
  queues, workflows, directories and databases reported that as `refused`, which says that nothing was
  done, in every SDK. It is a `call` error now, as for a call that timed out, with the text
  `call to ADDRESS answered 503 of unknown outcome: ...`. Code that sends again after `refused` could write
  twice: after `call`, read first ([consistency and failure](../kv-and-queues.md#consistency-and-failure)).
- **An error has one text in every SDK.** Those of an aggregation tree and a directory are sentences in
  Rust, where they were its debug form (`Forbidden` is `forbidden` now), a range that stayed closed says
  `closed: the key's range is moving; try again` everywhere, and TypeScript's directory errors start with
  `directory STATUS:`. The errors of a sharded map's admin calls are sentences in Rust too, and one that
  failed for another reason than a refusal says `answered STATUS: ...` in every SDK. An alert that matches one of the old texts needs the new one.

### Added

- **A sharded map needs no Rust toolchain.** A release carries its two classes as components:
  `sharded-kv.wasm` (the shards and their keeper) and `directory.wasm`, signed like the others. An app in
  TypeScript, Go, Python, C or Zig names them in `wasmkeep.toml`
  ([how](../kv-and-queues.md#the-map-without-a-rust-toolchain)); `examples/ts-sharded-kv` and
  `examples/go-sharded-kv` are new.
- **Files larger than one call takes, in every supported SDK:** read and write them in parts, as Rust did
  (`openRead` and `openWrite`, `open_read` and `open_write`, `OpenRead` and `OpenWrite`,
  `wk_blobs_open_read` and `wk_blobs_open_write`). A file is there once `finish` says so, or never
  ([files](../files.md#larger-files-in-parts)).
- **`wasmkeep new` writes Python and Go projects too:** `--lang python` and `--lang go`, a counter that
  answers once its write is durable
  ([what it writes](../tutorials/first-actor.md#starting-a-project-with-wasmkeep-new)).
- **Python, Go, C and Zig are clients of a big room,** as Rust and TypeScript are: publish into it, read its
  history, and get the page a browser reads (`wasmkeep.room`, `sdks/go/room`, `wk_room_*`, `wk.room`; it is
  `room` in Rust and TypeScript too now, beside `broadcast`). The
  room's classes and the front stay Rust or TypeScript
  ([big rooms](../designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream)).
- **Python, Go, C and Zig reach PostgreSQL, MySQL, Redis and NATS** through a connection of the app, as
  Rust and TypeScript do, with the same values, error kinds and texts: `wasmkeep.pg` (and
  `wasmkeep.pg_transactions`), `wasmkeep.mysql`, `wasmkeep.redis`, `wasmkeep.nats`; the packages
  `sdks/go/pg`, `mysql`, `redis`, `nats`; `wk_pg_*`, `wk_mysql_*`, `wk_redis_*`, `wk_nats_*`; `wk.pg`,
  `wk.mysql`, `wk.redis`, `wk.nats`
  ([PostgreSQL](../connect-postgres.md#call-it), [MySQL](../connect-mysql.md#call-it),
  [Redis](../connect-redis.md#call-it), [NATS](../connect-nats.md#call-it),
  [#1070](https://github.com/WasmKeep/wasmkeep/issues/1070)). In C and Zig, add `wasmkeep_connect.c` to the
  build.
- **Python, Go, C and Zig keep files** (`wasmkeep.blobs`, the package `sdks/go/blobs`, `wk_blobs_*`,
  `wk.blobs`): put, get, head, list, delete and links, with the conditions, kinds and texts of the other
  SDKs ([files](../files.md), [#1069](https://github.com/WasmKeep/wasmkeep/issues/1069)). A whole file at a
  time, up to 16 MiB. A component that uses none imports nothing new; `python -m wasmkeep build` reads the
  app's imports to know.
- **Every other SDK has `flush` and a durable delete too** (`storage.flush` and
  `storage.delete_self_durable`, `Flush` and `DeleteSelfDurable`, `wk_flush` and
  `wk_delete_self_durable`, ...), as Rust and TypeScript do. After either, what it covers survives the loss
  of the node ([what saved means](../what-saved-means.md#flush-earlier-commits),
  [#1067](https://github.com/WasmKeep/wasmkeep/issues/1067)).
- **Python, Go, C and Zig call several actors at once** (`actors.call_many`, `wasmkeep.CallMany`,
  `wk_call_many`, `wk.callMany`; at most 16), as Rust and TypeScript do. Their listing of a sharded map
  asks 16 shards at once with it, instead of one after the other
  ([#1068](https://github.com/WasmKeep/wasmkeep/issues/1068)).
- The client of a sharded map says under which version of the map a request was answered in Go, C and Zig
  too (`LastAnswered().Version`, `wk_kv_map_last_answered`, `lastAnswered`). In Go, make it with
  `kv.NewMap(class, map, wasmkeep.Actors)`: `kv.NewMapped` still works, asks one shard after the other and
  knows no version, and is deprecated.

- Python (`sockets.try_send`), C, Zig, D (the last error's kind) and MoonBit (`try_send`) say why a
  WebSocket message was not queued: the connection is gone, or its client reads too slowly.

### Changed

- **One name for one call in every SDK.** The old names still work, are marked deprecated, and go in 0.21:

  | Language | Was | Is |
  | --- | --- | --- |
  | TypeScript | `actors.self()` | `actors.selfAddress()` |
  | Go | `wasmkeep.Self()` | `wasmkeep.SelfAddress()` |
  | TypeScript, MySQL | `mysql.exec(...).changed` | `mysql.exec(...).rows`; a `batch` keeps `changed`, where `rows` are a query's |
  | C, sharded maps | the field `answered` of a `wk_kv_map` | `wk_kv_map_last_answered(&map)`: the shard, and the map's version |
  | Zig, sharded maps | `MapClient.answered()` | `MapClient.lastAnswered()`: the shard, and the map's version |
  | Zig, sharded maps | `MapClient.withDirectoryClass()` | `MapClient.directoryClass()` |

  Every call of every client is in [one table](../reference/api.md#the-clients), which says why a name differs
  where one still does.
- **The server side of a sharded map is deprecated in TypeScript, and goes in 0.21:** `kv.defineMapped`,
  `kv.mapped`, `directory.define`, `directory.init`, `directory.handle` and the functions of `shard` for a
  shard class. Deploy `sharded-kv.wasm` and `directory.wasm` as classes of the same names, both in one
  deploy: they keep the rows and the map, and go on with a split or a merge in progress. `kv.Client` and
  `shard.Admin` stay
  ([from the TypeScript classes](../kv-and-queues.md#from-the-typescript-classes-to-the-components)).

### Fixed

- **A key-value store gives no version of a key twice after a restore,** the store of one actor (`kv::Shard`) and a
  sharded map alike. **This concerns you only if you use `compare_and_set` or `delete_if`, or keep versions, across a
  `wasmkeep actor restore`** or a restore of the whole app. A store counts its versions itself, and one that was put back
  counted on from that moment: it could give a version that a client held already to another value. That client's
  `compare_and_set` then succeeded over a value that it had never seen. So it has been since the first release of each
  store. In a sharded map the same could happen after a `repair` that gave a range back to a shard which had given fewer
  versions than the other. Now a store that was put back goes past the clock, and the shard goes on from the other's
  number. **Versions of such a store jump once for each restore, to about 1,770,000,000,000,000,** and then count by one
  again; a store that nobody restores counts as before. What to do: rebuild the class of the store, in Rust or from
  the release's `sharded-kv.wasm`; clients in any language stay as they are. After a restore that you made with an
  older version, have clients drop every version that they kept from before it, and read again. A store that was put
  back with the whole app (`wasmkeep backup restore`) before it had this version does not notice that: one
  `wasmkeep actor restore` of it, to now, closes the gap. Nothing tells whether it has happened to you. Not
  covered: a write with `durable: false`, which a node's death can lose together with its version, and the TypeScript SDK's
  own shard class.
- **A queue gives no message id twice after a restore. Before, a message could be lost.** This concerns you if you put
  a queue back with `wasmkeep actor restore`, or an app with `wasmkeep backup restore --in-place`, while workers held
  messages, or if your consumers record the ids that they handled. A queue counts its ids itself, and one that was put
  back counted on from that moment. A new message could get the id of one that a worker had leased before the restore:
  that worker's `ack` then deleted the new message, which nobody had worked on, and its `retry` moved it. A consumer
  that drops the ids it has seen dropped the new message as a duplicate. So it has been since `actor restore` exists
  (0.5.0). Now a queue that was put back goes on from the clock. **Its ids jump once for each restore, to about
  1,770,000,000,000,000,** and then count by one again; a queue that nobody restores counts as before. What to do:
  rebuild the class of the queue with this SDK; clients in any language stay as they are. If you put a queue back with
  an older version: before the update, stop the workers and drop the ids that your consumers recorded since that
  moment. A queue that was put back with the whole app by an older version does not notice that: one `wasmkeep actor
  restore` of it, to now, closes the gap. Nothing tells whether it has happened to you.
- **An open page misses no message of a room that was put back.** This concerns you if you restore a broadcast room
  (`broadcast`, `RoomClient`) with `wasmkeep actor restore`, or with the whole app. A room gives each of its lives an
  epoch, and one that was put back gave an epoch again that open pages had positions in. Where the room had started
  anew between the restored moment and the restore, a page that had message 57 ignored the new 51 to 57, with no error.
  Nothing was lost in the room: a reload showed them. So it has been since rooms came (0.6.0), in Rust and TypeScript.
  Now the epoch after a restore is taken from the clock: pages take away what the room no longer has (`onLost`), and
  show what is written since. **Epochs of such a room jump to about 1,770,000,000,000,000,** which a browser reads
  exactly. What to do: rebuild the room's class with this SDK. Browsers, edges and pushers stay as they are.
- **An aggregation tree counts what is added to a leaf after a restore. Before, those adds were lost.** This concerns
  you if you use `aggregate` and put a leaf or a middle node back with `wasmkeep actor restore`, or the app with
  `wasmkeep backup restore --in-place`. A node numbers what it sends up. One that was put back used numbers again that
  its parent had already, and the parent skipped them as repeats, though the add had been answered `204`. That went on
  until the node had sent as many batches as before. So it has been since trees came (0.11), in Rust and TypeScript.
  Now such a node goes on from the clock. What to do: rebuild the class of the leaves and that of the nodes above them;
  they can be updated in any order, and the clients stay as they are. **Whether a leaf loses adds now:** compare
  `wasmkeep actor sql acme/shop leaf/TREE.0 "SELECT next_seq - 1 FROM wasmkeep_aggregate_meta"` with that leaf's `have`
  in `wasmkeep actor sql acme/shop sum/TREE "SELECT child, have FROM wasmkeep_aggregate_children"`. If the parent's is
  the higher one, it does. Once the leaf has caught up, only your own records show that a total is short. The lost adds do
  not come back; to mend a sum, add the difference to it (one `add`, which counts as one). After a restore, what a node had
  not sent at the restored moment, at most one flush, is counted twice. While the root still has an older SDK,
  its `batches_missed` shows a huge number after a restore; the totals are right.
- **With several apps in one process, a restart answers no visitor with `503` while the second app still
  starts:** the public port opens once every app has started, or failed to, and until then a balancer
  tries another node at once. In 0.19.0 and 0.19.1 it opened with the first app. An app that does not
  start holds the others up for 10 s at most
  ([retries at the balancer](../deploy/front-door.md#route-by-actor-recommended)).
- **A node started with `serve --app` answers no first visitor with `503` either.** It opened its public
  port a moment before it had looked in the bucket whether the app was deleted, and could run no actor
  until then. It looks first, for 10 s at most.
- A Zig handler that returned an error sent its name to the caller and logged nothing. The answer is
  `actor error`, as in the other SDKs, and the error is in the log.
- A `content-type` added as a header in C, Zig and D is the response's only one; it was sent beside
  the default.
- One response header that is not valid is left out alone, and logged, in every SDK. In C and Zig all
  headers were lost with it, and in TypeScript and Python the request ended with a `500` after its
  writes.
- **A `repair` that ends says which ranges it did not compare:** a line `not-compared N RANGE M` in its report, for a
  shard whose class is written in TypeScript or built with an SDK before 0.19. An empty list looked like "nothing is
  newer". In the Rust and the TypeScript SDK.
- **A write of the node's lease that the bucket refuses once, without cause, is no warning and no failure
  any more.** The log said `the write found was not newer than the one held`, and the alert on
  `wasmkeep_node_lease_failures_total` fired, though the next write landed and the lease stayed valid. It is
  a line at `info` now, and a warning when the write before it had failed too.
  `wasmkeep_node_lease_conflicts_total{found}` counts what the node found
  ([metrics](../monitoring.md#metrics)).
