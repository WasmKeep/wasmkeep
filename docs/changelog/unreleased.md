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
- **`check` and `repair` of a sharded map are gone from Go, Python, C and Zig,** with their reports, lines, steps
  and plans. They could not compare rows or confirm a keeper that was put back. Call the map's operator instead, which
  does (`shard.NewOperator`, `shard.Operator`, `wk_map_operator`, `wk.shard.Operator`): deploy `map-operator.wasm`
  of the release with the map ([the operator of a map](../kv-and-queues.md#the-operator-of-a-map)). In TypeScript the
  same calls of `shard.Admin`, and `advice` and `clearAside`, are deprecated, and go in 0.21: use `shard.Operator`.
- **A repair whose keeper is not confirmed shows its list before it does anything, and shows more:** every row that
  the map leaves behind, also of a change that would still have brought it, and each range that a shard serves
  though the map names another, also if no row differs. Accepting the list is the word that it may take that range from
  the shard that serves it: put the directory forward instead if it was put back by mistake. `Newer` has the field
  `serves` for it.
- **A `repair` of a sharded map that is not held asks for nothing:** clients write meanwhile, so its list was another one
  by the time that you had accepted it. It returns the report, with the line `left-behind N RANGE M KEYS` for each range
  that it would have listed. Hold the map to go on from there.
- **Errors in Rust keep the text of the actor that refused:** `Forbidden` and `Conflict` of
  `shard::Error`, `Full`, `Forbidden` and `Conflict` of `aggregate::Error`, `NotFound` and `Forbidden` of
  `directory::Error`. Write `Forbidden(_)` where you match them. And every `Error` of the clients and
  connectors (`kv`, `queue`, `workflow`, `db`, `directory`, `aggregate`, `shard`, `pg`, `mysql`, `redis`,
  `nats`) is `#[non_exhaustive]` now: a `match` on it needs a last arm (`e => ...`), and kinds to come
  break nothing.
- **The errors of a directory and of a counting tree say why, in every SDK:** `directory 403: not the
  owner`, where they said `directory 403: directory refused request`. The kinds and the statuses are the
  same: match on those.
- **This version takes over an app from 0.19 on** ([upgrading to 0.20](../deploy/upgrading-to-0.20.md) has
  the order, and what cannot be undone from which moment). An app that has actors in the bucket, or registered
  nodes, and is not finalized at 0.19 is refused: by a node, by a server with `--app` and a bucket, and by
  every command that writes to it. Nothing is written. Before you install this version:
  1. start each app once on 0.19 (0.19.1 or later), also an app that no node serves now, and one of a version before 0.18
     on each minor version in turn;
  2. run `wasmkeep cluster upgrade finalize` with that `wasmkeep`.

  After the install, `wasmkeep cluster upgrade status` names each app that is still too old, and then
  exits with 1. An old app can still be deleted (`app delete`) and saved (`backup create`), and a backup
  of any age restores, into an app that holds nothing: over an app from before 0.19 a restore is
  refused ([apps from before 0.19](../cluster-operations.md#apps-from-before-019)).
- **A data directory from before 0.4 does not start.** A folder `actors/TENANT/` in it holds databases that
  no version from 0.4 on moved yet: start once on 0.19 (0.19.1 or later) with the same options. This
  version refuses the start, and changes nothing there.
- **`wasmkeep cluster records backfill` is gone.** It listed, once per app, the actors that ended before
  0.15, so that the nodes remove their last objects. If you want that, run it on 0.19 before.
- **`cluster upgrade status --json` has the key `too_old`** (the apps above, each with the reason) in
  place of `markers`, whose per-actor markers no app of 0.19 has.
- **`wasmkeep_node_lease_removals_total` has no `outcome="blocked"` any more:** nothing blocks the
  removal of a released lease now. Take it out of a dashboard or an alert that names it.
- **`cluster verify` ends with 3, not 0, while writes that a `peer-held` actor acknowledged may be on the
  disk of a live witness only,** and `whole` is false in `--json`. With 0, a script could take the data
  directories for spare and lose them. Each line says whether the witness brings the writes into the bucket
  by itself (from 0.19.1, within some minutes) or needs a request. A job that alerts on any code but 0
  should run again some minutes later before it does so for a 3
  ([exit codes](../deploy/operating.md#2-a-cluster-verify)).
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

- **A sharded map has an operator:** `map-operator.wasm` in the release, one class that checks and repairs a
  map after a restore and says what to do next, for an app in any language
  ([the operator of a map](../kv-and-queues.md#the-operator-of-a-map)). Deploy it with the map;
  `wasmkeep deploy` warns when it is missing, and `Admin::setup` writes it to the log. Every SDK
  calls it. A repair that takes longer than a call goes on in the next one.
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
- **Python, Go, C and Zig say who called an actor** (`caller(req)`, `req.Caller()`, `wk_get_caller(req)`,
  `req.caller()`), as Rust and TypeScript do: the app's front, another actor by its address, or outside.
  With it `host`, `scheme` and `unavailable`, the answer to a call that failed
  ([who called](../reference/api.md#who-called)). An actor no longer has to read the header by hand to
  decide who may do what.
- What Rust, TypeScript, Python, Go, C or Zig lacks although another of them has it is
  [one list](../reference/api.md#what-an-sdk-does-not-have) now, whole modules included, each with its
  issue or its reason.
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

- **A `repair` of a sharded map leaves no range without a server where a shard still has all of its rows** (shards
  built with the Rust SDK). In two cases it set those rows aside too, so nobody served the range until you had
  chosen one of two copies; no row was lost. First: a shard that gets a range back in a merge kept rows of it from before,
  and the keeper was put back: the change waits now, `check` says `blocked`, and the advice says which rows to clear.
  The keeper takes that change for its own again and grants no other beside it. This needs the shards and the keeper of
  0.20. Second: the directory was put back to before a split that had been committed. The shard that has the rows serves
  them again.
- **The advice of `check` names `repair` no more where only you can go on:** while a change waited for rows aside, it could
  do so again and again.
- An empty `x-wasmkeep-caller` counts as no caller in every SDK's queue consumer, database, workflow and store,
  as it did in Go. The node never sends one, so no request is answered otherwise today.
- `scheme` in TypeScript took a byte order mark or a no-break space before `https` away, and Rust the latter; both
  leave only spaces and tabs out now, and answer `http`.
- **An actor can tell that the whole app was restored, also from an old backup.** This concerns apps that you put back
  with `wasmkeep backup restore`, and whose actors count something that others keep (`WASMKEEP_HOST_INCARNATION`, the
  SDK's queues, stores, rooms and trees). The value changed, but its count stayed at `.0`, which reads as "never
  restored" to code that had stored nothing before the backup. Now each actor that was put back starts at `.1`, once.
  It costs one write to the bucket for each actor, at its first event after the restore. What to do: use 0.20 for `backup restore`
  and the nodes. The second `actor restore`, to now, that the notes of 0.19.3 ask for is then not needed.
  Still not noticed: an actor that was created, or deleted and used again, after the backup was taken. It starts anew
  after the restore, and gives its first numbers again.
  - **If the app has sharded maps** and the backup is from before their classes ran 0.19: each such map now serves
    nothing until it is repaired, where before it served at once, right or not. A map of a later backup waited for the
    repair already. Hold it, start the nodes, and repair
    ([the steps](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **`backup restore` names the sharded maps of the app at its end,** says which of them serve nothing until they are
  repaired (those of the Rust classes; one in TypeScript serves at once, unprotected), and links to the steps. It finds
  them in the restored actors themselves. Before, nothing told you.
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
- **A start no longer claims that another process runs with its node id when it cannot know.** After a
  `SIGKILL`, a lease write that the dead process had sent can reach the bucket seconds later, and the next
  start took it for a second process. It says both now, that the next start checks again for about 15 s,
  and that you have to act only if that one ends the same way. The reason in `/_wasmkeep/ready`, in
  `wasmkeep_not_ready` and in the exit line is new for this case: `another process wrote this node's lease while it started`
  ([node not ready](../troubleshooting.md#node-not-ready)).
- **An actor of a `peer-held` class is no longer down while its own node lives.** If uploads to the bucket
  failed for some 20 s, the node gave the actor up, and with its witness dead no node could take it, not even
  the one that had every write: `503` until the witness was back. That node now keeps the acknowledged writes
  in memory, for an hour and 64 MiB at most, and serves the actor again soon after the bucket answers
  ([how](../protocols/witnesses.md#when-the-owner-lives-and-the-witness-does-not)).
