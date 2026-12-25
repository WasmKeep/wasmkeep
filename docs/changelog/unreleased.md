# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **A deploy no longer lifts the hold of a sharded map by leaving it out.** While a class has
  `WASMKEEP_SHARD_HOLD`, a deploy or rollback to a version that does not name it is refused and changes
  nothing: from the file or with flags, for example one that CI runs in the middle of a repair. Name the hold
  in the class's configuration, or lift it with the new `--lift-hold CLASS`. A script that lifted it by
  leaving it out needs that flag ([after a
  restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **Errors in Rust keep the text of the actor that refused:** `Forbidden` and `Conflict` of
  `shard::Error`, `Full`, `Forbidden` and `Conflict` of `aggregate::Error`, `NotFound` and `Forbidden` of
  `directory::Error`. Write `Forbidden(_)` where you match them. And every `Error` of the clients and
  connectors (`kv`, `queue`, `workflow`, `db`, `directory`, `aggregate`, `shard`, `pg`, `mysql`, `redis`,
  `nats`) is `#[non_exhaustive]` now: a `match` on it needs a last arm (`e => ...`), and kinds to come
  break nothing.
- **The errors of a directory and of a counting tree say why, in every SDK:** `directory 403: not the
  owner`, where they said `directory 403: directory refused request`. The kinds and the statuses are the
  same: match on those.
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
- **Python, Go, C and Zig are clients of a big room,** as Rust and TypeScript are: publish into it, read its
  history, and get the page a browser reads (`wasmkeep.room`, `sdks/go/room`, `wk_room_*`, `wk.room`). The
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
  too (`Answered.Version`, `answered_version`, `answeredVersion`). In Go, make it with
  `kv.NewMap(class, map, wasmkeep.Actors)`: `kv.NewMapped` still works, asks one shard after the other and
  knows no version, and is deprecated.

- Python (`sockets.try_send`), C, Zig, D (the last error's kind) and MoonBit (`try_send`) say why a
  WebSocket message was not queued: the connection is gone, or its client reads too slowly.

### Changed

- **The server side of a sharded map is deprecated in TypeScript, and goes in 0.21:** `kv.defineMapped`,
  `kv.mapped`, `directory.define`, `directory.init`, `directory.handle` and the functions of `shard` for a
  shard class. Deploy `sharded-kv.wasm` and `directory.wasm` as classes of the same names, both in one
  deploy: they keep the rows and the map, and go on with a split or a merge in progress. `kv.Client` and
  `shard.Admin` stay
  ([from the TypeScript classes](../kv-and-queues.md#from-the-typescript-classes-to-the-components)).
### Fixed

- A Zig handler that returned an error sent its name to the caller and logged nothing. The answer is
  `actor error`, as in the other SDKs, and the error is in the log.
- A `content-type` added as a header in C, Zig and D is the response's only one; it was sent beside
  the default.
- One response header that is not valid is left out alone, and logged, in every SDK. In C and Zig all
  headers were lost with it, and in TypeScript and Python the request ended with a `500` after its
  writes.

**The next three are about sharded maps with classes in TypeScript.** They hold only when every shard of the map runs a
class built with this version: build and deploy it, and only then restore a part of the map.

- **A shard written in TypeScript no longer deletes rows because its change "has ended".** During a split or
  a merge, the source deletes its rows once the target serves them. It also took the answer that the change had
  ended for that. After a restore or a `repair` it can mean something else: the target's copy is aside, and rows can be
  missing in it. The source now keeps its rows, aside, and ends the change, as a Rust shard does. Since 0.16.0. We
  know of no way there without a restore.
- **A shard written in TypeScript takes no copy for whole once it has begun to delete it.** The copy kept its seal
  until the last batch. A `repair` that came between two batches could open it with rows missing. It now loses the seal
  with the first batch, takes no page, and is copied again, as in Rust. Since 0.16.0.
- **A split or a merge of shards written in TypeScript notices a target that was put back by one page.** If the answer to
  an earlier page had been lost, it did not, and an acknowledged write could be missing in the copy when the source
  deleted its own rows ([#920](https://github.com/WasmKeep/wasmkeep/issues/920), fixed for Rust in 0.19.0).
- **`Admin::cancel` of a split or a merge answers only once the bucket has it.** It could say `cancelling` while
  the upload was still on its way. If the shard's node died then, the change went on. It is an error now, and
  you call it again. In the Rust and the TypeScript shards, since 0.12.0.
- **A `repair` that ends says which ranges it did not compare:** a line `not-compared N RANGE M` in its report, for a
  shard whose class is written in TypeScript or built with an SDK before 0.19. An empty list looked like "nothing is
  newer". In the Rust and the TypeScript SDK.
- **`Admin::repair` raises the keeper's counters also when `check` is clean.** It left them out if there was nothing
  else to do. A keeper of an SDK before 0.19, or in TypeScript, that had been put back could then give the number of
  a change or of a shard a second time. A Rust keeper of 0.19 is not concerned: it asks for a repair after every
  restore. In every SDK that has `repair`.
- **`repair` in Go, Python, C and Zig no longer leaves newer rows behind without a word.** The Rust and the TypeScript
  SDK compare the rows first, and stop with a list. The other four set them aside, and could end clean. They refuse now,
  before their first step, if a shard has rows in a range that the map gives to another, and name the two SDKs whose
  `Admin` compares them.
