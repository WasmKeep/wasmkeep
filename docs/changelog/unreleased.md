# Unreleased

[All versions](../../CHANGELOG.md)

**Coming from 0.19.3:**

- **Finalize every app at 0.19 first.** 0.20 refuses one that is not ([the order](../deploy/upgrading-to-0.20.md)).
- Your components run as they are. What changes in an SDK concerns you when you build with it.
- When you do: in Rust, a `match` on a client's error needs a last arm. In TypeScript and Python, a repeated header reads
  as its first value.
- After an error of the kind `call`, a write may have happened: read before you send it again. Some of these were `refused`.
- If you use sharded maps (a preview): deploy their new operator with them, and lift a hold with `--lift-hold`.

### Breaking changes

**The nodes, the bucket and the command line**

- **0.20 takes over an app from 0.19 on.** An app that has actors in the bucket, or registered nodes, and is not finalized
  at 0.19 is refused, and nothing is written. Start each app once on 0.19 (0.19.1 or later), also one that no node
  serves now, and run `wasmkeep cluster upgrade finalize` with that version. An app from before 0.18 goes through each
  minor version in turn. `wasmkeep cluster upgrade status` of 0.20 names the apps that are too old, and then exits with 1.
  Such an app can still be deleted and backed up, and a backup of any age restores into an app that holds nothing
  ([apps from before 0.19](../cluster-operations.md#apps-from-before-019)).
- **A data directory from before 0.4 does not start,** and nothing in it is changed. If it has a folder `actors/TENANT/`,
  start once on 0.19 with the same options.
- **`wasmkeep cluster records backfill` is gone.** It listed the actors that ended before 0.15, so that nodes remove their
  last objects. If you want that, run it on 0.19 ([more](../deploy/upgrading-to-0.20.md#what-only-019-can-still-do)).
- **`cluster verify` ends with 3, not 0, while acknowledged writes of a `peer-held` actor may be on the disk of a live
  witness only,** and `whole` is `false` in `--json`. Keep every data directory until it ends with 0. The witness brings
  the writes into the bucket by itself, mostly within minutes, so a job should run it again before it alerts on a 3
  ([exit codes](../deploy/operating.md#2-a-cluster-verify)).
- **For scripts and alerts:** `cluster upgrade status --json` has `too_old` in place of `markers`.
  `cluster status` shows only the words that a setting or a missing key can take from a node: `witness`, `place`,
  `load-moves`, `wasi3`, `traces` and `sealed-state`; every node that can serve an app has the others.
  `wasmkeep_node_lease_removals_total` has no `outcome="blocked"` any more. The reason of a node that may not serve an app
  is `the app's upgrade floor is not one that this node's version serves, or is unreadable`.

**In every SDK**

- **A write that may have happened is not `refused` any more.** When a node is lost under a call, the clients of key-value
  stores, queues, workflows, directories and databases report `call`, as for a call that timed out:
  `call to ADDRESS answered 503 of unknown outcome: ...`. They said `refused`, which means that nothing was done, so code
  that sent again could write twice. After `call`, read first
  ([consistency and failure](../kv-and-queues.md#consistency-and-failure)).
- **An error has one text in every SDK,** and says why: `directory 403: not the owner`, where it was
  `directory 403: directory refused request`. The texts of counting trees, directories and a map's admin calls
  change, most of them in Rust. The kinds and statuses stay: match on those, and look at alerts that match a text.

**By language, when you build again**

- **Rust, errors:** every `Error` of the clients and connectors (`kv`, `queue`, `workflow`, `db`, `directory`, `aggregate`,
  `shard`, `pg`, `mysql`, `redis`, `nats`) is `#[non_exhaustive]`: end a `match` with `e => ...`. These carry the
  other side's text now, so write `Forbidden(_)`: `Forbidden` and `Conflict` of `shard`; `Full`, `Forbidden` and
  `Conflict` of `aggregate`; `NotFound` and `Forbidden` of `directory`.
- **TypeScript and Python, headers:** a repeated header reads as its first value in `headers`, of a request, an actor's
  answer and `http.fetch`. It was the last one, or in TypeScript's `http.fetch` all of them joined with commas. `headers`
  is deprecated: `fields` finds a name in any case and has every value (`getAll`, `get_all`).
- **TypeScript, Python, C and Zig, WebSockets:** an actor without a hook for them refuses the connection, with close code
  1008. It stayed open, and nothing answered. An actor that only sends needs an open hook that accepts.
- **Rust, TypeScript and Python, requests out:** a timeout or a limit of 0 is the default, 10 s and 16 MiB. Where only
  the status counts, ask for 1 byte.
- **Go, D and MoonBit, key-value:** an expiry of 0 ms expires a key at once; it was dropped, and the key stayed for good.
  In Go, `kv.PutOptions.TTLMs` is a pointer: write `kv.TTL(60_000)`, or nothing for a key that stays.
- **C, D, Zig, Goose and Blood, reading one integer:** a query that failed or gave no row is not a 0 any more.
  `wk_query_int` and `queryInt` (D) end the event; where a row can be missing, use the new `wk_try_query_int` and
  `tryQueryInt`. Zig gives `error.Sql`, and `query_int` of Goose and Blood fails.

**Sharded maps (preview)**

- **A deploy lifts no hold by leaving it out.** While a class has `WASMKEEP_SHARD_HOLD`, a deploy or rollback to a version
  without it is refused and changes nothing. Lift it with `--lift-hold CLASS`
  ([after a restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **Go, Python, C and Zig have no `check` and `repair` of their own any more.** Call the map's
  [operator](../kv-and-queues.md#the-operator-of-a-map) instead (`shard.NewOperator`, `shard.Operator`,
  `wk_map_operator`, `wk.shard.Operator`), and deploy `map-operator.wasm` with the map. It compares rows and confirms a
  keeper that was put back, which they could not.
- **`repair` in Rust and TypeScript asks before its first step, for more, and more exactly:**
  - Its list has every row that the map would leave behind, and each range that it would take from the shard that
    serves it (`serves` of a `Newer`). If the directory was put back by mistake, put it forward instead of accepting.
  - It goes on only with exactly the rows that you accepted. Hand the list back as you got it; code that builds
    a `Newer` by hand has more fields to give. A list that was accepted with 0.19 is asked for again.
  - Without the hold it asks for nothing. Its report has a line `left-behind` for each such range.
- **`Admin::cancel` takes the number of the change,** which `split` and `merge` answer and `status` says, in every SDK.
  It answers `false` if that change is not in progress. It could cancel the next one.
- **A `match` on `shard::Line` needs a last arm** in Rust. New kinds, also in TypeScript's union: `NotCompared` and
  `LeftBehind` (`not-compared`, `left-behind`).

### What the next version will ask

- **0.21 drops the old names** (the table under "Changed"), and **the server side of a sharded map in
  TypeScript:** `kv.defineMapped`, `kv.mapped`, `directory.define`, `directory.init`, `directory.handle`, the functions of
  `shard` for a shard class, and `check`, `repair`, `advice` and `clearAside` of `shard.Admin`. Deploy `sharded-kv.wasm`
  and `directory.wasm` as classes of the same names, both in one deploy: they keep the rows and the map, and go on with a
  change in progress. `allow` and `config` have no counterpart there
  ([how](../kv-and-queues.md#from-the-typescript-classes-to-the-components)).
- **From 0.21, only the operator repairs a map,** no more the `repair` of an SDK, in Rust too. Deploy it now.

### Added

- **Python, Go, C and Zig can do much of what only Rust and TypeScript could:**

  | | Python | Go | C | Zig |
  | --- | --- | --- | --- | --- |
  | [Files](../files.md) | `wasmkeep.blobs` | `sdks/go/blobs` | `wk_blobs_*` | `wk.blobs` |
  | [PostgreSQL](../connect-postgres.md#call-it), [MySQL](../connect-mysql.md#call-it), [Redis](../connect-redis.md#call-it), [NATS](../connect-nats.md#call-it) | `wasmkeep.pg`, `.mysql`, `.redis`, `.nats` | `sdks/go/pg`, `mysql`, `redis`, `nats` | `wk_pg_*`, `wk_mysql_*`, `wk_redis_*`, `wk_nats_*` | `wk.pg`, `.mysql`, `.redis`, `.nats` |
  | [Several actors at once](../reference/api.md#call-many), 16 at most | `actors.call_many` | `wasmkeep.CallMany` | `wk_call_many` | `wk.callMany` |
  | [Who called](../reference/api.md#who-called) | `caller(req)` | `req.Caller()` | `wk_get_caller(req)` | `req.caller()` |
  | Client of a [big room](../designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream) (preview) | `wasmkeep.room` | `sdks/go/room` | `wk_room_*` | `wk.room` |

  For the databases in C and Zig, add `wasmkeep_connect.c` to the build. What an SDK still lacks is in
  [one list](../reference/api.md#what-an-sdk-does-not-have), each with its issue or its reason.
- **`flush` and a durable delete in every SDK:** after either, what it covers survives the loss of the node
  ([what saved means](../what-saved-means.md#flush-earlier-commits)).
- **Files larger than one call takes, in Python, Go, C, Zig and TypeScript too:** read and written in parts, as in Rust. A
  file is there once `finish` says so, or never ([how](../files.md#larger-files-in-parts)).
- **`wasmkeep new --lang python` and `--lang go`** write a counter to start from
  ([what it writes](../tutorials/first-actor.md#starting-a-project-with-wasmkeep-new)).
- **A sharded map (preview) needs no Rust toolchain.** The release has its classes as signed components, `sharded-kv.wasm`
  and `directory.wasm`, for an app in any language ([how](../kv-and-queues.md#the-map-without-a-rust-toolchain)).
- **A sharded map (preview) has an operator:** `map-operator.wasm` checks and repairs it after a restore, and says in words
  what to do next. Every SDK calls it. Deploy it with the map; `wasmkeep deploy` warns if it is missing
  ([the operator of a map](../kv-and-queues.md#the-operator-of-a-map)).
- `backup restore` ends with the app's sharded maps, and says which serve nothing until they are repaired.
- Python (`sockets.try_send`), MoonBit (`try_send`), C, Zig and D (the last error's kind) say why a WebSocket message was
  not queued: the connection is gone, or its client reads too slowly.

### Changed

- **One name for one call in every SDK** ([all of them](../reference/api.md#the-clients)). The old names still work, and go
  in 0.21:

  | Language | Was | Is |
  | --- | --- | --- |
  | TypeScript | `actors.self()` | `actors.selfAddress()` |
  | Go | `wasmkeep.Self()` | `wasmkeep.SelfAddress()` |
  | TypeScript, MySQL | `mysql.exec(...).changed` | `mysql.exec(...).rows`; a `batch` keeps `changed` |
  | C, sharded maps | the field `answered` of a `wk_kv_map` | `wk_kv_map_last_answered(&map)`, with the map's version |
  | Zig, sharded maps | `MapClient.answered()` | `MapClient.lastAnswered()`, with the map's version |
  | Zig, sharded maps | `MapClient.withDirectoryClass()` | `MapClient.directoryClass()` |

- Python, Go, C and Zig list a sharded map 16 shards at a time, as Rust and TypeScript do. In Go, make the client with
  `kv.NewMap(class, map, wasmkeep.Actors)`: `kv.NewMapped` asks one shard after the other, and is deprecated.
- **`actor restore` begins at once,** also right after a node's start, where it could wait up to 41 s. The restored actor
  still waits 31 s before it runs.
- The first actor of a new app takes 14 requests to the bucket in a row, not 17, and a deploy takes fewer too.
- `serve` keeps `--no-placement`, `--no-rebalance`, `--rebalance-by-load`, `--no-witness`, `--no-idle-compaction`,
  `--no-idle-sweep` and `--no-lease-removal`. The notes of 0.19.0 said that 0.20 would take them in the node file only.

### Fixed

- **An actor notices a restore of the whole app, also from an old backup.** Concerned are apps put back with
  `wasmkeep backup restore` whose queues, stores, rooms, trees or own code count something that others keep. Such an actor
  could give numbers again that somebody held. Each actor that was put back starts at `.1` now, once
  ([incarnations](../concepts.md#incarnations)). It costs one write to the bucket for each, at its first event.
  - **What to do:** use 0.20 for the command and for the nodes. The second `actor restore` that the notes of 0.19.3 ask for
    is then not needed.
  - **Not noticed:** an actor that was created, or deleted and used again, after the backup was taken.
  - **Sharded maps of a backup from before their classes ran 0.19** serve nothing until they are repaired, as those of a
    later backup did already ([the steps](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **An actor of a `peer-held` class is not down while its own node lives.** If uploads failed for some 20 s and the
  witness then was dead, the actor answered `503` until the witness was back, though its node had every write. The
  node keeps those writes in memory now, for an hour and 64 MiB at most, and serves the actor soon after the bucket answers
  ([how](../protocols/witnesses.md#when-the-owner-lives-and-the-witness-does-not)).
- **A node that starts answers no visitor with `503` for an app that is not ready yet.** With several apps in one process, the
  public port opens once each has started or failed to, 10 s after the first at most; in 0.19 it opened with the
  first. With `serve --app`, it opens once the node has looked whether the app was deleted. Until then a balancer tries
  another node ([retries at the balancer](../deploy/front-door.md#route-by-actor-recommended)).
- **A repair of a sharded map (preview) leaves no range without a server where a shard has all of its rows.** In two cases it set
  them aside, and nobody served the range until you had chosen a copy; no row was lost. This needs shards and a keeper of
  0.20. If a change has to wait for rows that a shard keeps aside, `check` says `blocked` and the advice says what to clear.
- **A repair says which ranges it could not compare,** in a line `not-compared`: one of the two shards is in TypeScript, or
  built with an SDK before 0.19. An empty list looked like "nothing is newer".
- **A lease write that the bucket refuses once, without cause, is no warning and no failure any more.** The alert on
  `wasmkeep_node_lease_failures_total` fired, though the next write landed. `wasmkeep_node_lease_conflicts_total{found}`
  counts them ([metrics](../monitoring.md#metrics)).
- **A start after a `SIGKILL` claims no second process that it cannot know of.** A late write of the dead process looks the
  same. The reason is `another process wrote this node's lease while it started`: act only if the next start ends so too
  ([node not ready](../troubleshooting.md#node-not-ready)).
- Zig: an error that a handler returned was sent to the caller by name, and not logged. The answer is `actor error`, and
  the log has the error.
- C, Zig and D: a `content-type` that you add is the response's only one.
- A response header that is not valid is left out alone, and logged. In C and Zig all were lost with it; in TypeScript and
  Python the request ended with a `500` after its writes.
- Big rooms (preview): the guide says what to do [if some clients cannot join, or hear
  nothing](../designing-for-hot-actors.md#when-some-clients-cannot-join-or-hear-nothing), after a restore or a delete.
