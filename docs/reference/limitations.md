# Limits

The numbers that your app can meet, how to change them, and what WasmKeep does
not do yet.

[Where WasmKeep stands](../../README.md#status) says what it is ready
for today. It has not run under heavy production traffic yet, and its clusters
are not tested on AWS S3. Run code that you trust: see the [security
model](security.md).

## The numbers

"Fixed" means that no flag changes it. "Node" means one `wasmkeep` process. All
flags are for [`wasmkeep serve`](cli.md). With several apps on a node, the
[node file](node-file.md) can set lower limits for each one.

### Requests

| Limit | Value | Change it |
| --- | --- | --- |
| Body | 16 MiB, then `413` | Fixed |
| Head | 64 KiB and 100 fields, then `431`. Between nodes, WasmKeep may add 24 KiB and 32 fields | Fixed |
| Time to send the head, and idle time between two requests | 30 s | Fixed |
| Connections, for the node | 10,000. The others wait | `--max-connections` |
| Connections of one address, on HTTPS | 256 | `--max-connections-per-address` |
| Front requests at once, for the node | A tenth of `--max-instances`, then `503` | `--max-front-requests` |
| Rate limit rules of an app | 32 | Fixed |

### Events

An event is one request, message or alarm that an actor handles.

| Limit | Value | Change it |
| --- | --- | --- |
| CPU of an actor's event | 50 ms | `--cpu-budget-ms` |
| CPU of a front request | 50 ms | `--front-cpu-budget-ms` |
| CPU of SQL in an event | 2 s | `--sql-cpu-budget-ms` |
| Time of an event, with waiting | 30 s | Fixed |
| Events of an app with [long SQL](#long-sql) that run at once | 2 for each processor, the others take turns | Fixed |
| SQL calls of an app at once, the others wait | 384 divided by the apps of the node, 16 at least | `max-sql-in-flight`, to lower it |
| Events that wait for one actor | 1,024, then `429` | Fixed |
| Memory | 128 MiB for each of 2 memories at most, and 32 core instances | Fixed |
| Host objects held at once | 4,096, then the event fails | Fixed |
| Actors and front requests in memory, for the node | 1,000 | `--max-instances` |
| Time before an idle actor leaves memory | 30 s | `--idle-timeout-secs` |
| Answers that a node holds in [gated classes](../build/what-saved-means.md#gated-writes) | 64 MiB, and for one actor 4 MiB and 1,024 answers. Then the next requests wait | Fixed |
| Body of one such answer | 1 MiB while it waits, then the write waits | Fixed |
| Time for a caller to take the next piece that is ready | 30 s, then the body breaks off | Fixed |
| Text of an error in a gated class | 3,840 bytes, the rest is cut | Fixed |
| Wait before a failed alarm runs again | 1 s, doubled each time, 5 min at most | Fixed |
| Log lines per second | 50 for an actor, 1,000 for an app, 5,000 for the node, 4,096 bytes each | `--guest-log-rate`, for an actor |

#### Long SQL

Once the SQL of an event has used 5 ms of CPU, the event takes turns with the
other long ones of its app: 20 ms each while others wait. So it takes longer when
many run at once, and the wait counts in its 30 s, not in its 2 s of SQL. Short
events do not wait for these turns, and each app of a node has its own. All of them
still share the processors.

A statement over its limit is stopped within about 50 ms, also in the middle of a long
step: a large JSON document, a sort, a table that is cleared or dropped, a full text
query of many words. What it wrote is undone. Memory that it holds is freed first, which
can take longer: up to a tenth of a second after a sort of millions of rows, half a
second after a 16 MiB text with millions of different words for a full text index, and
about a second after a full text query with millions of words.

SQL also needs a thread of the node. An event known to be long leaves half of its
app's threads to the others. That is known once it has used 5 ms, or if the actor's
last event was long: the first heavy query of many actors at once can take all of
them, and short events of that app then wait. With more than 24 busy apps on a node,
an app can wait for the threads of another.

### Database of an actor

| Limit | Value | Change it |
| --- | --- | --- |
| Size | 1 GiB | Fixed |
| One value | 16 MiB | Fixed |
| Result of a query | 16 MiB | Fixed |
| One call to the database, with its parameters | 32 MiB | Fixed |
| Changes in an event | 256 MiB, then writes fail until it ends | Fixed |
| Work of a statement | 2,000,000 compiled steps, then `quota-exceeded` | Fixed |
| SQLite's memory, for the node | 4 GiB | `--sqlite-heap-bytes`, 64 MiB at least |

### Names and settings

| Limit | Value | Change it |
| --- | --- | --- |
| Name of an actor | 256 bytes | Fixed |
| Name of a tenant, app or class | 64 characters | Fixed |
| A `config` or `env` file | 1 MiB | Fixed |
| Name of a setting | 128 bytes | Fixed |

### Calls and outbound HTTP

| Limit | Value | Change it |
| --- | --- | --- |
| Calls inside calls between actors | 16 deep | Fixed |
| Calls at once with `call-many` | 16 | Fixed |
| Path and headers of a call | 62 KiB, 96 headers | Fixed |
| Headers that your code builds | 64 KiB, then the event fails | Fixed |
| Outbound requests at once | 16 for an actor, 256 for the node | Fixed |
| Name lookups at once | 4 for an actor, 32 for the node | Fixed |

With several apps, one app gets at most half of the node's outbound requests and
lookups.

### WebSockets

| Limit | Value | Change it |
| --- | --- | --- |
| Of one actor | 1,000, then `503` | `--max-sockets-per-actor` |
| Of the node | 50,000, or [fewer with few open files](socket-limits.md#open-files) | `--max-sockets-per-node` |
| Message from a client | 1 MiB | Fixed |
| Waiting for a slow client | 256 messages or 4 MiB | Fixed |
| Channels on one WebSocket | 32 | `--max-channels-per-socket` |

[WebSocket limits](socket-limits.md) has the others. The
[security model](security.md#limits-at-a-glance) has those against hostile clients.

### Files

| Limit | Value | Change it |
| --- | --- | --- |
| Key | 512 bytes | Fixed |
| File written with `put` | 16 MiB | Fixed |
| File written as a stream | 1 GiB | `--max-blob-bytes`, 5 GiB at most |
| Streams at once, for an actor | 16 writes and 16 reads | Fixed |
| Files that wait on the node's disk | 1 GiB for an app, 4 GiB for the node | Fixed |
| Downloads at once through a node | 512, then `503` | `--max-open-downloads` |
| All files of an app | None | `--max-app-blob-bytes` |
| Static assets | 20,000 files, 25 MiB each, 512 MiB in all | Fixed |

### Connections and jobs

| Limit | Value | Change it |
| --- | --- | --- |
| Connections of an app | 8 | Fixed |
| Calls at once, for the node | 256 | Fixed |
| Size of a pool, for the node | 32 | [`pool`](project-file.md#connectionsname) sets less |
| Object in a call to your own S3 bucket | 16 MiB, and 256 MiB at once for the node | Fixed |
| Jobs of an app | 256 | Fixed |
| Tries of a job | 12 | [`attempts`](project-file.md#jobsname), 1 to 100 |
| Time of one try | 25 s | `timeout_seconds`, 1 to 25 |

Each [service page](../connect/connections.md) has the limits of its calls.

### What is kept

| What | How long | Change it |
| --- | --- | --- |
| Old history of an actor in the bucket | 1 hour. That of a deleted actor goes at once | `--history-retention-secs` |
| Old versions of an app | 1 hour, and the last five | `--version-retention-secs` |
| Unused copies on a node's disk | 7 days | `--local-copy-retention-secs` |

## What can lose or repeat data

- **What a read answered can be taken back** after two crashes in a row, unless
  the app uses the
  [recorded-head format](../operate/upgrading.md#the-recorded-head-ownership-format)
  and every live node announces `history-by-record`. In every app, a read that
  answers with a plain write that is not uploaded yet can be taken back.
  [What saved means](../build/what-saved-means.md) says how to avoid it
  ([#816](https://github.com/WasmKeep/wasmkeep/issues/816)).
- **`peer-held` writes after all nodes stop.** If the log said `not complete`, keep
  the data directory of every node until `wasmkeep cluster verify` shows no wait.
  **Never start a witness from an older copy of its disk.** The
  [check for that](../operate/cluster-operations.md#a-witness-with-an-older-disk)
  can miss about the last 2 s of writes. An actor whose name is longer than about
  200 characters once encoded can need a request before its writes reach the
  bucket.
- **A job can run more than once, or never.** Save its run ID with its effect. See
  [scheduled jobs](../build/scheduled-jobs.md).
- **Restoring one part of a sharded map** (preview) removes what that part wrote
  after the moment you choose. Some ranges can wait for `wasmkeep map repair`: keep
  the map on hold until it ends. This was checked in a model, not proven. See
  [the restore](../operate/backup-and-restore.md#restore-one-part-of-a-map) and
  [every known way to lose writes](../adr/0058-a-restore-brings-back-rows-not-rights.md#the-known-ways-to-lose-writes-case-by-case).
- **Encryption is off until you turn it on**, for each app, and **you cannot turn it
  off again**. Without it, whoever reads the bucket or a backup reads the data.
  **If you lose the key, you lose the data.** It never covers static assets, a
  node's disk, or names, sizes and times. Copies made before stay readable. See
  [encrypting an app](../deploy/encrypting-an-app.md).
- **In an app without encrypted files**, someone who can read the bucket and reach a
  node can create a new file through a link. They cannot replace or delete one
  ([#967](https://github.com/WasmKeep/wasmkeep/issues/967)).

## What is not there yet

| You want | Today |
| --- | --- |
| One actor that uses several servers | One actor handles one event at a time, on one node. A strict write waits for the bucket. [Split the work](../build/hot-actors.md) between actors ([#816](https://github.com/WasmKeep/wasmkeep/issues/816)) |
| Running actors that spread by load | `--rebalance-by-load`, off by default: its tests are not finished. With few actors, a node can stay fuller than the others ([#799](https://github.com/WasmKeep/wasmkeep/issues/799)) |
| A map that splits by itself | A preview, [in Rust only](../build/sharded-maps.md#split-by-size-automatically) |
| One limit for an app on the whole cluster | Limits count on each node. Only [`pool-total`](../connect/connections.md#a-limit-for-the-whole-cluster-pool-total) covers the cluster. Apps on a node share its CPU and memory |
| An exact stop for SQL | One step on a value of up to 16 MiB ends first. This can take some tenths of a second |
| WASI 0.3 | [Experimental](../build/wasi-0-3.md), off by default ([#615](https://github.com/WasmKeep/wasmkeep/issues/615)) |
| Another language for a class that has data | Keep the SDK language of each class. Patterns such as queues do not save data the same way in each one, and nothing converts it ([#480](https://github.com/WasmKeep/wasmkeep/issues/480)) |
| An upgrade that skips versions | Stop every node first. Without a stop, go one minor version and one node at a time. See [upgrading](../operate/upgrading.md) |
| A fixed limit on a node's disk | Copies of actors stay after a move, and no limit covers them all. [Watch the disk](../operate/cluster.md#unused-local-copies) ([#484](https://github.com/WasmKeep/wasmkeep/issues/484)) |
| A witness on a full disk | It keeps 4 MiB to hand over what it holds. Without that space it refuses new writes. [Details](../protocols/witnesses.md#a-full-disk) |
| A witness that forgets removed apps | It can keep some bytes of an app that it no longer serves. They count in its 256 MiB until the app is deleted or you replace the data directory |
| A restore that you can always abort | `--abort` refuses when the journal does not have enough information to keep the files. [Finish the restore](../operate/backup-and-restore.md#if-a-restore-stops-half-way), then restore its undo run ([#961](https://github.com/WasmKeep/wasmkeep/issues/961)) |
| A fast full check of a backup | `backup verify` reads every file, which costs time and traffic. `--sample` and `--skip-file-bodies` read less, and the report says so |

The [roadmap](../../ROADMAP.md) says what comes next.
