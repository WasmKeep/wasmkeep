# Concepts

What an actor is, what happens to it over its life, and what WasmKeep
promises about it. Read [What is WasmKeep?](overview.md) first for the why;
this page is the how. Exact signatures are in the
[API reference](reference/api.md).

## Addresses

An actor's address is `tenant/class/name`:

- **class**: one compiled component, given a name when it is served
  (`--actor chat=chat_room.wasm`) or deployed.
- **name**: 1 to 256 bytes of any text without `/` or control characters,
  other than `.` and `..`. Every distinct name is a separate actor with its
  own database. There is no "create" step: the first event to a name creates it.
- **tenant**: the owner of apps (a team, or a client of the operator; not
  a customer of your app, which is an actor name). A node started with
  `--actor` serves the tenant `default`; `--app acme/shop` serves app
  `shop` of tenant `acme`. What an app is, and what is planned for it, is
  in [ADR 0021](adr/0021-the-app-model.md).

Class and tenant are identifiers: lowercase letters, digits and `-`,
starting with a letter, up to 64 bytes (`[a-z][a-z0-9-]{0,63}`). So is
the app name in `--app TENANT/APP`: the first `wasmkeep deploy` of an app
refuses a tenant or app name outside it. An app deployed before that rule
keeps its name. Only the first deploy checks it: `wasmkeep secrets set`
before that accepts any name, so set secrets after the first deploy, or
check the name yourself.

Over HTTP, an actor lives at `/actor/<class>/<name>`, and anything after the
name is the path it sees:

```text
GET /actor/chat/lobby/history?limit=20
    → class "chat", actor "lobby", which sees GET /history?limit=20
```

Names are URL-decoded (`room%201` is the actor `room 1`). The path an actor
sees has its address removed; it reads its own address with
`actors.self-address` (`actors::self_address()` in Rust, `actors.selfAddress()` in
TypeScript), for links to itself or anything keyed by its name.

**Who may create an actor.** By default anyone who can reach the server
can create an actor by requesting a new name. For classes whose actors
another actor manages, serve them with `--access CLASS=existing`: outside
requests then reach only actors that exist, and a new name answers 404
without creating anything (no database, no lease, nothing in the bucket).
Actors create them with `actors.call`. `--access CLASS=existing:main,admin` does the same but lets outside
requests create those names (a class's well-known actors).
`--access CLASS=internal` refuses
outside requests altogether (403): only actors and alarms reach the class.
See [ADR 0010](adr/0010-who-may-create-an-actor.md). An app deployed with
`wasmkeep deploy` carries its rules in the deploy instead
(`wasmkeep deploy --access CLASS=MODE`), so every node applies the same ones
with the code they protect ([Running a cluster](cluster-deploying.md#access-rules-and-configuration)). Paths outside
`/actor/` go to the optional front, a stateless component given to `serve`,
except `/_wasmkeep/`, which the server keeps for itself (`/_wasmkeep/health`
and `/_wasmkeep/ready` for load balancers, see [Monitoring](monitoring.md)).
`/actor/` never reaches the front, also on a node that serves no actors
(404).

## The front

The front ([ADR 0023](adr/0023-the-front.md)) is a plain `wasi:http`
component, the `wasmkeep:actor/front` world: a fresh instance per request,
no state. It routes, signs users in and renders pages, and calls the
node's actors with `actors.call`:

- **An inside caller.** Its calls reach `internal` classes and create
  actors of any class, as an actor's do. The callee sees
  `x-wasmkeep-caller: <tenant>/_front/main` (`default/_front/main` for
  `serve` without `--app`). `_front` is never a class, so nothing can call
  the front back, and `actors.call("_front/main")` fails with
  `invalid-address`. Validate names taken from a URL before calling: each
  new name is a new actor and a new database.
- **Its values.** `env.get` reads the files given with `serve --front-env
  FILE` (`NAME=value` lines, as `--env` for a class). `self-address`
  returns `<tenant>/_front/main`.
- **What the app keeps, it reaches through actors:** a front has the clients of
  key-value stores, queues, workflows, databases that an actor keeps, sharded maps
  (their operator's calls too), big rooms and counting trees, and of the
  connections to a database server or a broker. It has no storage, alarms or
  WebSockets of its own, since each request gets a new instance; using one is an
  error, in all but Python when it is built. A queue delivers to an actor, never to the front.
- **The host's headers are the host's.** Every `x-wasmkeep-` header or
  trailer a client sends is removed before the front sees the request, and
  every one the front sets on its response is removed before the client
  gets it. On
  `actors.call`, the host drops every `x-wasmkeep-` header a guest set
  (actors too), but the five the SDKs' key-value, queue and sharded-map
  clients send (`x-wasmkeep-kv-expect`, `-kv-ttl-ms`, `-kv-durable`,
  `x-wasmkeep-queue-delay-ms`, `x-wasmkeep-shard-hint`), and sets the
  actor and caller itself.
- **Limits.** A 30 s wall per request, response included. A call gives
  up with `timeout` while 5 s of that wall remain, or after the actors'
  call limit, whichever comes first, so the front can still answer. At most
  `--max-front-requests` front requests run at once (by default a tenth of
  `--max-instances` beside actors, resident actors getting the rest of the
  pool, and the whole pool on a node without actors); past it the
  node answers 503 with `Retry-After: 1` without running the front. At most
  a quarter of those may wait on one actor at once; past it the call fails
  with `failed("front busy: ...")`. The front's CPU time per request is
  `--front-cpu-budget-ms` (50 ms), apart from the actors'. A `1xx` status
  from the front becomes a 500. A client that leaves before the end of its
  answer stops the front's instance and frees its slot; one that sends its
  body slowly holds the slot up to the wall, so put a proxy that buffers
  request bodies in front of the node (nginx does by default, see [the
  front door](deploy/front-door.md)).
- **WebSockets** ([ADR 0027](adr/0027-sockets-through-the-front.md)). A
  WebSocket upgrade outside `/actor/` reaches the front as a plain GET
  that the host marks with `x-wasmkeep-upgrade: websocket` (a client
  cannot send it). The front may answer with a **hand-off**, three
  headers naming the class, the name (percent-encoded) and the path
  (`hand_off(class, name, path)` in Rust and Python, `handOff` in TypeScript,
  `HandOff` in Go, `wk_hand_off` in C, `wk.handOff` in Zig): its
  instance stops and its slot is freed, and the host opens the socket on
  that actor of the app as an inside caller, so the class can be
  `internal`. `on-websocket-open` receives the front's path; every event
  of that socket admits as inside, after hibernation too. A refusal
  (unknown class, invalid name, the actor's own error) reaches the client
  as an HTTP error (404, 400, 403 with the actor's reason), never as a
  socket that opens and closes. Sockets at `/actor/<class>/<name>` are
  outside: an actor whose class is `internal` therefore knows
  every socket it has came through the front.
- **Channels** ([ADR 0050](adr/0050-channels-several-actors-over-one-websocket.md),
  see [WebSockets](#channels-several-actors-over-one-socket)). A
  handshake offering the `wasmkeep.channels.v1` subprotocol reaches the
  front marked `x-wasmkeep-upgrade: channels`; the front accepts it as a
  channel socket (`accept_channels` / `acceptChannels`), and then decides
  each channel the client subscribes, on a request the host marks
  `x-wasmkeep-upgrade: channel` (`is_channel` / `isChannel`), by handing
  it off as above.
- **SDKs.** Rust (`wasmkeep_sdk::front`), TypeScript
  (`@wasmkeep/sdk/front`, `wasmkeep-ts build --world front`), Python
  (`wasmkeep.Front`, `python -m wasmkeep build APP --world front`), Go
  (`wasmkeep.ServeFront`), C (`wasmkeep_front.h`) and Zig (`wk.front`) build fronts,
  with helpers: `caller()` (the front, an actor, or outside; actors use it
  to answer their front only), `host()`, `scheme()` (from the first
  `X-Forwarded-Proto`, only as good as the proxy that sets it; on the node's own
  [HTTPS port](deploy/https.md) the node sets it) and
  `unavailable(err)` (503 with `Retry-After: 1` for `failed` and
  `timeout`). [Which one to
  take](languages.md#which-language-for-a-front).
  [`examples/todo-front`](../examples/todo-front) is one.
- **Where it runs.** On the node that received the request, on the public
  port only: it is never forwarded, and the cluster port does not serve
  it. Its calls to an actor on another node are signed hops, as an
  actor's.

With `serve --app`, a component on the command line is refused: the front
comes with the app's deploy (`wasmkeep deploy --front PATH`), with its
classes, so that a rollback reaches it too, and its values come from the
same three layers as a class's (`--front-config`, the `_front` secrets,
`serve --front-env`; see [Deploying the front](cluster-deploying.md#deploying-the-front)).

## Events

Everything that reaches an actor is an **event**: an HTTP request, a
WebSocket open, message or close, an alarm, or a call from another actor.

- An actor handles **one event at a time, in arrival order**. Its code never
  runs concurrently with itself, so it needs no locks.
- Different actors run in parallel. Throughput comes from many actors, not
  one busy actor: split hot state (one actor per room, not one per app).
- Each actor has a queue of up to 1,024 waiting events. A request that
  finds it full is answered `429 Too Many Requests`. A request received
  whole (no body, or one that arrived in the first read) whose client
  closes its connection while it waits is not run, nor
  an actor's call whose caller timed out meanwhile (nobody would get the
  answer, and nothing it would write was acknowledged); one that has
  started runs to its end.
- A node that cannot take an actor for now (the bucket does not answer, or
  the actor already ran a newer deploy than this node has, which it is
  fetching) answers `503 Service Unavailable` with `Retry-After: 1`: retry.
  A fault a retry will not fix (an unreadable ownership record, a history
  that cannot be restored) is a `500`.
- An address without a mailbox needs resident capacity, including a new,
  hibernated or failed-over actor. At capacity, admission waits up to 250 ms
  for an idle actor to hibernate and close its resources. If none becomes
  free, HTTP and local `actors.call` receive `503 Service Unavailable` with
  `Retry-After: 1` before their event runs. A request for an actor another
  node owns is relayed without reserving a local slot when this node knows
  the owner (learned in the last second, or read from the actor's ownership
  record); if the record cannot be read in time, the request goes through local
  admission like any other. Callers waiting for capacity get slots in the
  order they started waiting, with one exception: a WebSocket open,
  message or close callback waking an actor (which may wait much longer,
  below) gives way to requests, calls and alarms, but gets at least one
  freed slot in four while both wait. A due alarm waits for capacity like a
  request, then retries with backoff and jitter. Each request that waits
  evicts at most one idle actor, however often it is woken.
- A WebSocket message waking an evicted actor waits for capacity up to the
  configured event wall limit. Sustained exhaustion closes it with 1013.
  Close callbacks remain pending through capacity or queue pressure; pending
  cleanup continues to count against socket limits until delivered or the
  service shuts down.
- An event may use **50 ms of CPU** (`--cpu-budget-ms`) and **30 s of wall
  time**, including time waiting on storage, calls and outbound HTTP. Time
  in host calls and time the OS spends on other threads do not count
  against the CPU budget. An event over either limit is stopped, and the
  SQL statement it is running with it, but for what the next point says.
- SQL has its own CPU budget: **2 s per event** for all of the event's
  statements together (`--sql-cpu-budget-ms`). Past it, the running
  statement stops with `quota-exceeded` and later ones are refused until
  the event ends. A statement is stopped wherever it is, in a sort or
  in the computation of one row too, but for a step on very large values,
  which ends first ([security](security.md)).
- An event that traps or is stopped **fails**: a request gets a `500`, a
  transaction it left open is rolled back, and the actor's instance is
  discarded (the next event gets a fresh one, with the same database).

## Life cycle

```text
first event ─▶ on-init ─▶ resident ──idle 30 s──▶ hibernated
                  ▲          │  ▲                      │
          new version        │  └──── next event ◀─────┘
          deployed           ▼
                        delete-self ─▶ gone (the next event starts afresh)
```

- **`on-init`** runs before the first event an instance handles with a given
  component version: once for a new actor, and again after each deploy. Use
  it to create and migrate tables (`CREATE TABLE IF NOT EXISTS`, then
  `ALTER TABLE` guarded by a version you keep in a table). If it fails, the
  event fails and `on-init` is tried again with the next event.
- **Resident**: the instance stays in memory between events, so in-memory
  variables survive from one event to the next. Treat them as a cache: they
  are lost on hibernation, a crash, a deploy or a move to another node.
- **Hibernation**: after `--idle-timeout-secs` (30 s) without events, the
  instance is dropped. Its database, its pending alarm and its WebSockets
  stay. The next event wakes it in about a millisecond.
- **`delete-self`** removes the actor once the current event ends: its
  database and alarm are gone, and the next event to the address starts a
  new actor. In a cluster it is replicated like a plain `exec`, so it can
  be lost with its node. **`delete-self-durable`** deletes the actor at
  once and returns only when the delete is durable (in the bucket, or
  fsynced on one node): use it before telling someone "deleted". Later
  storage calls in that event are refused.
- **An operator** can delete an actor too, with `wasmkeep actor delete`
  ([cluster](cluster-operations.md#deleting-one-actor)): the same delete, run by the
  node that holds it or by any node if nobody does.
- **Idle expiry**: a class may say how long its actors may stay idle
  (`expire-after-idle = "7d"` in `wasmkeep.toml`, or `deploy
  --expire-after-idle`): in a cluster, an actor that ran no event for that
  long, with no pending alarm and no open WebSocket, is deleted the same
  way, for sessions, carts and temporary rooms
  ([cluster](cluster-operations.md#idle-expiry)). An event arriving as it expires
  either keeps it (the expiry loses) or finds a new, empty actor. Only
  events count: a [file](files.md) downloaded through a link runs no
  code and keeps no actor alive, and the actor's files go with it.
- **A whole app** is deleted with `wasmkeep app delete`: its nodes stop
  serving it, then every actor, version and secret of it goes from the
  bucket ([cluster](cluster-operations.md#deleting-an-app)).

## Storage

Each actor owns one SQLite database. Nothing else can read or write it.

- `exec` runs a statement and returns the rows changed; `query` returns
  rows. One statement per call, with `?` parameters.
- Outside a transaction each statement commits on its own. `BEGIN` ...
  `COMMIT` across several calls is allowed **within one event**; a
  transaction still open when the event ends is rolled back.
- `exec` returns once the write is committed locally. **`exec-durable`**
  returns only once it is durable: replicated to the bucket in a cluster,
  fsynced on a single node. Use it when you are about to tell someone "done"
  (a payment, an order). It costs about a millisecond more locally, and a
  bucket round trip in a cluster.
- Inside a transaction, `exec-durable` takes only the `COMMIT` (or `END`):
  run the transaction's statements with `exec`, then
  `exec-durable("COMMIT")` makes the whole transaction durable. Any other
  statement there is refused with `not-allowed` before it runs, since
  nothing in a transaction is durable before its commit.
- **`flush`** runs no statement: it returns once every write the actor
  committed before the call is durable, plain `exec` included. Use it
  after several plain writes, before saying "done": one bucket round trip
  for all of them (none when nothing is pending), or one fsync on a single
  node. It is refused with `not-allowed` inside a transaction, and an
  `internal` means those writes are not known to be durable: fail the
  request.
- **A class's mode of writes.** By default (`strict`) an event's plain
  writes are uploaded before the actor's next event starts. A class
  deployed with `writes = "batched"` (or `deploy --writes CLASS=batched`)
  uploads them behind its events instead, several events to a segment,
  so a busy actor runs at its own speed rather than its bucket's round
  trip ([ADR 0034](adr/0034-batched-plain-writes.md)). It loses more when
  its node dies: the segment in flight and the commits not yet uploaded (about two
  upload round trips plus one event with a healthy bucket, up to
  `--max-unsent-age` plus two events after a stall), never a durable write
  ([measured](failover-and-scaling.md#what-callers-get-meanwhile)); later events may have read and answered from them.
  `exec-durable` and `flush` keep their guarantee and cost up to one more
  round trip; their `internal` starting `not durable: still uploading`
  means the wait ran out at the event's wall less one second while the
  upload went on, the writes kept here. A third mode, `peer-held`,
  acknowledges a durable write once a second node holds it
  ([what saved means](what-saved-means.md#opt-in-to-writes-held-by-a-peer)).
- A database is capped at 1 GB by default; past that, writes fail with
  `quota-exceeded` and reads still work.
- Values (text and blobs) are capped at 16 MiB. Each `query` also has a
  16 MiB result budget: text/blob payload bytes (after text's UTF-8
  replacement), column names once per result, and conservative overhead
  for the result, rows, cells, allocations and vector spare capacity.
  Empty values still cost space. This bounds retained result memory; it
  is not an exact allocator/RSS measurement or a limit on SQLite's working
  memory. Past the budget, `quota-exceeded`. Page through big results.
- A write that returns rows (`INSERT ... RETURNING`) runs with `query`.
  `exec` of one that returns a row answers an error, and so does `query`
  if its rows pass the result budget: it then writes nothing, its triggers'
  writes included. Inside your transaction, that statement alone is undone
  and the transaction stays open; SQL's `changes()` and
  `last_insert_rowid()` may still tell of the undone rows. If the node is
  too short of memory to undo it alone, the whole transaction is rolled back,
  and nothing more runs in that event.
- One `exec`, `exec-durable` or `query` call carries at most 32 MiB: its
  SQL, 32 bytes per parameter, and each text or blob parameter's bytes.
  Past that it is refused with `quota-exceeded` before it runs (two
  15 MiB blobs fit in one statement, three 11 MiB ones do not, nor do two
  values at the full 16 MiB cap).
- Any one call from a guest to the host carries at most 36 MiB of strings
  and lists (`env.get`'s name, an `actors.call` request, a statement and
  its parameters...), counted as Wasmtime copies them. Past that the call
  traps and the event fails. The host's own limits sit under it: a 16 MiB
  body, a 32 MiB storage call.
- A statement runs at most as long as the event may (30 s by default);
  past that it is stopped with `quota-exceeded`.
- One event may write about 256 MB (counting every rewrite of a page);
  past that, writes fail with `quota-exceeded` until the event ends. Split
  bulk work across events, for example with an alarm.
- Sandboxed: no `ATTACH`, no extensions, no pragmas that change state or
  touch files, no `TEMP` tables, views or triggers (they would escape the
  size cap). Virtual tables: full-text search (`fts3`, `fts4`, `fts5`) and
  `rtree` only.

## Alarms

Each actor has **one** pending alarm: `set-alarm(at)` replaces it. When it is
due, `on-alarm` runs as an event.

- Alarms survive hibernation, restarts and moves between nodes. In a
  cluster, if an actor's node dies, another node fires its alarm a lease
  period plus grace after it was due, plus up to 10 s, plus restoring the
  actor (with the defaults, 24 s late at the median and 36 s at worst
  with nodes next to their bucket, over twelve hours,
  [measured](benchmarks.md#three-nodes-against-a-real-bucket) on
  [one lease per node](adr/0020-one-lease-per-node.md);
  [ADR 0009](adr/0009-alarms-in-a-cluster.md)). An alarm is as
  durable as the rest of the event that set it.
- They fire **at least once**. A failed or trapped `on-alarm` is retried
  after 1 s, doubling up to 5 minutes, so make handlers idempotent (record
  what you did in the database, in the same event). While it is being
  retried, `get-alarm` returns the next attempt's time. If the actor cannot
  start (`on-init` fails), its alarm is tried again with the same pauses, and
  within a second or so of the next deploy or change of a secret.
- Inside `on-alarm` the delivered alarm is consumed: `get-alarm` returns
  none until the handler sets or clears the alarm, then what it set. What
  it sets stands, even the delivered time again (it runs again at once);
  an alarm it leaves alone is cleared once it succeeds.
- For several timers, keep them in a table and set the alarm to the
  earliest; reschedule from `on-alarm`.

## Calls between actors

`actors.call("class/name", request)` sends an HTTP-shaped request to another
actor of the same tenant and waits for the answer.

- The caller's event stays open meanwhile: other events to the caller wait.
- A call gives up with `timeout` while 5 s of the caller's event wall
  remain (a fifth of a wall under 25 s), so the caller can still answer
  with what it got.
- The callee sees `x-wasmkeep-caller: tenant/class/name` (the name
  percent-encoded: `room 1` arrives as `room%201`), which outside
  clients cannot forge, so it can trust who is calling. Every SDK reads it
  with [one call](reference/api.md#who-called), `caller`: the app's front,
  an actor by its address, or outside. A request
  without it comes from an outside client and should get only what any
  client may do. In a cluster that includes calls from a node still
  talking plain HTTP to one that refuses it (a rollout done in the wrong
  order, see [cluster](cluster.md)): treat them like any client's.
- Two more headers name the incarnation of the caller and of the callee,
  which changes when an actor is restored or deleted
  ([below](#incarnations)).
- A call that would come back to an actor already waiting in the chain (A
  calls B calls A) is refused with `reentrant` instead of deadlocking.
- **Several at once**: `calls.call-many([(address, request), ...])` (Rust
  `calls::call_many`, TypeScript `actors.callMany`, and in the other SDKs) starts up to 16 calls
  together and returns one result per call, in input order, once all have
  answered or the batch's one deadline passed (an actor's call deadline, a
  front's call deadline): a front gathering four actors pays about one
  round trip, not four. Each entry is a call in every other respect: its
  caller value, its chain (an entry naming the caller is `reentrant`), its
  own error, and, from a front, its count against the per-actor bound and
  against the node's bound: the node's fronts have at most as many calls
  waiting as they have slots (`front busy: too many front calls waiting
  on this node`).
  The requests of a batch together, and its responses together, are capped
  at 16 MB. A batch's callees are not in each other's chain: two of them
  calling each other wait on each other until the deadline, so do not
  let them ([ADR 0025](adr/0025-calling-several-actors-at-once.md)).
- Request bodies are capped at 16 MB (413 when declared larger; a failed
  read past it otherwise). Calls between actors cap both ways. A handler
  may answer without reading the body: the server reads and discards what
  is left (up to the cap, for at most 30 s), so the client can finish
  sending it and read the answer. The exception is a client that sent
  `Expect: 100-continue` straight to the actor's node, when the handler
  read nothing of the body: the answer comes without the 100, and the
  connection closes after it. A client that waited for the 100 has sent
  nothing and loses nothing. One that sends the body anyway, without
  waiting, is not read out: its upload is cut off (a broken pipe or a
  reset), which can cost it the answer, unless the body was small enough
  to have arrived whole already. Through another node there is no such
  case: the node that forwards the request sends the 100 itself, and the
  body is read and discarded like any other.

### Incarnations

Since 0.18, a call from an actor carries two more headers, which tell
whether either actor was restored or deleted since they last spoke:

| Header | Value |
| --- | --- |
| `x-wasmkeep-caller-incarnation` | the calling actor's incarnation |
| `x-wasmkeep-incarnation` | the called actor's own |

From 0.19 an actor also reads its own in its environment, **in every event**: a
request, a call, an alarm, a WebSocket event, `on-init`.

| Language | |
| --- | --- |
| Rust | `env::get("WASMKEEP_HOST_INCARNATION")` |
| TypeScript, Python | `env.get("WASMKEEP_HOST_INCARNATION")` |
| Go, C, Zig, MoonBit | the `env` interface's `get`, or the SDK's wrapper of it |

It is one value for the whole event. **Nothing** (`null`, `None`) means "not known": the
actor's first `on-init` is not recorded yet, it deleted itself in this event, the
code runs in the front, or the node is older than 0.19. An actor on such a node can have been restored, so do not
read "never restored" into it. To act on a restore, store the value in your
database with what it covers, and compare it at the start of an event: if it
differs, the rows are from before. Names that start with `WASMKEEP_HOST_` are
the host's: `deploy --config`, `--env`, `dev` and `secrets set` refuse them.

An incarnation is `<scope>.<n>`: 16 lowercase hex digits, a dot, and a
decimal number without leading zeros, such as `3f9a1c0e5b7d2a44.2`. `n`
grows by one with each `wasmkeep actor restore` of the actor. `scope`
changes when the actor is deleted and used again, and when the whole app is
restored or recreated. A failover, a move, a restart, an upgrade or a
deploy changes neither. (Two more things change the scope, once: the first
restore of an actor created before 0.18, and the first event on 0.18 of an
actor an older node restored.) Compare `n` only between two values of the same
scope; two scopes have no order. After a restore of the whole app, each actor that
it put back starts a new scope at `.1`, once, before its first event (from 0.20,
where both `wasmkeep backup restore` and the node are of 0.20). **`.0` does not
prove that the actor was never restored:** before 0.20 a restored app left it at
`.0`, and a node of 0.18 could give `.0` to a restored actor. A restore always changes the
value, so compare it with the one you stored.

**A rewind that the host did not make is not seen.** Objects of the bucket put back
by hand or by the bucket's own versioning, a bucket copied object by object, a
data directory copied or put back: the actor reads the value it had, and two
copies of one app read the same. Use `actor restore` and `backup restore`.

After an `actor restore`, the actor runs again only once no call that it sent
before can still start somewhere
([about 31 s](actor-data-access.md#while-a-restored-actor-waits)).

The host sets both, and removes them from what a guest or a client sends.
Either can be missing: on a call from outside or from the front, while a
node older than 0.18 runs one of the two actors, on a call made during the
caller's first `on-init`, and after `delete-self-durable` in the same event.
Missing means not known; treat the call as you did before
([ADR 0049](adr/0049-sharding-on-the-directory.md#amendment-of-2026-12-22-the-host-says-which-incarnation-calls)).

## WebSockets

A client upgrades a `GET` on the actor's path. The **host** owns the socket,
not the instance, so connections stay open while the actor hibernates; the
next message wakes it.

- `on-websocket-open` may refuse a connection (it is closed with code 1008
  and the guest's reason; a socket the front handed over gets a 403
  instead, see "The front"). Until it accepts, the socket is invisible to the
  actor's other events: no broadcast reaches a socket it may refuse. It
  runs before the client sees the upgrade's 101, so once a client is
  connected, every later event of the actor (a broadcast, say) sees its
  socket.
- `send` queues a message; a client that does not keep up gets
  `backpressure` (at 256 messages or 4 MiB queued) and that message is
  dropped for it.
- `connections` lists the actor's sockets, so broadcasting is a loop.
- Limits: messages from clients up to 1 MiB (larger closes the socket with
  1009); 1,000 sockets per actor and 50,000 per node (more get 503); a
  client silent for 25 s is pinged, and closed if it does not answer within
  30 s.
- In a cluster, a client may connect to any node: the socket is relayed to
  the actor's node. If the actor moves, its sockets close with code 1012 and
  clients reconnect.
- Bytes queued toward slow clients are also bounded per app and per node
  (`--max-queued-bytes-per-node`, 1 GiB): past those, `send` reports
  `backpressure` too ([queued bytes](reference/socket-limits.md#queued-bytes)).

### Channels: several actors over one socket

A client that follows five rooms and an inbox need not open six sockets
([ADR 0050](adr/0050-channels-several-actors-over-one-websocket.md)). It
offers the `wasmkeep.channels.v1` subprotocol on a path of the app; if the
app's front accepts, that one socket carries many **channels**, each a
subscription to one actor at one path. To the actor a channel is a socket
like any other: the same events, the same `send`, `close` and
`connections`, and it cannot tell the difference. Nothing is on by
default: a front must accept channel sockets, and the browser client
(`@wasmkeep/sdk/channels-client`) speaks the protocol.

- **Each channel is decided by the front, and by nothing else.**
  Accepting the socket authorises no actor; it says which paths the
  socket's channels may name (`x-wasmkeep-channels-path`, one to eight,
  exact or a prefix ending in `/*`) and which of the handshake's headers
  the front wants to see again at each channel (`x-wasmkeep-channels-keep`,
  none by default). A channel's path under `/actor/`, or outside that list
  (dot segments and escapes resolved), is refused before any front runs.
  Otherwise the front gets a `GET` of the path with the handshake's
  `Host` and `Origin` and the kept headers only, and opens the channel by
  handing it off. A kept cookie ages: check the session at each channel,
  and check `Origin` at the handshake.
- **A proxy's rules on WebSocket paths do not see a channel's path**: it
  only sees the handshake. Leave a path a proxy closes out of the list,
  or check it in the front.
- **Each channel slows and closes alone.** Each has windows of its own in
  both directions (bytes and messages): a client that stops taking one
  channel stops that channel only, its actor gets `backpressure`, and
  after 60 s with messages waiting and no credit the channel is closed
  (1008, `stalled`). A close never waits for credit. An actor that closes
  a channel (`websockets.close`, say to revoke a user's grant), a move or
  a drain (1012) ends that channel and no other.
- **Limits**: 32 channels per socket (`--max-channels-per-socket`, at most
  256; 0 turns channels off on the node), 4 channel opens in flight per
  socket, one channel per actor on a socket (a second gets `409`), each
  channel one socket session of the node and of the app (the channel
  socket one more), and 16 MiB queued toward the client per socket
  (`--max-channel-bytes-per-socket`), with a reserved share for each
  channel. A channel's open is charged to the app's rate limits as a
  `GET` of its path.
- **In a cluster**, a channel to an actor on another node is the relayed
  hand-off that exists: one connection between the two nodes per such
  channel. The channel socket stays on the node the client reached; when
  that node drains or the front is redeployed, it tells the client
  `going` and closes the socket 30 s later (1012), and the client moves
  its channels to a new socket.
- **Older nodes** do not select the protocol: the client then opens one
  plain socket per actor (`plain(path)`) and does not try channels again
  for five minutes.

## Clusters

Several nodes can share one S3-compatible bucket. Each actor then runs on
exactly one node at a time, recorded in the bucket and kept by that node's
own lease; requests that reach another node are forwarded, and each actor's
writes are replicated to the bucket after every event. A node that stops
cleanly hands its actors over at once; if a node dies, they are free 15 to
about 16 s after its last heartbeat and are then restored on another node, with
no acknowledged durable write lost. See
[Running a cluster](cluster.md) for how it works,
[When a node dies, and how it scales](failover-and-scaling.md) for what
callers see meanwhile and what adding nodes does, and
[Deploying](deploy/three-nodes.md) for a setup.

## Configuration and secrets

An API key, a webhook URL or a feature flag reaches actors through the `env`
interface, never through the component: the same build runs in staging and
production. The operator writes one file per class, `NAME=value` per line:

```bash
# /etc/wasmkeep/hub.env, readable only by the server's user (chmod 600)
ADMIN_TOKEN=change-me
WEBHOOK_URL="https://hooks.slack.com/services/..."
```

and serves the class with it: `wasmkeep serve --actor hub=hub.wasm --env
hub=/etc/wasmkeep/hub.env` (also `wasmkeep dev`). Actors read it with
`env::get("ADMIN_TOKEN")` (Rust), `env.get(...)` (TypeScript and Python),
`wk_env(...)` (C), `wk.env(...)` (Zig) or `wasmkeep.Env(...)` (Go), and get nothing for a name that is
not set.

- **Per class.** A class sees only its own files; every actor of the class
  sees the same values. `--env` for a class that is not served is an error
  (a typo would otherwise leave a class without its token).
- **On the node.** `--env` values are read once at start (restart to
  change them), are never written to the data directory or the bucket, and
  never appear in logs: a malformed line is reported by file and line
  number only. A file other users can open is refused, a secret mounted in
  a container with its default mode included
  ([how to mount one](deploy/where-to-run.md#secret-files-in-a-container)).
  In a cluster, give every node the same files, or keep secrets in
  the bucket instead (below).
- **Plain configuration can travel with a deploy.** For an app deployed
  with `wasmkeep deploy`, values that are not secret (URLs, flags) can go
  with the version instead: `wasmkeep deploy --config hub=hub-config.env`.
  They are stored in the bucket in the clear, reach every node with the
  code, and change without a restart (the next event runs in a new
  instance; `on-init` does not rerun) ([Running a cluster](cluster-deploying.md#access-rules-and-configuration)).
- **Secrets can live in the bucket, sealed.** `wasmkeep secrets set --app
  TENANT/APP --key FILE --class CLASS NAME` (the value from stdin) seals a
  secret with a key the nodes hold (`wasmkeep serve --secrets-key FILE`).
  It reaches every node within a few seconds, with no deploy or restart,
  and a rollback of code never brings an old secret back. A bucket reader
  sees neither names nor values ([Secrets in the bucket](cluster-deploying.md#secrets-in-the-bucket),
  [ADR 0016](adr/0016-secrets-in-the-bucket.md)).
- **Which value wins**, by name: the deployed configuration, then the
  app's secrets, then the node's `--env` (logged, never the value).
- **Required values.** `wasmkeep deploy --requires CLASS=NAME,...` makes a
  class refuse its events (503) while one of those names is not set,
  rather than run without it.
- **The format** is what systemd's `EnvironmentFile=` reads: `#` comments,
  an optional `export `, one pair of quotes around the value removed,
  nothing inside interpreted (no escapes, no `$VAR`), a name set twice keeps
  the later value. Names are letters, digits and `_`; values cannot hold
  control characters other than tab.

The WASI environment (`std::env::var`, `process.env`) stays empty.

## What an actor cannot do

Read files, open sockets, see the node's environment variables, or reach another
tenant's actors. Many toolchains import `wasi:filesystem` and
`wasi:sockets` whether or not the code uses them, so components that do
still load, but those interfaces reach nothing: no directory is opened to
the guest, and every socket and name lookup is refused (tested from inside
a guest). The only ways out are outbound HTTP and the
[connections](connections.md) the app declares to its databases and brokers.

Outbound HTTP reaches **public addresses only**. Loopback, private networks
(`10/8`, `172.16/12`, `192.168/16`), IPv6 outside global unicast,
link-local (including cloud metadata at `169.254.169.254`), shared and
reserved ranges are refused, also when a host name resolves to them: the
host resolves the name, checks the address and connects to that address.
The node's own addresses are refused too, public ones included, since what
a machine sends to itself passes no firewall in front of it
([which ones](security.md)). So a guest that calls its app's public URL
reaches it through a proxy or a CDN elsewhere, but not when the name
resolves to the node's machine; to call another actor, use `actors.call`.
A refused address fails with `destination-ip-prohibited`; a name that
resolves only to refused addresses fails like a name that does not resolve
(so refusals cannot map internal names). An operator who wants actors to
reach an internal API allows its range explicitly:
`wasmkeep serve --allow-outbound 10.1.0.0/16` (repeatable). The node logs
the first refusal of each of its own addresses, for each app, with the
value that allows it.

The ports browsers and Cloudflare Workers block are refused as well,
whatever the address: the
[Fetch standard's list](https://fetch.spec.whatwg.org/#port-blocking) of
ports that belong to other protocols, such as mail (25, 465, 587), FTP
(21), SSH (22) and IRC (6667). A crafted HTTP request can drive some of
those servers, as in sending mail through an SMTP relay. Such a request
fails with `HTTP-request-denied`, before any connection.
`wasmkeep serve --allow-outbound-port 587` opens one (repeatable).

HTTPS certificates are checked against the host name in the URL and the
public certificate authorities (Mozilla's list, built in). An internal API
behind a private CA is trusted with `--outbound-ca ca.pem` (repeatable),
for every actor on the node.

Each actor may have 16 outbound requests open at once (256 per node), and
each step (connect, first byte, between bytes) waits at most 60 s (30 s
unless the guest asks otherwise). Name lookups are bounded too: 4 in
flight per actor, 32 per node. A process serving several apps
(`serve --node-file`) shares the node's budgets between them, each app
holding at most half of each. A handler waits for each request it
sends; to have several open at once, it sends them as one batch with its
SDK's helper ([per language](languages.md#several-outbound-requests-at-once)).
A request lasts no longer than the event that sent it: when the event
ends, a request still open (a response or body the guest kept in a
global and did not finish reading) is cut. Its slot comes back at once,
so the next event can send, and its connection closes. A kept body
reads nothing more past one chunk: reading it in a later event fails,
even when the server had sent it all, once the chunk its stream had
already fetched in the event (by a read, or by waiting for the stream
to be ready) is used up. That chunk can still be read.

## Socket capacity

Socket admission has configurable actor and process ceilings. A process
counts local and relayed sessions, including upgrades still opening and
sockets still closing. The actor ceiling applies on the actor's owner;
a local front hand-off consumes one process session. Descriptor budgeting
can lower the requested ceilings. See [socket admission options](reference/socket-limits.md)
for defaults, refusal behavior and tuning.
