# Designing for hot actors

A hot actor receives work faster than it can finish it. Adding nodes
helps independent actors run in parallel; it does not make the same
actor run events concurrently. Start by deciding which state must share
an order, then split everything else.

## Identify the limit

These are runtime limits, not measured throughput targets:

| Resource | Today | Design consequence |
| --- | --- | --- |
| Waiting events per actor | 1,024; HTTP requests finding the queue full get `429` | Bound admission before the queue fills |
| Guest CPU per event | 50 ms by default | Keep computation and serialization small |
| Wall time per event | 30 s by default, including storage, calls and outbound HTTP | A slow dependency holds the actor's other events up |
| SQL CPU per event | 2 s by default, shared by all its statements | Index queries and bound batches; splitting one query into many does not reset the budget |
| Open WebSockets | 1,000 per actor; 50,000 per node | Split a larger logical room; upgrades past the caps get `503` |

Guest CPU excludes host calls, and on Linux and macOS the time the OS
gives other threads. A
CPU or wall limit stops the event. SQL exhaustion returns
`quota-exceeded` and refuses later statements in that event; a
transaction still open at event end is rolled back. Previously committed
changes are not automatically undone. The CPU settings are
`--cpu-budget-ms` and `--sql-cpu-budget-ms`; raising a budget allows
longer events, not parallel execution within an actor.

Socket caps are configurable with `--max-sockets-per-actor` and
`--max-sockets-per-node`. The
[room benchmark](benchmarks.md#one-big-room) documents the caps and the
upgrade refusals. A socket cap is not a tested capacity promise:
broadcast size, event rate and slow clients can become limiting sooner.

Watch tail latency, refusals, event duration, CPU, SQL errors and socket
backpressure together ([Monitoring](monitoring.md)). Low CPU with growing
latency can mean an actor is waiting for storage. The depth of an actor's
queue is not exported; `wasmkeep_mailbox_wait_seconds` shows how long events
wait in it. A WebSocket reader waits for its message's event
before reading the next frame, so WebSocket overload can appear as
latency and unacknowledged messages instead of HTTP `429`.

## Budget for the bucket round trip

One actor takes one turn at a time. In the default `strict` mode with a
bucket, a durable write waits for the bucket. A read of a warm actor can
use local data. It still waits for earlier events, including their uploads.
A read that runs first sees the old state. A read behind a list sees no
halfway state.

### Send a list in one request

If several changes are ready, send them to the same actor together.
Start a transaction. Apply them in order. Save each request ID with its
result. Finish with one durable commit. Only then send the results back
by ID. See the [Rust and TypeScript examples](what-saved-means.md#save-before-answering).

For new entries this normally takes one upload of the changes, called a
segment PUT. Separate durable writes each wait in turn. Snapshots and
other bucket work can add requests. Plain writes can answer early.
In strict mode the next event still waits for upload.
[The batched setting](what-saved-means.md#opt-in-to-batched-plain-writes)
lets later events run during a plain upload. A read can then see data
that a crash can lose. Durable calls still wait.

### When entries arrive one at a time

A shared client can send the first change right away. While it waits,
queue later changes for that actor. When the answer arrives, send the
adjacent changes together. Stop at the next read. Send that read before
any changes behind it. Bound the number of callers, the bytes and the
time they may wait. Reject excess work before the queue fills.

A queued reply means only that the client accepted the work. If the
client stops, unsent work can disappear. If a reply times out, the whole
transaction may already have landed. [Retry with the same IDs](what-saved-means.md#give-retries-an-identity).
Separate clients cannot share this queue. A caller that waits for each
answer before making its next change cannot fill a list alone.

### What the local ledger measured

On 0.25.0, ten writers shared a warm actor. Each write had one ID
or a ready list of ten. The shared queue took up to ten waiting IDs.
The local bucket added 200 ms per request. Half the work was reads.
Each writer read once per ID after its write.

| What the client sent | Confirmed IDs/s | PUTs per ID | Write p50 / p99 (ms) | Read p50 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Single entries | 4.84 | 1.117 | 1,216 / 2,056 | 1,013 / 2,032 |
| Ready lists | 48.08 | 0.112 | 1,218 / 2,053 | 1 / 1,630 |
| Waiting entries | 24.04 | 0.224 | 205 / 412 | 204 / 409 |

These are [medians of three runs](../bench/results/2026-12-28-a2bf5d02-dirty-hot-ledger/summary.csv).
PUTs include background work. The middle read with ready lists was
fast. The slowest reads still waited behind writes. The queue averaged
five IDs per request here. With one writer it averaged one.

No median rate reached ten times the single rate. Ready lists came
close with 200 ms added. With no added delay and half reads, they
reached 8.41 to 8.61 times the single rate. The queue never reached
five times the single rate in this test. See the
[full ranges and method](../bench/results/2026-12-28-a2bf5d02-dirty-hot-ledger/README.md).
Measure on your own bucket before sizing a service.

### When to split the actor

If reads still wait too long, or work keeps piling up with full lists,
split independent keys across actors. For example, use one ledger per
account if each account needs its own order. Keep changes together if
they need one order or one atomic commit. A transaction on one actor
cannot cover a second actor.

## Place a large room's pusher on another node

For a large room, keep the room actor and its pusher
(`pusher/<room name>`) on different nodes. Under heavy load, a room and
its pusher on one node delivered worse in our testing: that node's
segment uploads to the bucket developed a long tail, and the room's
events waited on uploads older than `--max-unsent-age` (the event-start
rule, [ADR 0034 section 3](adr/0034-batched-plain-writes.md#3-when-an-event-may-start-and-the-loss-bound)).
With the pusher on another node, on three 4-vCPU nodes and a real
bucket, 0.10.0 delivered 10 messages/s to 3,000, 4,500 and 6,000 clients
with p99 under 1 s and none missed or repeated, one run each
([measured](benchmarks.md#a-big-room-on-three-nodes-0100)). Treat a room as large when its node shows upload
tails near `--max-unsent-age`.

**It happens by default.** A node keeps the classes `room` and `pusher`
apart at wake-up, the broadcast SDKs' default class names. A wake-up of
`pusher/lobby`, which nobody holds, on the node that holds `room/lobby`
goes to another node, and the other way round. This applies to a
request, a call, an alarm or a drain
([ADR 0041, amendment](adr/0041-placement-at-wake-up.md#amendment-2026-11-22-keeping-a-room-and-its-pusher-apart)).
Nothing to configure, and `--no-placement` turns it off.

**With your own class names**, say which class to keep apart in
`wasmkeep.toml`, on either class of the pair:

```toml
[classes.feed]
component = "feed.wasm"

[classes.fan]
component = "fan.wasm"
apart-from = "feed"   # fan/<name> and feed/<name> wake on different nodes
```

The rule is the same one. A class is in one pair at most, and
`apart-from = false` on a class named `room` or `pusher` turns the
default off
([the project file](project-file.md#front-and-classes)).

With one node alive, or every other node draining, both wake where they
land: the rule never refuses a wake-up. It does not move a running
actor, and a busy pusher never hibernates, so in these cases the pair
stays together until moved:

- two wake-ups of the pair at the same moment on one node;
- a takeover after a node died;
- a cluster of two nodes after a rolling restart (while one restarts,
  the other holds both).

**Move the pusher as a fallback.** If `actor where` (below) shows them
together and the room is busy, move the pusher alone
([ADR 0017](adr/0017-moving-one-actor.md)):

```bash
wasmkeep actor move --app acme/chat pusher/lobby --to node-b --bucket s3://acme-wasmkeep/prod
```

The target must be a live node of the same app that is not draining
([Moving one actor](cluster-operations.md#moving-one-actor)). A move does not pin:
the pusher's next cold wake-up is placed again, by the rule above. A move
can also land elsewhere: when an event reaches a third node between the
owner's release and the target's take, that node acquires the actor, and
the move counts as done (ADR 0017, "another node claimed first").

**Check where each actor runs** with `wasmkeep actor where`, which only
reads ([Seeing where an actor runs](cluster-operations.md#seeing-where-an-actor-runs)):

```bash
wasmkeep actor where --app acme/chat room/lobby pusher/lobby --bucket s3://acme-wasmkeep/prod
```

The two `OWNER` columns should name different nodes, both live. `wasmkeep
cluster status` confirms the target is live and serving, and shows the
load beside it ([Checking a cluster](cluster-operations.md#checking-a-cluster)).

**What to watch** ([Monitoring](monitoring.md)), on the room's node and on
the pusher's node:

- `wasmkeep_segment_upload_seconds`: the time of each segment upload to
  the bucket, with `wasmkeep_bucket_request_seconds{operation="put"}` for
  every PUT the node sends.
- The start-rule waits: `wasmkeep_event_start_rule_wait_seconds` and
  `wasmkeep_batched_waits_total{reason="age"}`. Growth in either means the
  room's events are waiting at the boundary on uploads.
- `wasmkeep_node_lease_write_milliseconds`: how long the node's own
  heartbeat write takes. A rising tail there shows the node's bucket
  writes are slow, and can accompany slow segment uploads.

**A room's edges spread over the nodes, by default.** The pusher's calls
wake a room's edges (`edge/<room name>.e<k>`), and a call would wake each
one on the pusher's node. In a version with the classes `room`, `pusher`
and `edge`, each edge nobody holds wakes instead on the rendezvous choice
for its own name over the live nodes, the pusher's included, one hop at
most
([ADR 0040, section 14](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#14-edges-spread-over-the-nodes-amended-2026-11-22)).
On three nodes, a room's edges end on two or three of them; about a third
share the room's node. That choice is the edge's home. A drain releases
its node's edges, and each wakes on its home over the nodes left: the
pusher's next push sends it there, and a reconnecting client's socket has
the home take it first. When the drained node serves again, its edges
are moved back to it, a few at a time, their clients reconnecting once
more ([edges return home](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)).
With one node alive the edges wake where they are called; `--no-placement`
turns it all off, and `--no-rebalance` only the moves home. For a class with another name, write
`spread = true` in its `[classes.<name>]` table (`false` turns the
default off for a class named `edge`). List the edges with the same command:

```bash
wasmkeep actor where --app acme/chat edge/lobby.e1 edge/lobby.e2 edge/lobby.e3 --bucket s3://acme-wasmkeep/prod
```

`wasmkeep_placement_spread_total{outcome}` counts the wake-ups of an edge
`sent` to its node or woken `here`, and `wasmkeep_rebalance_misplaced`
the edges a node holds away from their home.

## Split independent state

Choose actor names around the smallest useful owner of state:

| A bottleneck | A possible split | What the application now owns |
| --- | --- | --- |
| One actor for every user's session | One actor per user or session | Routing and authorization for the name |
| One database actor for all customers | One database actor per customer, or a stable key partition | Cross-customer queries and migration between partitions |
| One queue for all jobs | Queues by work key or job category | Per-key ordering, distribution and deduplication |
| One room broadcasting to every client | Several delivery actors for one logical room | Membership, ordering, replay and partial delivery |

Preserve a single actor where atomic decisions need one database.
Splitting an order and its inventory, for example, requires an explicit
cross-actor protocol; there is no transaction across them. A global
coordinator touched by every request can become the next hot actor.

The [database pattern](database.md) remains a single writer per named
database. The [KV pattern](kv-and-queues.md#key-value) already hashes
keys to shard actors, but all callers must agree on the shard count;
changing it requires migrating the data. A
[store on a map](kv-and-queues.md#a-store-on-a-map-preview) (a preview)
lets an operator or the app split a busy range onto a new shard and merge
it back while the store serves. A Rust keeper can also split
and merge by size with `Admin::auto(policy)`, **off by default**. The
policy's limits and stop conditions are described in the
[map guide](kv-and-queues.md#a-store-on-a-map-preview). The map remains a
preview: hold it before a restore, then follow the
[check and repair procedure](deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).

More actors can spread over nodes. Ordinary resident actors can move to
lighter nodes when moves by load are enabled and their eligibility limits
are met; spread actors can return home when the rebalance runs. A room
with open sockets keeps its socket home through hibernation. A move or
drain can change its node, but cannot split its workload. See
[How it scales](failover-and-scaling.md#how-it-scales)
and [Moving one actor](cluster-operations.md#moving-one-actor).

## Batch application work today

Put several operations in a bounded request, handle them in a
transaction, and finish with a durable commit before acknowledging the
batch. That amortizes the upload across operations. Stop growing the
batch before its SQL, CPU, body or response limits become the next
failure; include per-operation keys so an unknown outcome can be
retried safely.

Existing SDK helpers do this for their patterns:

- A database client has `batch` for a transaction on its database
  actor, in every supported SDK
  ([names](reference/api.md#a-database-kept-by-one-actor)).
- A queue client uses `queue::Client::send_batch` or
  `queue.Client.sendBatch` to enqueue a batch in one write, all or none.

You can also collect messages in actor memory across events, then
commit and broadcast them together. Until committed durably they are
pending, not saved: a trap, hibernation, deploy or node loss can discard
the buffer. Bound its size, arrange a scheduled drain, and give clients
a final acknowledgement only after the durable commit. A preliminary
"accepted" response must leave clients able to retry messages for which
no saved acknowledgement arrives. Schedule the drain when the buffer
first becomes nonempty; resetting an alarm on every arrival also writes
state. Do not hold a SQL transaction open across events.

The [room trial](benchmarks.md#a-workstation-trial) demonstrates this
pattern, not host batching: its `batch-` room collects in memory,
commits with `exec-durable` after a **50 ms** window and broadcasts a
combined frame per socket. At **1,000 offered messages/s into 1,000
sockets**, the recorded cell has **36 ms p50** and **66 ms p99** to the
last recipient, rounded from the
[CSV](../bench/results/2026-11-15-699ebec-room-workstation.csv).
This was a **10 s** workstation trial at build `699ebec`, with moto on
loopback, node data on tmpfs and the load on the same machine. It is
not a real-bucket or fleet result. Combining socket frames also saves
fan-out work; batching SQL alone does not provide that saving.

## Add into an aggregation tree

A total that many callers add to (page views, likes, a quota's use) is one hot actor. An
**aggregation tree** (a preview) splits it: each add goes to one of a few **leaf** actors, which gathers
for two seconds and sends one sum up to the root, the **sum** actor. The total at the root is a few
seconds late. A total has a count and a sum, and a tree holds many of them under names (`total`,
`page:42`).

The classes run no code of yours: from 0.21 a release carries them, `tree.wasm` for the leaves and the
sums, and `directory.wasm` for the tree's map, which is the one of a
[map](kv-and-queues.md#the-map-without-a-rust-toolchain). Name them beside your own class, in whatever
language that is:

```toml
[classes.leaf]
component = "tree.wasm"
access = "internal"
writes = "batched"

[classes.sum]
component = "tree.wasm"
access = "internal"
writes = "batched"

[classes.directory]
component = "directory.wasm"
access = "internal"
```

The app adds and reads with its SDK's client, `aggregate` in Rust, TypeScript, Python, Go and Zig,
`wk_aggregate` in C:

```ts
const views = new aggregate.Client("views", { route: { leaves: 8 } });
views.setup(8);                                       // once, or to grow
views.add(visitor, [["total", 1n], ["page:42", 1n]]); // any key that spreads the callers
const [total] = views.read(["total"]);                // { count, sum }, or undefined
```

| Configuration of `leaf` and `sum` | |
| --- | --- |
| `FLUSH_EVERY_MS` | How long a node gathers before it sends up: 200 to 60000, 2000 if not set |
| `LEAF_CLASS`, `SUM_CLASS`, `DIRECTORY_CLASS` | The classes' names, if they are others than here. The client is told the same ones |

Give both classes the same values. One that is wrong is named in the answer of every request (`500`) and
in the log.

- **A plain `add` can be lost** with its leaf's node, about the last second of it. `add_durable` is
  answered once the leaf has it in the bucket.
- **An add that is sent twice counts twice.** The client never sends one again that may have run.
- Runnable: [in TypeScript](../examples/ts-page-views), [in Go](../examples/go-page-views). How it works:
  [ADR 0047](adr/0047-aggregation-trees-on-the-directory.md).

**From TypeScript's own classes.** `aggregate.define()` went in 0.22; one that is deployed runs on. Give the
leaf and the sum class `tree.wasm`, both in one deploy, and move `flushEveryMs` to `FLUSH_EVERY_MS`. The
totals stay, and a batch that is under way arrives once: tested with a leaf stopped before its batches
went out, and with one that had not heard that they arrived. The way back is a deploy of the old components.

## Refuse excess work in the front

Authenticate and choose the actor name in the app's front before
calling it. Apply a bounded admission policy per user, API key or room,
and answer excess demand with a retryable refusal and an appropriate
`Retry-After`. Clients should back off with jitter and a retry bound,
using the same operation key when an outcome is unknown.

The front gets a fresh instance for each request, so an in-memory token
bucket there cannot keep a quota across requests. For a shared quota,
call a limiter actor keyed by the quota's owner, then call the work
actor only if admitted. Avoid a single global limiter for all traffic;
it has the same serialization and storage costs as any actor. A limiter
decision and a call to another actor are not one transaction: define
what happens to the allowance if the work call fails.

Make protected classes `internal` so clients cannot bypass front
checks through `/actor/`. For WebSockets, front admission covers the
upgrade only; after hand-off, messages go directly to the actor. Bound
message rates there too. Per-node rate limits by path, for each client
address or header value, are declared in `wasmkeep.toml`
([limits](project-file.md#ingress-limits)). Keep flood protection at the proxy or
CDN.

## Use the reconnecting room for one ordered stream

Use the SDK broadcast room when one logical stream needs more sockets than
one actor can hold, with ordered delivery and reconnect recovery. The room
is still one sequencer; independent streams should use independent rooms.
From 0.21 a release carries its classes ready to deploy (in
`wasmkeep-components-<version>.tar.gz`), `big-room.wasm` and `directory.wasm`: the app writes the front, which decides who may join and publish.
The browser has a client, `@wasmkeep/sdk/room-client`. See the runnable
[TypeScript room](../examples/ts-big-room/README.md) and
[ADR 0040](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md).
An actor in any of the supported languages publishes into the room and reads its
history through its SDK's `room` (`wasmkeep_sdk::room`, `room` of `@wasmkeep/sdk`,
`wasmkeep.room`, `sdks/go/room`, `wk_room` and `wk.room`:
[the names](reference/api.md#the-clients)); the front that admits browsers is in any of the
supported languages.

Name the classes in the app's [`wasmkeep.toml`](project-file.md), all `access = "internal"`: `room`,
`pusher` (with `writes = "batched"`), `edge` and `relay` with `component = "big-room.wasm"`, and
`directory` with `directory.wasm`. The four of the room take one `config` file:

| Setting | |
| --- | --- |
| `CAPACITY` | Sockets an edge: 1 to 500, 500 if not set |
| `CONFIRM` | `true`: a message is broadcast only once it is durable. `false` if not set |
| `HYSTERESIS_MS` | How long an edge stays empty before the room does without it: 60000 if not set |
| `DIRECTORY` | The room's map, `{name}` for the room's name, which must be in it: `directory/bg:{name}` if not set. The front gives the same one to `join` |
| `EDGES` | A fixed list, `edge/a,edge/b` (`{name}` as above), instead of a room that grows |
| `ROOM_CLASS`, `PUSHER_CLASS`, `EDGE_CLASS`, `RELAY_CLASS` | The classes' names, if they are others |

A value that is wrong is named in the answer of every request (`500`) and in the log. Two rooms with
different settings need two sets of classes. `GET /stats` of the pusher tells the app's front how many
edges and relays there are, and the settings in force: look there after a deploy, since a name that
is spelt wrong is nobody's setting and is not reported.

The front
admits clients, looks up their edge through the directory and hands off the
socket. Publish over HTTP through the front; the socket accepts only
keepalive pings. The room numbers messages and keeps the history; the pusher
(`pusher/<room name>`) pulls from it, batches pushes, retries failed children
and scales the edges, so a round waiting on a slow edge never holds a
publish. The room asks the front to poke the pusher only when the pusher said
it went idle. Edges hold sockets; above 16 edges, one relay layer distributes
the pushes. Calls go one way: the room never calls the pusher, an edge never
calls anyone, and a relay only calls its edges. Calling back into an actor
waiting for you would stall the chain.

The defaults and ceilings are **protocol limits, not measured capacity**:

| Setting | Bound |
| --- | --- |
| Sockets per edge | 500 by default, no higher than the host's per-actor cap |
| Fan-out per pusher or relay | 16 children |
| One relay layer | 256 edges maximum; 128,000 sockets is only the arithmetic ceiling at 500 each |
| Room history | Last 2,000 messages or 8 MiB, whichever is less |
| Edge buffer | Last 512 messages or 1 MiB |
| Edge fan-out per event | 16 distinct cursor frames or 1 MiB of frame bytes; caught-up group first |
| Host send queue per socket | 256 frames or 4 MiB |

The example deliberately uses **150 sockets per edge** to demonstrate
splits sooner. An edge splits at 80% capacity; an edge left empty for a
minute merges into a neighbour holding at most 60% of capacity, and one
that still holds clients keeps them (so a room rarely shrinks from its
peak). A split closes the sockets whose range moved with **4801**. If a slow
client falls behind the edge buffer, it fetches history; if the edge cannot
even queue the behind notification, it closes that socket with **4802**.
A room's edges wake spread over the live nodes
([above](#place-a-large-rooms-pusher-on-another-node)); the relays wake
beside the pusher. Spreading moves only fan-out CPU: the room remains the
sequencer. After a node joins or comes back, the running edges whose home it
is move to it, a few at a time ([above](#place-a-large-rooms-pusher-on-another-node)).

The per-event bound limits frame construction; copying a large replay to
hundreds of sockets still consumes CPU in each host send. The 500-socket
50 ms gate covers a full retained buffer with caught-up sockets at 2 msg/s,
not simultaneous full-buffer replay to every socket.

Edges keep serialized items and share each frame across sockets at the same
cursor. Deferred groups retain their cursor and count as lagging; only an
`ok` send advances a cursor. Catch-up retries stay at 20 ms. When only stalled
sockets lag, unchanged answers double that interval up to 45 seconds. New
publishes and healthy catch-up work keep their normal cadence.

Delivery is **at least once, in order**, within the retained history window.
Each message has an epoch and number `(e, n)`; repeats are discarded by that
identity. A new epoch can reuse numbers lost with a batched room's node:
clients must invalidate the announced void range, not mistake the replacement
for a duplicate. The same holds for a room that was put back with `wasmkeep
actor restore`: its next epoch is taken from the clock (from 0.19.3), so open
pages drop what the room no longer has and get everything written since, with
no reload. Restore the room alone, and leave its pusher, edges, relays and
directory as they are ([if it is done already](#when-some-clients-cannot-join-or-hear-nothing)). With `confirm: false` (default), a broadcast can precede
upload; the loss bound is about the last one or two bucket round trips.
With `confirm: true`, the room flushes before pushing, so it never broadcasts
a number that is later lost, at the cost of waiting for upload. This is not
an acknowledgement that every client has received or stored the message.
Choose batched writes in the room's deployment configuration explicitly;
see [What saved means](what-saved-means.md#opt-in-to-batched-plain-writes).

Use `RoomClient` or implement all of the ADR's client rules:

- Retain `(e, n)`, discard repeats and handle void ranges through `onLost`.
- Hold live frames while fetching history pages after a gap, `behind`, or
  inconsistent `ready`/`pong`; an edge woken from hibernation by a header-only push sends open
  sockets a `ready` with `b`, a gap only when its position is past yours,
  and a `pong` with `n: null` is a keepalive. Handle `reset` by reloading
  application state
  when history or the last 64 epochs no longer cover the position.
- Reconnect through the front, with the last position and exponential full
  jitter (up to 30 seconds); handle 4801, 4802, 1012 and failed opens.
- Ping after 45 seconds without a frame; reconnect after another 10 seconds
  without a response. Honour HTTP 429/503 and `Retry-After`.
- Stop when access ended: after a close with 4403, and after a second `401` or `403` in a row from the history. A browser
  cannot see why a join was refused, so after two failed joins `RoomClient` asks the history: let the front
  judge the join and the history by the same rule. `onState` then says `signed-out` or `ended`, and `connect()`
  starts again from the last position.
- When a page is looked at again, or its network is back, ping at once and do not sit out the pause.
- Retry an uncertain HTTP publish with the same id while it remains in the
  history window. `RoomClient.send` does that: in order, one at a time, for a minute of tries, and never once
  the room may have forgotten the id. It then rejects with `unknown`: the message may be there.
  Authorization, presence and application state remain the
  application's responsibility.

The [reconnecting-room harness](benchmarks.md#reconnecting-room-harness)
records delivery and reconnect latency, recovery and topology on a deployed
cluster. Its small smoke check is correctness evidence only. The latest
real-bucket run, at 3,000 to 6,000 clients with stalled readers, is on
[0.10.0](benchmarks.md#a-big-room-on-three-nodes-0100). A big room that loses a
node, and 10,000 clients, are not measured. The older single-actor room trial above is a
separate workload, not evidence for this pattern's capacity.

### The front's half

A page needs three routes for each room: the join, the history and the publish. The SDK answers them, and you say who
may do what:

```ts
import { defineFront, room } from "@wasmkeep/sdk/front";
export default defineFront({ fetch(req) {
  const user = session(req);                              // yours
  const answer = room.serve(req, {
    path: "/rooms/",                                      // each room: join, history and publish
    who: name => !user ? 401 : name === "lobby" ? { name: user.id, write: true } : 403,
    message: (text, name) => JSON.stringify({ by: name, text }),
  });
  return answer ?? yours(req);
} });
```

```rust
let rooms = room::Rooms::at("/rooms/").message(|text, name, _| Some(line(name, text)));   // the author is yours
let Some((request, out)) = rooms.serve(request, out, |name, request| match session(request) {
    None => room::Access::SignIn,
    Some(user) if name == "lobby" => room::Access::Write(user),
    Some(_) => room::Access::Refuse,
}) else {
    return;
};
```

It is `room.serve` in Python, `room.Serve` in Go, `wk_rooms_serve` in C and `wk.room.serve` in Zig, with the same names
for what you give it. `who` answers there with `401`, `403` or `{"name": ..., "write": True}` in Python, and with a
struct of `status`, `name` and `write` in the other three.

- **Refuse a room that your app does not have.** A room is made by the first who gets in, so a front that lets every
  name in lets anybody fill your bucket with rooms.
- **The author comes from you,** in `message`, never from what the page wrote.
- **`who` answers the plain numbers 401 and 403, or a name.** An empty name, or anything else that the language lets you say, is a fault
  that is logged and answered 500, and the room is not asked. `who` is not `async`, as a front is not: `actors.call`
  answers at once.
- The name you give is the one that `disconnect` takes: `room.disconnect("lobby", "ann")`, in Rust
  `room::Rooms::disconnect`, [closes this client's connections](#take-a-clients-access-away).
- **Pages of other sites are refused,** as a browser sends your user's cookies with their requests too. `origins`
  (in Rust `origin`) allows one, and tells its browsers so (CORS). **A page of that site then acts as your user in
  every room that `who` allows:** list a site that you trust as your own, and never `null`, which any page can be.
  Your session cookie must then be `SameSite=None; Secure`, or that site's requests come without it. The front
  compares `Origin` with `Host`: if your proxy does not pass `Host` on, name your own site there as well. Where the
  proxy says `X-Forwarded-Proto: https`, a page over `http` is another site.
- **In a channel** ([`acceptChannels`](concepts.md#channels-several-actors-over-one-socket)) `who` sees no cookie
  unless the front kept it at the handshake, and then it is as old as the handshake: check that the session still
  stands, not only that it was signed.
- A publish is JSON and says so (`content-type: application/json`), which `RoomClient` does.

### The page's half

`@wasmkeep/sdk/browser` joins the room, comes back after a lost connection or a sleeping laptop, and fetches what was
missed. Take the first of these that does what you need. `/rooms/lobby` is where your front serves the room.

**Something changed, load it again.** Keep your data where it is, publish a word into the room after each change, and
let the pages load what they show:

```ts
import { live } from "@wasmkeep/sdk/browser";
const page = live("/rooms/lobby", async () => show(await load()));   // yours; page.close() ends it
```

- It loads at the start, after each change, and each time that the page comes back to the room. Changes that come close
  together are one load, and two loads never run at once.
- It stops when the user is signed out. After a new sign-in of the same user call `page.connect()`; for another one
  `page.close()`, and begin anew.
- Every open page hears of a change at the same moment, and loads within a random 250 ms. For a room with thousands of
  pages give more: `{ spread: 5000 }`.
- A load that throws is tried again after a pause that grows to 30 s.

**The messages themselves,** for a chat or a feed:

```ts
import { openRoom } from "@wasmkeep/sdk/browser";
const lobby = openRoom("/rooms/lobby");                  // shows the last 50, keeps 500
lobby.subscribe(() => draw(lobby.get().messages, lobby.get().state));
await lobby.send("hello");                               // waits while the room is away, arrives once
```

Write a message into the page as text, never as HTML: another user wrote it.

**In React** (18 or later) the same two are hooks, and close with their component:

```tsx
import { useLive, useRoom } from "@wasmkeep/sdk/react";
const { data, error, state, refresh, connect } = useLive("/rooms/lobby", load, { user });   // user: who is signed in
const lobby = useRoom("/rooms/lobby", { user });                     // messages, state, send, connect
```

- **Name the `user`.** When it changes, the room is closed and opened anew: nothing of the last user shows, and what
  still waited to be sent does not go out under the new name. Without React, call `close()` yourself when the user
  changes, and open a new one.
- `state` is `ready` when the page is up to date. At `signed-out` and `ended` the page has stopped: let the user sign in
  again, then call `connect()`.
- What waits to be sent is lost when the page is closed.

The [React guide](build/react.md) builds a page with `useLive`, and
[`examples/ts-big-room`](../examples/ts-big-room) one with `openRoom`. `RoomClient`, below both, has a callback for
each event.

### Take a client's access away

1. **First let your front refuse the client:** at the join, at the history and at the publish. Whoever is closed
   joins again, and an edge asks nobody.
2. Then call `disconnect` with the name that your front gave to `join`, from the front or an actor. Every SDK has it
   ([the names](reference/api.md#big-rooms)). A front that joins by the id of a session, or writes the edge's path
   itself, must give the same name here: another one is answered `closed: 0`, which is no error.

```rust
let done = room::Client::new("room/lobby").disconnect("ann")?;   // closed: 2, moved: 0
```

- `closed` counts the connections of this client. They end with 4403, and `RoomClient` stops with `ended`.
- `moved` counts connections whose client the edge no longer knew, because it had slept since they came. They end with
  4801, whoever they are: they join again within 2 s and miss nothing, and the front refuses the one that you mean.
  At a room that slept this can be a whole edge, up to 500.
- The counts are what the edges say of connections. They are not a number of people.
- **An error means: ask again.** An edge that was not reached is never counted as zero. An edge class from before
  0.22, or one made with the TypeScript SDK, cannot do it, and the error says so.

For 30 s the edge also refuses the client, for a join that your front had allowed just before. It keeps that in
memory: **an edge that moves, restarts or dies in those seconds forgets it, so where it matters, call `disconnect`
again after 30 s.** Somebody whom you let in again at once waits that long at most.

From outside there is no way to this call. Only the app's front and actors can make it, as they can publish. If a
button of your page leads to it ("sign out everywhere"), limit how often: each call can send a whole edge through
your front again.

### From TypeScript's own classes

`broadcast.define`, `definePusher`, `defineEdge` and `defineRelay` went in 0.22; those that are deployed run on, the
edges also under the released room, pusher and relays.

**Your classes must have been built with 0.20.1 or later.** If they were not, build them with 0.21, the last SDK that has
them, and deploy them first. Then give the four classes `big-room.wasm`,
all in one deploy, and move the options to its configuration (`capacity` is `CAPACITY`, `confirm` is
`CONFIRM`). **A room with a fixed list (`edges`) must name it in `EDGES`:** without it, the pusher starts a group
that grows, beside your edges. If your `directory` has no room name in it, give the map
a new name, in `DIRECTORY` and in the front's `join`: the pusher makes it anew with the edges that
it has. Clients stay
connected, the room keeps its history and its edges, and a split under way goes on where it was.

- **While nodes change over** (each asks for a new version every 3 s) both versions serve the room side by
  side. An actor that the new version has run is run by no node that has the old one still: that node
  answers `503`, and gets the new version at once. Nothing that was acknowledged is lost.
- **The way back:** deploy the old classes, then `wasmkeep actor delete pusher/<room name>`. TypeScript's pusher
  cannot read what the new one wrote: until you delete it, messages are saved, clients stay connected and can
  join, and nobody hears anything new. A new pusher goes by the directory. The room and the edges need
  nothing. If you go forward again instead, what was published meanwhile arrives at once with the next message.
  A quiet room, to which nobody publishes, goes on by itself within a minute.

### When some clients cannot join, or hear nothing

The pusher, the edges and the directory must agree on who serves whom. They may not after you
put one of them back or deleted it, and rarely after you restored a whole app: a backup copies
each actor at its own moment, and a room can add or remove an edge in between. Then some
clients are refused each time, or are connected and get nothing new, and the others notice
nothing. The messages are not lost: the room keeps them in its history, as always.

**From 0.20.1 a room mends this by itself,** once its classes are built with the SDK of that version
and deployed: within seconds after the pusher or the whole app was put back, within about a minute
and a half otherwise. A new server alone does not do it.

With an older SDK, set the group up anew, and leave the room as it is. **In this order,** also while
clients try to connect:

```bash
wasmkeep actor list acme/shop edge --bucket s3://live/prod    # the room's edges: lobby.e1, lobby.e3, ...
wasmkeep actor delete edge/lobby.e1 --app acme/shop --bucket s3://live/prod    # and each other one
wasmkeep actor delete directory/bg:lobby --accept-orphans --app acme/shop --bucket s3://live/prod
wasmkeep actor delete pusher/lobby --app acme/shop --bucket s3://live/prod
```

The next client that joins sets it up again, with one edge that splits as it fills. Clients that
were connected lose the connection, and `RoomClient` joins again by itself. With the pusher first
it does not work: it starts again from the old directory. `--accept-orphans` is needed because a
client that tries in between makes its edge again, empty.

**An idle limit** (`expire-after-idle`) does not apply to a room's directory, pusher and edges from
0.18.4 on. Before, it deleted them one by one, with the same result: set none there while an
older node runs.
