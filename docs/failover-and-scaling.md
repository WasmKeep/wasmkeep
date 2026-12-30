# When a node dies, and how it scales

What a cluster does when a node stops or dies, what callers see meanwhile,
and what adding nodes does and does not do. [Running a cluster](cluster.md)
has the mechanism and the commands; this page is the short answer to "what
happens to my application". It describes the code as it is today; what is
planned is on the [roadmap](../ROADMAP.md).

## One node per actor

An actor runs on one node at a time. Its state is one SQLite database with
one writer: the node that holds the actor applies its events one at a
time, and uploads what each event committed to the bucket. Two nodes
running the same actor would be two writers of one history, so a node
takes an actor only when the bucket says nobody else holds it
([how it works](cluster.md#how-it-works)).

A node holds an actor while the actor is in memory. When the actor
hibernates (30 s without an event, by default) the node gives it up, and
its next event starts it on whichever node that event reaches. A request
that reaches another node while the actor is held is forwarded to the
holder, once.

## A node that stops cleanly

On `SIGTERM` or Ctrl-C a node:

1. stops accepting connections, so a load balancer's check of
   `/_wasmkeep/ready` fails from then on;
2. lets requests under way finish, for up to 10 s. A connection whose request
   it had not begun to read is closed, and so is one whose request takes
   longer: neither gets an answer, and the second
   [may have run](what-saved-means.md);
3. closes its WebSockets with code 1012;
4. lets each actor finish its queued events, for up to 10 s, and gives
   each actor up, waiting up to 3 s for those releases to reach the
   bucket;
5. writes its own lease `released`, within about 8 s.

Each wait ends as soon as its work is done. These steps add up to about
31 s; that is their sum, not a bound on every stop. Two more waits can
add to it: releasing the records of rooms that hibernated with sockets
open (up to 3 s more), and, on a node holding writes for `peer-held`
classes, the witness drain (up to 10 s more). If a stop is killed before
it ends, the node is treated as a crash (safe, only slower): raise the
stop timeout (see [stop timeouts](deploy/three-nodes.md#operating-it)).
A clean stop logs `node lease released` as its last step; a stop that
was killed never does, and the service manager logs that it killed the
process. An actor is free as soon as it is
given up: its next request starts it on another node at once, after that
node has rebuilt the database from the bucket (unless its local copy is
already current). Clients whose socket closed with 1012 open it again and
reach the new holder.

In an app with the [recorded-head format](cluster-upgrades.md#the-recorded-head-ownership-format),
each release also records the position the node acknowledged,
and the next node does not start the actor until its bucket listing
shows that position: on a bucket whose listings lag, a request may get a
503 for a few seconds instead of an older state. A release that does not
land within the 3 s falls back to the crash path below.

To empty a node before stopping it, [drain it](cluster-operations.md#draining-a-node):
it hands its actors over while it still forwards requests, and each
actor's pending alarm moves to the new holder's timer.

## A node that dies

A node that is killed, loses power or is cut off from the bucket gives
nothing up. The actors it held in memory stay recorded as its own until
another node fences it: a peer that has seen its heartbeat unchanged for
6 s writes the fence once 15 s have passed since the dead node's last
heartbeat (the 10 s lease plus a 5 s grace period). The actors are then
free, **15 to about 16 s after the dead node's last heartbeat** with the
default timings. The second is there so that not all nodes ask the bucket
at once: up to 50 ms for each node of the cluster, a second at most. It takes
5 to 8 s longer if the bucket does not answer the peer that fences, or if that
peer had itself lost the bucket just before, and longer by as much as its clock
is behind. The wait is what keeps one writer per actor: a node that
is only slow, or cut off for a moment, must have stopped acting on its own
before anyone else starts
([ADR 0020](adr/0020-one-lease-per-node.md)).

Only actors that were in memory on the dead node wait. An actor that had
hibernated there was already given up, and its next request starts it on
whichever node it reaches. Two things of a hibernated actor still go with
the node: the WebSockets it held for the actor, and the actor's pending
alarm, which sat in that node's timer and now fires late
([below](#alarms)).

### What callers get meanwhile

For an actor the dead node held, until the fence:

| Caller | Gets |
| --- | --- |
| An HTTP request that reached the dead node | A broken connection, or none: the load balancer's check of `/_wasmkeep/ready` takes the node out |
| A `GET` or `HEAD` without a body, or a WebSocket upgrade, from outside, that reached another node | Once that node knows that the owner is gone (its heartbeat left its view, 10 s, or a connection to it could not be opened), it **keeps the request and answers it after the takeover**, for up to 25 s (`--failover-wait-secs`; 0 turns it off). Before that, the `503` of the next line. [All the cases](cluster.md#when-a-node-dies-what-a-caller-sees) |
| Any other HTTP request that reached another node | `503` with `Retry-After: 1`. While the dead node's heartbeat still counts as live (10 s) the request is forwarded and the body says `the actor's node did not answer; retry`: at once if the connection is refused, after up to 5 s if nothing answers the connection attempt. After that it is not forwarded: `the actor's node is not reachable; retry`, at once |
| `actors.call` from another actor | The error `failed`, with a text naming the node (`node b is not reachable`, or the connection error), or `timeout` when the caller's call deadline passes first (its event's wall less 5 s) |
| An open WebSocket | No close frame from a node that was killed or lost power. A socket to that node itself breaks at once if the process was killed, and otherwise ends only when the client's own keepalive or TCP notices. One relayed through a live node over mutual TLS is cut by that node at the latest when it stops trusting the dead one, about 10 s after its last heartbeat ([cluster](cluster.md)); the relay passes bytes on and writes no close frame of its own (read from the code, not tested). One relayed over plain HTTP (`--cluster-plaintext accept`) is not cut by the relaying node: it ends when the connection to the dead node breaks, or when the client's own keepalive notices |

One case is slower and is not a 503. A request forwarded on a connection
the dead node had already accepted, and then never answered, waits 30 s
and gets `504` with the body `the actor's node did not answer in time` and
no `Retry-After`. That is on purpose: the request was written to the node,
which may have run it, so the answer does not invite a retry that could
run a request that is not idempotent twice; it carries
`x-wasmkeep-outcome: unknown`, as does a `503` for a request written to
the node whose connection then broke (the body ends `the request may have
run`, with no `Retry-After`; see
[What "saved" means](what-saved-means.md)). A WebSocket upgrade forwarded
the same way gets `503` with `Retry-After: 1` instead: it carries no body,
and a client opens a socket again anyway.

The headers of a node's own `503` say whether the request ran:

- With `Retry-After`, it did not. Send it again after that many seconds: that
  is safe for a write too. A node also answers so for a moment when it cannot
  run the actor yet, for example right after it gave the actor up.
- With `x-wasmkeep-outcome: unknown`, it may have run on the dead node. Read
  the outcome first, or make the write idempotent.

A `503` that the actor itself or a proxy answers says neither
([What "saved" means](what-saved-means.md)). What the actor had committed with `exec-durable` and
acknowledged is in the bucket and survives. A plain `exec` whose upload
had not finished when the node died can be lost
([replication](cluster.md#replication)): the one event uploading in a
class with strict writes (the default); in a class with batched writes,
what a node's death can lose is the segment in flight plus the commits not yet captured: with a healthy bucket about two upload round trips plus one event (2r + e), and with a stalled bucket up to about `--max-unsent-age` (500 ms by default) plus two events after the stall began. Durable writes (`exec-durable`, `flush`) are never lost ([ADR 0034](adr/0034-batched-plain-writes.md), section 3). Measured on three OVH VPS, 2 h and 39 kills per mode ([strict](../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-strict-57b76c2.csv) and [batched](../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv)): durable writes lost 0 in both; plain writes lost 2 of 208,101 acknowledged in strict and 785 of 1,237,008 in batched (about 20 per kill, at about 172 plain writes a second across the cluster); durable write p50 and p99 78.8 ms and 999 ms in strict, 76.8 ms and 920 ms in batched; failover p99 22.5 s and 21.9 s; no alarm missed. These are aggregate counts over all actors and kills: evidence, not a proof of the per-actor bound.

After the fence, the first request for the actor makes the node it
reaches take it: that node rebuilds the database from the bucket, then
runs the request. Clients that retry on `503`, with a bound, get through
without doing anything else.

Requests with a body and calls between actors are refused during the window,
never kept: a write is not run late for a caller that gave up.

### Alarms

Pending alarms are listed in the bucket, and every node reads the overdue
part of that list every 10 s while entries are due, when the next one
becomes due otherwise (at most a minute apart), and at once when a node
joins or leaves. An alarm whose node died is fired by another
node once it is overdue by a lease period plus grace: with the defaults,
24 s late at the median and 36 s at worst with nodes next to their bucket
([measured](benchmarks.md#three-nodes-against-a-real-bucket),
[ADR 0009](adr/0009-alarms-in-a-cluster.md)). Alarms fire at least once,
so a handler that had started on the dead node may run again.

### What is not interrupted

- **Actors on the other nodes.** They keep their holder, their sockets and
  their alarms. Nothing is moved or restarted because a peer died.
- **Requests for hibernated actors**, wherever they last ran. Their
  sockets and alarms on the dead node are another matter (above).
- **Stateless components.** Every node runs its own copy and needs no
  other node to answer ([below](#stateless-components)).
- **The cluster itself.** There is no leader and no quorum: the remaining
  nodes keep working with the bucket, down to one node.

## How it scales

Throughput comes from many actors, not from one busy actor. Each actor
handles one event at a time; different actors run in parallel, on every
node.

- **Where an actor runs.** The node that receives the first request for an
  actor nobody holds takes it, unless that node is clearly fuller than
  another node of the app: then it sends that one wake-up there, which
  takes it (placement at wake-up, [below](#placement-at-wake-up)). A load
  balancer that
  [hashes the actor's path](deploy/front-door.md#route-by-actor-recommended)
  sends every request for one actor to the same node, so actors spread
  over the nodes as their names hash, and little is forwarded.
- **Adding a node.** Start it on the same bucket and prefix, with its own
  node id, and add it to the load balancer. With a consistent hash, a
  share of the actor paths now reach the new node. An actor still in
  memory elsewhere stays there (the new node forwards to it); once it
  hibernates, its next request starts it on the new node. The other
  nodes also send it their wake-ups while they are clearly fuller, so it
  fills as actors wake, even from calls between actors and a balancer
  that does not hash.
- **Removing a node.** Drain it, then stop it.

### Placement at wake-up

Three kinds of wake-up ignore a hashing balancer: a call from another
actor, a call from the front, and a balancer that does not hash. So a
node that is about to wake an actor nobody holds compares its own
resident fill with what the other nodes of its app published in their
last heartbeats ([ADR 0041](adr/0041-placement-at-wake-up.md)):

- It keeps the actor while it is under a fifth of its room, or not more
  than 25% fuller than the lighter of two candidates chosen by the
  actor's name. An idle cluster, or one an even hash keeps level,
  forwards nothing.
- Otherwise it sends the event once to that node, within a budget per
  heartbeat shared with the other senders. The receiver takes it only if
  its own count, read when the hop arrives, stays at 80% of the sender's
  fill or less; else it refuses, and the sender runs the event as it
  would have. A hop that was never read also runs where it woke; one
  that failed after it was written answers `503`, as a failed forward
  does, since it may have run.
- A stale heartbeat (first seen three periods ago, 9 s), a node without
  the `place` word, a node of another app, a draining node and a node
  that just refused are never candidates. Two nodes never place on each
  other within three periods.
- Requests with a streamed or larger body (over 64 KiB), WebSocket
  upgrades and alarms always wake their actor where they land.
- A placed actor costs one forward per request until it hibernates,
  when its balancer sends its requests elsewhere.

`--no-placement` (or `[process] placement = false`) turns it off for a
process. The `wasmkeep_placement*` metrics count what it did
([monitoring](monitoring.md#placement-at-wake-up)).

### Moving running actors by load

`--rebalance-by-load` (or `[process] rebalance-by-load = true`)
lets a node move running actors to lighter nodes after five minutes of
sustained imbalance. It is **off by default** while its acceptance checks
remain incomplete ([roadmap](../ROADMAP.md#next)). Only nodes with it on
receive these moves; placement and rebalancing must also be on. Moves
start at most once per three seconds and share the rebalance's limits on
concurrent moves and socket closures. Spread actors, actors kept apart,
actors in an event, and actors with more than 100 sockets stay where they
are. Residency and rest-time limits also apply. Moves home take priority.
Watch `wasmkeep_load_moves_total{outcome}` and `wasmkeep_load_moves_paused{reason}`
([ADR 0057](adr/0057-moving-running-actors-by-load.md)).

Without this option, ordinary running actors stay until they hibernate,
are [moved](cluster-operations.md#moving-one-actor) or
[drained](cluster-operations.md#draining-a-node), or their node stops or
dies. Spread actors can still be rebalanced to their home nodes. A move
is not a pin: an ordinary actor's next wake-up can place it elsewhere.

### What does not happen today

- **No equalising.** Placement narrows a gap to the 25% band and stops
  there (a few actors short of it); it does not make the nodes equal.
- **No splitting of one actor.** An actor that receives more events than
  it can run one at a time fills its queue (1,024 events, then `429`). No
  setting changes that, and a second node does not help. The application
  uses more, smaller actors: one per room, user, document or device, not
  one per application.
- **No placement by region.** The class rules `spread` and `apart-from`
  distribute actors or keep paired actors apart when possible
  ([project file](project-file.md#keys)); they do not pin actors to a
  region or reserve a node for them.

Per-node load and saturation metrics are available, along with per-app
metrics, load and fill in `wasmkeep cluster status`
([monitoring](monitoring.md)). Moves by load have their own metrics, but
do not yet appear in `cluster status`.

## Stateless components

The component given to `wasmkeep serve` as its positional argument answers
every path outside `/actor/` and `/_wasmkeep/` (the node answers that one
itself). It has no database, no lease and nothing in the bucket: each
request gets a new instance on the node that received it,
so any node answers and the nodes do not coordinate. It scales with the
nodes behind the load balancer, within each node's connection and instance
limits and a 30 s wall clock per request.

It is the app's front ([ADR 0023](adr/0023-the-front.md)): its calls to
actors (`actors.call`) reach them wherever they run, one signed hop away
when another node holds them. A hibernated actor has no owner, so a
front's call wakes it on the front's node: actors settle where front
traffic lands. Front requests have their own slots on each node
(`--max-front-requests`); past them a node answers 503 with
`Retry-After: 1`.

With `serve --app`, it is part of the app's deploy (`wasmkeep deploy
--front PATH`): every node switches to a new front with the classes, a few
seconds apart, and `--rollback` brings the previous one back
([how](cluster-deploying.md#deploying-the-front)). Without `--app`, it is a file
each node is started with, and updating it is a restart of each node in
turn.

## Actors or a database?

Actors are strong where state has an owner:

- **State per user, room, document or device.** Each actor's data is next
  to its code, and nothing else writes it.
- **Real time.** The sockets of a room meet in one actor, in one order.
- **Coordination.** One event at a time means a counter, a quota or a
  lock needs no transaction to be exact.
- **Scheduled work per entity.** An alarm on the actor, delivered at
  least once, also when its node dies.

They are weak at questions that span every entity: "all orders over 100
this month", search, reporting, anything a single SQL query over one big
table answers. Actors do not see each other's data, there is no way to
list or query across them, and asking each one in turn is a call per
actor.

Keep a database for those questions. A component reaches it through a
[connection](connections.md) (PostgreSQL, MySQL, Redis or NATS, over the
node's own pool), or over outbound HTTP. There are no raw sockets, so another
wire protocol is not reachable from a component. Outbound
HTTP reaches public addresses only unless the operator opens a range with
`--allow-outbound`, refuses the ports browsers block, and allows 16
requests in flight per actor and 256 per node
([security model](security.md)). A common split: actors keep the hot,
per-entity state and push a summary to the database when something
changes, and the queries that span everything run there
([use cases](use-cases.md#next-to-postgres-valkey-and-stateless-servers)).

Cloudflare Durable Objects, celld and Rivet are built on the same model,
stateful actors ([how they compare](../README.md#how-it-compares)).
