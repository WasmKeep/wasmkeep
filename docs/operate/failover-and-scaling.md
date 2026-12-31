# When a server dies, and how it scales

What callers of your app see when a node stops or dies, and what you gain by
adding nodes. The numbers are for the default settings.

| What happens | Its actors run again | Callers of those actors see |
| --- | --- | --- |
| You [drain](cluster-operations.md#draining-a-node) or stop a node cleanly | At once, on another node | Sockets that close with 1012, and a `503` to retry for a moment |
| A node dies | Mostly 15 to about 16 s after its last heartbeat | A slow answer, or a `503` to retry ([details](#what-callers-see)) |
| The bucket does not answer for 8 s | On the same nodes, once it answers again | A `503` to retry. Sockets close. |

Actors on the other nodes, actors that sleep without open sockets and components
without state are not interrupted. There is no leader and no quorum: the nodes
that are left go on, down to one.

**What you should do:** make clients send a request again on `503` with
`Retry-After`, after a random wait and with a limit. Make them open a socket
again when it closes. Use `exec-durable` for what must not be lost.

## A node that dies

A node that is killed, loses power or is cut off from the bucket gives nothing
up. Its actors wait until another node is sure that it has stopped: 15 s after
its last heartbeat. The next request for an actor then starts it on the node
that it reaches, with its data from the bucket. This wait is what keeps one
writer per actor ([why](../adr/0020-one-lease-per-node.md)).

It takes 5 to 8 s longer if the bucket is slow to answer, or was just away. A
clock that is behind adds its own delay.

### What callers see

For an actor that was in memory on the dead node, until it runs again:

| Caller | Gets |
| --- | --- |
| Any HTTP request sent to the dead node itself | A broken connection, or none. The load balancer takes the node out when `/_wasmkeep/ready` fails. |
| A `GET` or `HEAD` without a body, or a new WebSocket, sent to another node | At first a `503`, as in the next line. Once that node knows that the owner is gone, it [keeps the request](#requests-that-wait-for-the-takeover) and answers after the takeover. |
| Any other HTTP request sent to another node | `503` with `Retry-After: 1`: `the actor's node did not answer; retry` or `the actor's node is not reachable; retry`. At once, or after 5 s if the dead host does not even refuse connections. |
| A request that the dead node had already received from another node | `503` or, after 30 s of silence, `504` (`the actor's node did not answer in time`), with `x-wasmkeep-outcome: unknown`. A new WebSocket gets `503` with `Retry-After: 1`. |
| `actors.call` from another actor | The error `failed`, with a text that names the node, or `timeout` |
| An open WebSocket on the dead node | No close frame. It breaks at once if the process was killed. Else the client notices by its own keepalive. |
| An open WebSocket through another node | It is cut about 10 s after the last heartbeat, without a close frame (read from the code, not tested). Over [plain HTTP between nodes](cluster.md#encrypt-traffic-between-nodes) it is not cut. |

### Is it safe to send the request again?

| The node's `503` or `504` has | Did it run? | Do |
| --- | --- | --- |
| `Retry-After` | No. Only the open handler of a new WebSocket may have run. | Send it again after that many seconds, a write too |
| `x-wasmkeep-outcome: unknown` | Perhaps | Read the result first, or make the write [safe to repeat](../build/what-saved-means.md#make-retries-safe) |
| Neither | It is the answer of your actor or of a proxy | See [What saved means](../build/what-saved-means.md) |

### Requests that wait for the takeover

A node keeps a `GET` or `HEAD` without a body, or a new WebSocket, when the
owner's heartbeat left its view (10 s), when it could not connect to the owner,
or when the owner was fenced or has stopped. The caller sees one slow answer
instead of a `503`. A request with a body is never kept: a write must not run
late, for a caller that gave up.

- **At most 25 s** (`--failover-wait-secs`; 0 turns it off). Then `503` with
  `Retry-After: 1`. A request that arrives just as the node dies can wait the
  whole 25 s and still get it.
- **Give your load balancer a longer timeout** than this, and let it close its
  connection when the client leaves. Else the request runs for nobody
  ([load balancer](../deploy/front-door.md)).
- **At most 64 requests per actor, and a quarter of the node's connections.**
  The rest get the `503` at once. Anyone who can reach the node can fill these
  places.
- **A `GET` that writes can run late**, after its client tried elsewhere. Make
  it safe to repeat, or turn the wait off.
- After the wait the answer can still be an error, for example if the node is
  full.
- If another node takes the actor first, the request is sent there. In the worst
  case this ends in a `504` after about 55 s.
- If the owner is alive and only refused a connection, requests for its actors
  wait about 2 to 7 s, and then go to it as usual.

`wasmkeep_failover_waits_total` counts them
([metrics](../reference/metrics.md)).

### What can be lost

| Write | When a node dies |
| --- | --- |
| `flush`, once it returned | Never lost: all writes before it are in the bucket |
| `exec-durable`, once it returned | Never lost: it is in the bucket. In a [`peer-held`](../build/what-saved-means.md#peer-held-writes) class it may be on a second node only, and both nodes lost together can lose it. In a [`gated`](../build/what-saved-means.md#gated-writes) class it returns before the bucket has the write: safe there is a write whose answer the caller received. |
| Plain `exec`, the default (`strict`) | What the last event wrote, if its upload had not ended |
| Plain `exec` in a [`batched`](../build/what-saved-means.md#batched-writes) class | The last events: about two uploads and one event. With a bucket that stalls, up to 500 ms (`--max-unsent-age`) and two events. |

Measured on three servers, 2 hours and 39 kills for each mode, at about 172
plain writes a second:

| | Strict ([data](../../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-strict-57b76c2.csv)) | Batched ([data](../../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv)) |
| --- | --- | --- |
| Durable writes lost | 0 | 0 |
| Plain writes lost | 2 of 208,101 | 785 of 1,237,008 |
| A durable write, p50 and p99 | 78.8 ms, 999 ms | 76.8 ms, 920 ms |
| Failover, p99 | 22.5 s | 21.9 s |

These are totals, not a proof of the limit for one actor.

### Alarms

An alarm whose node died fires on another node: 24 s late at the median and 36 s
at worst, with nodes near their bucket
([measured](../about/benchmarks.md#three-nodes-against-a-real-bucket)). This
also holds for an actor that slept on the dead node. If the owner is alive but
does not fire it, it can take 75 s. Alarms fire at least once, so a handler that
had started may
[run again](../build/what-saved-means.md#make-alarms-safe-to-repeat).

## A node that stops cleanly

On `SIGTERM` or Ctrl-C a node takes these steps. Each ends as soon as its work
is done:

| Step | At most |
| --- | --- |
| Takes no new connection; `/_wasmkeep/ready` fails | |
| Ends the requests under way. A longer one is cut, and [may have run](../build/what-saved-means.md). | 10 s |
| Closes its WebSockets with 1012 | |
| Lets each actor finish its queued events, and gives it up | 10 s, then 3 s |
| Releases its lease, and logs `node lease released` | About 8 s |

That is about 31 s. Rooms that sleep with open sockets can add 3 s, and
`peer-held` classes 10 s. **Give the service manager a longer stop timeout**: 35
s, or 50 s with `peer-held` classes
([how](../deploy/three-nodes.md#give-a-node-35-seconds-to-stop)). If it kills
the node earlier, that counts as a crash: it takes longer, and plain writes can
be lost.

To cut no event, [drain the node](cluster-operations.md#draining-a-node) first.

An actor can answer `503` for a few seconds after it moved, on a bucket that is
slow to list new objects. The next node waits until it sees the latest write,
rather than serve older data
([the recorded head](upgrading.md#the-recorded-head-ownership-format)).

## How it scales

**More nodes help when the work is spread over many actors.** Each actor handles
one event at a time, on one node. Different actors run in parallel, on every
node.

- **One busy actor does not get faster.** Its queue holds 1,024 events, then
  callers get `429`. Use more, smaller actors: one per room, user, document or
  device ([busy actors](../build/hot-actors.md)).
- **Add a node:** start it on the same bucket and prefix with its own node id,
  and add it to the load balancer. Actors in memory elsewhere stay there. The
  new node fills as actors wake.
- **Remove a node:** [drain it](cluster-operations.md#draining-a-node), then
  stop it.
- **Send each actor to the same node.** A load balancer that
  [hashes the actor's path](../deploy/front-door.md#route-by-actor-recommended)
  saves most forwards between nodes.
- **The front has no state**: each request gets a new instance on the node that
  received it, so it scales with the nodes
  ([the front](../build/concepts.md#the-front)).

`wasmkeep cluster status` shows how full each node is.

### Placement at wake-up

A sleeping actor (30 s without an event) belongs to no node, unless it has open
sockets. When it wakes, the node that got its request keeps it, unless that node
is clearly fuller than another one. Then the lighter node takes it ([ADR
0041](../adr/0041-placement-at-wake-up.md)).

- "Clearly fuller" means at least 20% full, and more than 25% fuller than the
  other.
- A request with a body over 64 KiB or a streamed one, a new WebSocket and an
  alarm wake their actor where they arrive.
- Until the actor sleeps again, requests that the balancer sends elsewhere are
  forwarded.
- It narrows a gap. It does not make the nodes equal.

`--no-placement`, or `[process] placement = false`, turns it off. Its metrics
are in the [reference](../reference/metrics.md#placement).

### Moving running actors

A running actor stays on its node until it sleeps, you
[move](cluster-operations.md#moving-one-actor) or drain it, or its node stops. A
move is not a pin. There is no way to keep an actor in a region or on a node.

- **Parts of a big room go back** to their own node after a node returns.
  `--no-rebalance` turns that off.
- **`--rebalance-by-load`** moves running actors away from a node that was
  clearly fuller for five minutes, one every 3 s at most. It is **off by
  default**: its tests are [not finished](../../ROADMAP.md#next). Only nodes
  that have it on receive such actors. Actors with more than 100 sockets stay.
  Watch `wasmkeep_load_moves_total{outcome}` and
  `wasmkeep_load_moves_paused{reason}`
  ([ADR 0057](../adr/0057-moving-running-actors-by-load.md)).

## Actors or a database?

| Use actors for | Use a database for |
| --- | --- |
| State that has an owner: a user, a room, a document, a device | Questions over everything: "all orders over 100 this month" |
| Sockets that meet in one place, in one order | Search and reports |
| A counter, a quota or a lock that must be exact | Joins and transactions across customers |
| Work at a set time for one thing | |

Actors do not see each other's data, and there is no query across them. Many
apps use both: actors keep the busy state and send a summary to the database. An
actor reaches PostgreSQL, MySQL, Redis or NATS through a
[connection](../connect/connections.md), and other services over HTTP. See
[what to build with it](../start/use-cases.md).
