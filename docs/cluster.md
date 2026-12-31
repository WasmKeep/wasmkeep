# Running a cluster

> **Alpha.** Ownership, forwarding, replication, failover and deploys
> work and are tested (simulations in `sim/` and multi-node tests), and have run
> against Cloudflare R2 and OVHcloud Object Storage, with nodes killed
> under load and no acknowledged durable writes lost
> ([measured](benchmarks.md#three-nodes-against-a-real-bucket)). Plain writes
> may be lost; a durable one is answered once it is in the bucket (or on another
> node, where a class asks for that). Not yet run under heavy production traffic
> or against AWS S3. Set up [backups](deploy/backup-and-restore.md) and try a
> restore once, and see the [current limits](limitations.md).

Nodes share one S3-compatible bucket (AWS S3, Cloudflare R2, MinIO, ...) that
supports conditional writes (`If-None-Match` / `If-Match`). There is nothing
else to run: no consensus cluster, no coordinator.

For the short version of what callers see when a node stops or dies, and
of what adding nodes does, read
[When a node dies, and how it scales](failover-and-scaling.md).

This page says how a cluster works, how its nodes replicate, and which
flags a node takes. Three more pages cover the rest:
[Deploying to a cluster](cluster-deploying.md) (versions, the front,
access rules, secrets),
[Checking and operating a cluster](cluster-operations.md) (`cluster
status`, `cluster verify`, draining, moving and deleting) and
[Upgrading WasmKeep](cluster-upgrades.md) (the binary itself).

## How it works

- Each node writes a **heartbeat** to `nodes/<id>` with its address, every
  2 s with the defaults (a quarter of the lease ttl less its safety margin,
  and at most a heartbeat period). It is the node's
  **lease** ([ADR 0020](adr/0020-one-lease-per-node.md)): written only if
  the object is still this process's last write, so a node finds out at
  its next write when another writer replaced it, and stops. A node runs
  actors' events and is ready only while that lease is valid (10 s after
  its last write, minus a 2 s safety margin). The lease timings tolerate
  up to 1 s of clock skew between nodes (see `wasmkeep_cluster::node_lease`, proven in
  simulation).
  **How slow the bucket may be:** a node gives up a read of another node's
  heartbeat after 2.67 s. On a bucket that takes longer for each, healthy
  nodes leave each other's view, 10 s after the last heartbeat that was read,
  and requests for their actors get a `503`. A node's own write has 2 s, but
  the last try before its lease runs out has what is left of it.
  `wasmkeep_heartbeat_read_milliseconds` and
  `wasmkeep_node_lease_write_milliseconds` show how close a node is
  ([metrics](monitoring.md#metrics)).
- Each actor has an **ownership record** in the bucket at
  `state/<tenant>/<app>/owners/<class>/<name>`, under its app's state root
  ([ADR 0022](adr/0022-app-owned-state-and-the-one-time-migration.md);
  `default/default` for `serve --actor`), naming the node (and its process)
  that holds it, with a generation of its own for every hold. A node
  writes it when it takes the actor (its first event after waking) and
  when it gives it up (hibernation, a drain, a move, a clean stop): there
  are no renewals while the actor stays in memory. A request that reaches
  a node not holding the actor is forwarded **once** to the node the
  record names, if that node is live. (A node remembers that name for a
  second, prolonged by the owner's answers up to about ten seconds after the
  last read. So just after the actor moved it can ask the former holder, which
  refuses without running it: a request with no body, and a call, then go
  once to the new one. The 503 goes to a request with a body, to one that was
  kept for a takeover, to an upgrade, and to whatever arrives while the move is
  still ending.) Responses carry `x-wasmkeep-node:
  <id>`. If no connection to that node can be opened, or the connection
  fails before an answer, the client gets a 503 ("the actor's node did
  not answer; retry") and the request is not sent again, unlike one refused
  as above: whether or not it was written, since a request that was written
  may have run there, and the 503 does not say which it was. Only a connection kept open
  that the node had already closed costs nothing: it is replaced before
  the request is written. (One exception: a WebSocket upgrade that node
  provably never read, because it refused the TLS handshake or the
  upgrade came back unsent on a new TLS connection, is sent once more,
  the client waiting meanwhile; see "A caller its peer briefly stopped
  trusting" below.) A release that fails is retried in the background;
  until it lands, the record keeps naming the node.
- **Placement at wake-up** ([ADR 0041](adr/0041-placement-at-wake-up.md)):
  a node about to wake an actor nobody holds (no record, or a released
  one) keeps it, unless it is clearly fuller than another node of the
  app. Then it sends that one event to the lighter node, once, and that
  node acquires the actor as for any request. "Clearly fuller" is a
  resident fill of at least 20% of the app's room on this node, more than
  25% above the lighter of the two rendezvous candidates, within a
  per-heartbeat budget. The candidates are the live, serving nodes of the
  same app that announce `place`, whose heartbeat was first seen less
  than three periods ago (9 s), and that are not backed off. The
  receiver checks its own count when the hop arrives and refuses
  (`503`, `x-wasmkeep-placed: refused`) unless it stays at 80% of the
  sender's fill or less with the actor; the sender then runs the event
  itself. A placed event is never placed or forwarded again, and two
  nodes never place on each other within three periods. Only an outside
  request with no body or one declared at 64 KiB or less, and
  `actors.call`, are placed: never a WebSocket upgrade, an alarm, a
  streamed body, a take or a drain's hand-over, and never an actor whose
  record names a node. A running actor never moves because of it, and a
  big room's edges are not placed by load: each has a home node, where
  it is moved back after a node rejoins
  ([edges return home](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)). Turn
  it off per process with `--no-placement` or `[process] placement =
  false` ([node file](reference/node-file.md)); `--no-rebalance` turns
  off only the moves home. A WebSocket upgrade for an edge nobody holds asks the
  edge's home to take it first, and its client waits for that take: up
  to 10 s, whatever `--failover-wait-secs` says. A client or front whose
  connect timeout is shorter reconnects, and its next socket waits for
  the same take.
- A node that stops cleanly (`SIGTERM` or Ctrl-C) finishes its in-flight
  events, then releases its actors: the next request for one of them
  starts it on another node at once. Last, it writes its heartbeat
  `released`, which no reader counts as live, and which frees any record
  whose release did not land.
- If a node dies, a peer that saw its heartbeat unchanged for a lease
  period plus a write timeout (a third of the ttl plus 2.7 s, 6 s by
  default), and once 15 s (the ttl plus a 5 s grace period) have passed
  since its last write, writes it **fenced**: no reader counts that node
  live any more, its actors are free, and the next request for one of
  them starts it on another node (mostly 15 to about 16 s after the
  node's last write; 5 to 8 s more if the bucket does not answer the
  fence, or if the peer had itself lost the bucket just before). If its process was only cut off from the bucket, its next
  write fails and it stops (a service manager restarts it). A node whose
  own lease runs out (the bucket unreachable for 8 s) drops every actor
  at once and takes them again, at new generations, once its lease is
  valid again. After a bucket outage, a node renews its own lease and
  waits a lease period plus a write timeout again before it fences
  anyone, so a node that regained the bucket at about the same time has
  renewed by then. One cut off for longer is fenced, and restarts.
  Meanwhile a node that gets a request for one of the dead node's actors
  answers 503, or keeps the request until the actor is free: see "When a
  node dies: what a caller sees" below.
- A deleted heartbeat frees nothing: the actors its node held stay held
  until a process starts with that id (its start check waits, then it
  takes them back) or the node is fenced: `wasmkeep cluster fence <node>`
  writes a fence even with no object, and the actors are free 15 s
  later. Ownership records and markers are never collected on their
  own; `released` node leases are, by the live nodes (below).
  `wasmkeep cluster forget <node>` removes a `released` node
  lease (a node that stopped cleanly) that no ownership record of any app
  on the prefix still names, once it is older than 41 s, or an object under
  that id that it cannot read; it refuses a
  live or fenced node lease, and a released one a record still names (that
  lease is what frees the record; each such record is taken over by the
  next request for its actor). A store's DELETE takes no condition, so
  the command removes a released lease in two steps:
  it replaces the lease with a mark, by a write that lands only over the
  lease it checked, then deletes the mark. A process that started under
  that id meanwhile makes that write fail, and the command leaves its
  lease alone. A process that starts while the mark is there writes
  nothing over it, waits for it to be gone and then starts as on a new
  id, watching the absent key about 45 s (the bucket client's request
  budget plus ttl and grace) before it creates its lease; if the mark is still there 60 s later (the command stopped between
  its two steps), the process does not start, reports `this node's lease
  is being removed by cluster forget`, and running the command again
  removes the mark; `cluster status` warns about a mark older than a
  few seconds, with that command. A process that was already checking
  its node id when the released lease was removed checks it again, over
  no object, and starts. The mark is not a node: no listing counts it.
  An unreadable object is read twice, and deleted only if it did not change
  between the reads: stop whatever writes it first.
- **Released node leases are removed by the live nodes**
  ([ADR 0020](adr/0020-one-lease-per-node.md#amendment-of-2026-11-27-released-leases-removed-by-the-live-nodes)),
  so a cluster whose nodes start under new ids does not pile them up.
  The lowest-id live node of each app removes its app's `released`
  leases a day after their release, the way `cluster forget` does:
  the mark, then its delete, and never a lease an
  ownership record still names. It removes `fenced` leases the
  same way, a day after their node's last write, and fences a `live`
  lease not written for a day (by its own date and the bucket's), which
  a later round then removes; it reads the records in a sweep of at most
  ten pages a round, its cursor kept between rounds
  ([ADR 0054](adr/0054-ownership-records-that-are-removed.md#8-the-scan-of-the-lease-remover-and-fenced-leases)). A mark a removal left behind (its node stopped between the
  two steps) is deleted about 16 s after it was written, so a process
  waiting on it starts. One round every 15 s, a listing of the keys of
  `nodes/`; at most 16 leases per round. `serve --no-lease-removal` (or
  `[process] lease-removal = false`) turns it off: set it alike on every
  node, since a node with it off is still the one chosen if its id is
  the lowest. Counted by `wasmkeep_node_lease_removals_total{outcome}`.
  Each node's table of the newest lease bodies it read keeps a node whose
  lease is gone, however long (about 100 to 200 bytes per node
  id it ever read), so stale bodies of a removed lease stay behind.

### When a node dies: what a caller sees

Between a node's death and the takeover of its actors (mostly 15 to about
16 s after its last lease write, with the defaults, and a second more for a
request that was kept), no node can run them. A
surviving node that gets a request for one of them does one of two
things.

**It keeps the request and answers once it took the actor over**, for a
`GET` or `HEAD` without a body and for a WebSocket upgrade that arrive
from outside. The caller sees one slow answer (the actor's own, with
`x-wasmkeep-node` naming the new owner, or the `101`) instead of a 503 to
retry. The takeover is the ordinary one, and the actor is free at the
same moment as without the wait: nothing about leases changes, the wait
only saves the caller the retries. A kept request asks for the actor up
to a second after this node learns it is free (the requests kept for
different actors are spread over that second), which is at its own fence
of the dead node or, when another node wrote the fence, when it finds
that in place of its own (within about a second). A request is kept when the node
has a reason to think the owner is gone or going:

- the owner's heartbeat left this node's view (10 s after its last write)
  and has not moved since;
- the owner is still in view, but a connection to it could not be opened
  from this node, and no lease write of it since then proves it alive;
- the owner is fenced (by a node or by `wasmkeep cluster fence`), or
  stopped and released, and its actors are not free yet.

**It answers 503 with `Retry-After: 1` at once**, as before, for
everything else: a request with a body, any other method (`POST`, `PUT`,
`DELETE`, ...), an `actors.call` (the calling actor gets its error), a
request another node forwarded, and any request over the caps below. Such
a 503 still means the request was not run here; nothing with a body is
ever kept, so a write is never run late for a caller that gave up. A
request that was sent to the owner and may have run there is never
answered this way: its 503 or 504 carries `x-wasmkeep-outcome: unknown`
and no `Retry-After` ([what "saved" means](what-saved-means.md)). An
owner that is alive keeps its actors: a node that renews its lease is
never taken from, however slow it is to answer, and a request for one of
its actors is sent to it as before. The one exception is a node that is
alive but to which this node could not open a connection: requests for
its actors are kept for a few seconds, until its next lease write shows
it alive (see "An owner that is alive but refuses connections" below).

A kept request ends in one of these ways:

- served by this node, which took the actor over;
- sent, once, to another node that took it over first, and answered by it;
- sent to the owner as usual, because the owner turned out to be alive (it
  wrote its lease again, or restarted);
- 503 "the actor's node is not reachable; retry" with `Retry-After: 1`
  when the wait runs out, when this node begins to stop, or when its own
  lease runs out. Never a 504 from the wait itself. The request then asks for
  nothing more and is sent to no other node, also when a slow bucket still
  holds the read that says who has the actor. One already handed to its
  actor here goes on as any other request and gets the real answer, which can
  come later than the wait;
- dropped, and never run, when its client closes the connection first.

`--failover-wait-secs` sets how long a request is kept at most. The
default comes from the lease timing: the ttl plus grace (15 s), the watch
before a fence (6 s), one heartbeat period for a node that did not write
the fence itself (3 s) and a second over which the kept requests are
spread, 25 s in all. `--failover-wait-secs 0` turns the wait off: every
request gets the answer it got before, at once. A node keeps at most a
quarter of its connection limit and 64 requests per actor; a request over
either gets the 503 at once. The connection limit is `--max-connections`
(10,000 by default, so 2,500 kept requests) after `serve` lowered it to
fit the open-file limit: a node left at a limit of 1,024 files keeps far
fewer, and one whose quarter comes to zero keeps none (counted as
`over_cap`). Nothing identifies the
caller before a request is kept, so anyone who can reach the node can
fill the places for a dead node's actors; later callers then get the 503
at once, as without the wait. A kept request holds its connection and its
headers, nothing else: no actor is loaded for it. The first request for an
actor whose node looks dead, kept or refused, has this node read the actor's
history into memory once (at most 8 MiB of it, and 64 MiB for the node), so that
its restore is short if this node takes it over
(`wasmkeep_early_objects_total`). Beyond that, no bucket request is made for a
kept request while the owner's heartbeat is only stale. While the owner
is suspected after a failed connection, or stopped and released, each
kept request reads the actor's ownership record about once a second, as
a client retrying every second would; once the actor looks free it asks
for it, about once a second until it has it. Each node decides by itself, nothing travels
between nodes or into the bucket, so nodes with different settings
work together.

What the wait does not cover, with the defaults:

- **The requests that find the death out.** A request already sent to the
  node when it died gets the 503 ("did not answer"), or a 504 after 30 s
  if the host went silent instead of refusing; it may have run. On each
  surviving node, a request that arrives while the dead node is still in
  view is sent to it, and gets that 503 when the connection is refused.
  Only requests after it are kept. If the host is silent rather than
  gone (a cut cable, a frozen machine), connections to it are not
  refused but time out after 5 s: every request that arrives before the
  first of them timed out waits those 5 s for its 503, and one written
  into a connection that was already open gets a 504 after 30 s.
- **A request that arrives in the first seconds can still get the 503.**
  The takeover comes about 16 s after the node's last write, but later
  when the bucket answers slowly, and after a bucket outage the watch
  before a fence starts over: a request
  kept from the very moment of the death can reach its 25 s and be
  answered 503 after waiting that long. One that arrives once the node
  left the view waits about 15 s at most.
- **Another node took the actor first.** The kept request is then
  forwarded to it, and waits for that node's restore of the actor under
  the usual 30 s limit: about 55 s in the worst case, ending in the usual
  504.
- **An owner that is alive but refuses connections.** When this node
  cannot open a connection to a node that is alive (its listener
  restarts, a firewall or a one-way network fault, the 5 s connection
  timeout, or this node running out of sockets), the request that finds
  it out gets the 503 as before, and the `GET`s and upgrades that follow
  for that node's actors are kept instead of sent, even over connections
  to it that still work. They are released when a heartbeat listing shows
  a lease write of that node more than 2 s (twice the allowed clock skew)
  after the failure: about 2 to 7 s later, since a node writes its lease
  every 2 s and this node reads the heartbeats every 3 s. They are then sent to the
  owner as usual, and get its answer or the 503 they would have got at
  once. Nobody takes the actors. The node is then not suspected again for
  10 s; while the fault lasts, the next failed connection after that
  starts the same again.
- **The answer after the wait can still be an error**: the node is full,
  the bucket fails during the takeover, or an access rule refuses the
  request (a class open only to existing actors answers 404 for one that
  does not exist, after the wait; a class not reachable from outside is
  refused 403 at once, before any wait).
- **A node that drains** takes no actor: a request it would hand to a
  peer is handed over as before, not kept.
- **A `GET` that writes.** A kept `GET` runs up to 25 s after it was sent,
  and its client may have retried elsewhere meanwhile. An actor whose
  `GET` handlers change state should not rely on the wait: turn it off,
  or make those handlers safe to repeat.
- **A load balancer that hides the client's departure.** A kept request
  is dropped when its connection closes. A proxy that keeps its
  connection to the node open after its own client gave up hides that,
  and the request then runs for nobody: see [the front
  door](deploy/front-door.md) for the settings that matter.

`wasmkeep_failover_waits_total` counts the kept requests and how each
wait ended ([monitoring](monitoring.md)).

### What an idle cluster asks of the bucket

With nothing to do, each process of a three-process cluster with one deployed
app sends the following requests. The [request model](../bench/idle-requests.py) uses the
default heartbeat and deploy/secrets check periods (3 s), with no actors,
alarms, operator intents, secrets, restore/recreate markers or optional idle
expiry, for a [finalized app](cluster-upgrades.md). Startup, retries, changed deploys and lease lapses are excluded.

| What | Requests | Per process, one app |
| --- | --- | --- |
| Its node lease | 1 PUT every 2 s; no steady-state GET on a successful renewal | 0.500 PUT/s |
| All node heartbeats, including its own | One round per process each heartbeat period, one GET per logical node. Discovery lists `nodes/` and reads every body once more every ten periods (30 s) for the process | 1.100 GET/s, 0.033 LIST/s |
| The operator's intents (drains, moves, actor deletes and restores) | One GET of `control/changed` per process per heartbeat period. On change or every minute, one drain LIST for the process and three intent LISTs per app | 0.333 GET/s, 0.067 LIST/s |
| The alarm index | 1 LIST when an entry is due for the sweep, at most every 10 s and at least every minute; no GET with an empty index | 0.017 LIST/s with no alarms |
| The app's change marker (`apps/<tenant>/<app>/changed`) | 1 GET every deploy check | 0.333 GET/s |
| What the marker stands for: the deployed version (`current`), the deletion tombstone (`deleted`), the restore fence (`restoring`), the recreation and restoration markers (`recreated`, `restored`) and the secrets pointer (`secrets/current`, unless `--no-secrets`) | 1 GET each when the marker changes, or every minute. | 0.100 GET/s |
| File usage (`state/<tenant>/<app>/blob-usage`) | 1 GET per minute on every node, even without files | 0.017 GET/s |
| Released node lease removal, on the remover only (the lowest-id live node of each app) | 1 LIST of `nodes/` a round, every ttl plus grace (15 s), keys and dates only; no GET while no lease is old enough to judge | +0.067 LIST/s once on a process removing for any number of apps |
| File sweep records (`blob-sweeps/`), on the collecting node only | 1 LIST per minute, even with no records. With a record due, the app's record format is also read, once per lease epoch (1 GET, and the nodes' heartbeats if it is enabled) | +0.017 LIST/s on that node |
| Hourly file epoch cleanup and usage count, on the collecting node only | With no files: 4 GETs (two fresh reads each of `recreated` and `restored`), 2 LISTs and 1 PUT | +0.0011 GET/s, +0.0006 LIST/s, +0.0003 PUT/s on that node; code-derived, outside the short measurement |
| [Saved usage](monitoring.md#saved-app-usage) per active app and node | 1 PUT every 5 minutes, 12 per hour. A clean stop and retries of earlier days can add PUTs | +0.0033 PUT/s per app with work, including its regular bucket calls |
| Usage cleanup, daily per process | 1 LIST of `nodes/` and 1 GET per node. The lowest live writer also checks its heartbeat with HEAD, lists `usage/` and sends up to 1,000 DELETEs | Can fall in the short window on the first usage sample. A restart or a full batch can repeat the pass |
| Readiness, the node file and the count of local copies | Readiness uses local state. The node file is read locally at start. The count samples local directories and file metadata. | 0 bucket GET/s |
| [Sleeping actors](adr/0068-which-history-is-an-actors.md), on the app's collecting node | About every half hour, the node checks the app's format and live nodes before listing its ownership records. It checks histories as needed. | Per app, outside the short measurement |
| Idle expiry, on one node, for an app whose classes expire | 2 LISTs (`owners/<class>/`, `alarms/`) every 10 minutes for a small app; at most 10 pages of `alarms/` and 10 pages of `owners/<class>/` per class per pass | 0.003 LIST/s on that node |

**Excluding usage and the half-hourly, hourly and daily passes, the total is
1.883 GET/s, 0.500 PUT/s and 0.117 LIST/s
per process, plus 0.017 LIST/s on the collecting node and 0.067 LIST/s on
the lease remover.** Both are the lowest-id node, so in a two-minute window
that node lists `nodes/` 12 times (4 scheduled listings, 8 remover rounds)
and the others 4 times.

**With more nodes, only the reads of the heartbeats grow faster than the
cluster**, since each process reads every node: 0.367 GET/s for each pair, so
3.3 GET/s with three nodes, 13 with six and 30 with nine, all processes
together. All else grows with the number of nodes. From about 15 nodes on,
these reads are the largest part of an idle cluster's requests in price, where
a write costs about twelve times a read.

The deletion, restore and recreation reads are safety checks
(`AppRef::still_ours`), not redundant probes: they stop an old runtime from
serving a deleted or replaced app. `app_check` repeats them at startup and
after a lease lapse; that is outside steady state.
The node's own heartbeat GET detects twins and supplies the live set;
it must not be subtracted from the membership reads.

With **A apps per process and N processes**, every process reads the
**N × A logical nodes** once a period and again at discovery
([ADR 0056](adr/0056-storage-efficiency.md), option 2). At the defaults,
excluding the same passes and usage, each process sends the following requests per second.

- GET = N × A / 3 + N × A / 30 + (A + 1) / 3 + 7 × A / 60.
  The two markers are one per app and one per process.
- PUT = A / 2. Each node still renews its own lease.
- LIST = 1 / 30 + 1 / 60 + 4 × A / 60. Add 1 / 15 on a process
  removing old leases and 1 / 60 per app collecting file sweeps there.

For three processes, the last column gives the increase per additional
app. The table leaves out both collector extras. The
[wire counts](benchmarks.md#bucket-requests-at-rest) include them.

| Apps | GET, once a period or a minute | GET, at discovery | PUT | LIST | All | Each app more |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1.78 | 0.10 | 0.50 | 0.12 | 2.50 | |
| 2 | 3.23 | 0.20 | 1.00 | 0.18 | 4.62 | +2.12 |
| 5 | 7.58 | 0.50 | 2.50 | 0.38 | 10.97 | +2.12 |
| 10 | 14.83 | 1.00 | 5.00 | 0.72 | 21.55 | +2.12 |

Add A / 300 PUT/s for saved usage when all apps do work.
Hourly passes add the small collector-only costs above.
Old node objects left under `nodes/` also cost reads until forgotten.

**What may share an answer.** Apps on the same transport agree on
scheduled polls. One starts up to a quarter period early (at most 1 s).
A sibling uses a success from that poll only. When the first request
fails, or has no answer at the scheduled deadline, the apps still waiting
share one more. If that one fails too, or takes as long again after the
deadline, they stagger their own requests over 32 ms.
Different schedules, retries, starts and early asks can therefore cost
extra. The bounds below use default settings.

| Reader | What the answer can establish |
| --- | --- |
| Discovery and peer trust | Every 30 s, apart from the 3 s rounds and early reads. Apply once with the original issue time. A later read wins. Trust lasts 10 s from the earlier of the heartbeat date and first observation. Discovery has 30 s to finish. Each app retries after 1, 2, 4, 8 then 10 periods. |
| Lease and [fence](protocols/leases.md#by-a-peer) | A listing never renews a lease or frees a record. The owner needs an acknowledged write and stops after at most 8 s. Each app keeps its watch. A fence still needs 6 s unchanged, a heartbeat over 15 s old and room on the local lease for a fresh read and conditional write within 2.67 s. |
| [Removal](protocols/leases.md#removing-old-leases) | Every 15 s the elected removers share just keys, bucket dates and the original start of the round's budget. Each rechecks its own election and lease. It reads up to 64 changed candidates aged at least 16 s. The 24 h age rule, record scan, conditional mark and 10 s delete bound still apply. Discovery lacks the bucket dates. |
| Readiness | Startup still checks for itself. Early TLS readiness needs a listing begun after this runtime published its identity and the required peer acknowledgements. A later publication or replacement cannot borrow that proof. Otherwise the identity wait is 4.5 s. A valid lease and the app checks are still required. |
| Control | Poll every 3 s, with 2.67 s per bucket attempt. Only a drain listing following the same marker GET can be shared. Each app lists its own moves, deletes and restores, keeps its previous intents on failure and retries independently. The fallback is at most 20 polls apart. Command requests still use the app's own listing. |
| Ownership format | Each app follows the marker independently. A node still writing records without a head reads its own app's setting on a change, even if the listing of intents failed. A failed setting read leaves the change pending. |
| Usage cleanup | The daily writer election and clock check need their own fresh evidence. They already run once per process. |

GET totals sum **all** `status` labels of
`wasmkeep_bucket_requests_total{operation="get"}`, and all its `family`
labels: `family="nodes"` is the heartbeats, `control` the cluster's change
marker, `apps` the app's, with the deploy, safety and secrets pointers,
`blobs` the file usage. `status="not_found"`
is a subset, not an additional operation. In this fixture it accounts for
1 / 3 GET/s per process for `control/changed` plus 0.100 GET/s per app
for four safety markers, the secrets pointer and the minute file-usage read (until the hourly pass publishes
usage). These are bucket-client calls; retries and paginated LISTs can produce more
wire requests. The [loopback measurement](../bench/results/2026-12-29-7213284c-dirty-idle-requests/README.md)
counts both and checks every request, key by key, against this model.

For one app, about 0.117 LIST/s per process makes about 907,000 LISTs a month
for the three processes, plus 43,200 on the collector, 172,800 on the
lease remover and 1,440 hourly maintenance LISTs: about 1.125 million in
total. The price: an alarm whose owner is alive but never fires it can
wait up to 75 s.

## Replication

Each actor's database follows it from node to node (ADR 0007):

- After every event, the owner uploads what the event committed as an LTX
  file under `state/<tenant>/<app>/actors/<class>/<name>/wal/`, and a snapshot every 64
  uploads. A node that takes an actor over rebuilds its database from the
  bucket first, unless its local copy is already current.
- An upload the bucket leaves unanswered is given up and sent again: an
  attempt after 5 s plus a second per megabyte (the next one after twice
  that), three attempts at most, the whole upload within 20 s plus that
  second per megabyte. This holds for a write's file, for an actor's first
  snapshot and for the snapshot after a delete. An attempt is one call to
  the bucket client, which sends the request again within it when the
  bucket answers with an error (a 5xx, 429 or 408) or the request could
  not be sent. The client also ends any single request after 30 s by
  default, and does not send an upload again after that or after a broken
  connection: the attempt fails. So a request lasts 30 s at most whatever
  the object's size, and an attempt as long as the bounds above allow: the
  second per megabyte gives a first attempt's request more time up to
  25 MB and no further, and an object the bucket cannot take within 30 s
  in one request is not uploaded.
- A periodic snapshot is an optimisation, and the actor is held while it
  uploads, so it gets one attempt, which the node does not send again
  (the client may, within the attempt, after an error answer): given up
  after 5 s plus a second per megabyte, 10 s at most (6 s under a
  megabyte), a third of
  the 30 s a queued caller waits for an actor (the default wall-clock
  limit, for `actors.call`, and the wait for a forwarded request's
  answer). One that
  fails costs no write and fails no event (the files already uploaded are
  the history). It is tried again once the actor has made one more write
  and 30 s have passed, then, while it keeps failing, 8 writes later, then
  every 64. With a bucket that leaves every snapshot upload hanging, the
  worst case is 10 s of hold per try and three tries in any 64 writes
  (30 s), never two within 30 s, then one try per 64 writes (10 s); an
  actor that only reads does not try again. The node remembers these waits
  while an idle actor is out of its memory, so waking it does not try
  again either; a node that takes the actor over from another, or one
  that restarted, knows of no wait and tries at the actor's first event
  there when 64 writes or more have no snapshot. A
  database the bucket cannot take within those 10 s gets no periodic
  snapshot: each try is one bounded attempt, and a restore replays every
  write since the last snapshot. Uploads not acknowledged are counted by
  `wasmkeep_snapshot_upload_failures_total` ([monitoring](monitoring.md)).
- `storage.exec` commits locally; its upload follows when the event ends.
  If the node dies in between, that write can be lost. In a class with
  batched writes ([ADR 0034](adr/0034-batched-plain-writes.md); strict is
  the default) the upload follows behind the actor's next
  events, one segment in flight at a time, and a node's death loses the
  segment in flight and what was committed behind it: about two upload round trips plus one event with a healthy bucket,
  up to `--max-unsent-age` (500 ms by default) plus two events after a
  bucket stalls; durable writes are never lost
  ([measured](failover-and-scaling.md#what-callers-get-meanwhile)). A drain, a move, a hibernation, parking
  and a clean stop flush first and lose nothing with a healthy bucket. A
  clean stop ends a batched actor's running event at its deadline (10 s,
  for events and flushes together) and gives up what is not uploaded by
  then, counted in `wasmkeep_plain_events_dropped_total` before the node
  lets its actors go; an actor whose database work does not return within
  a further half second is let go uncounted, as on a node's death. `storage.exec-durable`
  returns only once the write is in the bucket, uploaded while the node still
  held the actor's lease (in a [`gated` class](what-saved-means.md#opt-in-to-gated-writes)
  it returns before, and what the actor answers or sends waits for the
  bucket instead): an acknowledged durable write survives any node
  failure. The bucket is its only durable copy: the node does not fsync
  it locally as well, and trusts its local file again only after checking
  it against the bucket. So start a node again on the same bucket and
  prefix: after a crash or a power loss its local files may lack writes
  the bucket has.
- If an upload fails, the node gives the actor up; the next request restores
  it from the bucket, possibly on another node.
- A restore's reads are bounded together. The node lists the actor's history and
  reads its last snapshot and the files after it, eight at a time; every
  request waiting for the actor waits behind that. A read the bucket leaves
  unanswered for 5 s, or that is slower than 5 s plus a second per
  megabyte, is sent again, and so is one the bucket refuses with an error
  a resend can get past (a 5xx or a broken connection, after the bucket
  client's own retries), half a second later, then a second: three tries
  per file. While it pauses, a read gives up its place among the node's
  reads, and waits for one again before it is resent. The reads of one restore have 30 s together, plus a second
  per megabyte of what it reads and a second per eight files: 39 s for 63
  small files and a snapshot under a megabyte, about 17 minutes more for a
  database of 1 GiB. That counts the time the restore waits for the
  bucket to give it the next file. It does not count the listing (given
  up only when the bucket sends no key for 5 s, so a long history lists
  for as long as its pages take), nor work on the local disk (never
  interrupted), nor the time a read waits for its turn among the node's
  other restores (they share 32 reads and 256 MiB at once): while that
  queue lasts, a caller can wait longer than the deadline. Nor does it
  count what other restores add to a read's time. A read's own limit
  counts every megabyte being read on the node at that moment, other
  restores' included, since they share one link: after a node dies, the
  node that takes over 32 actors of 8 MiB each gives every read 261 s
  (5 s plus 256), while each restore, by its own size, has 39 s. So for
  each file, the seconds that other restores' megabytes added to the
  limits of its read's tries are left out of the count, up to the time
  the restore waited for that file. A restore is therefore never ended
  because of what other restores are reading: what is counted for a file
  is at most what its read is allowed with nothing else read on the node.
  A restore alone on the node gets nothing more than its 30 s and its own
  seconds, and slow reads that add up end it. At worst a restore's waits
  for the bucket last its own time plus 768 s per file (three tries, each
  given at most 256 s by the 256 MiB the node reads at once): only while
  other restores keep the node at that limit and each of its reads is
  tried three times to the end of its time, which is what each read's
  own limit allows. A bucket that never answers ends a restore sooner,
  whatever else is read: a read is given up after three silences of 5 s.
  A restore that fails or runs out of time before its
  database is complete changes nothing on the node: the database is built
  beside the local file and put in its place only when complete. If
  putting it in place fails (an error of the local disk), the file that
  was there has already been removed or moved to `<name>.db.replaced.<n>`
  (see below), and the node
  is left with no file for the actor or with the new one unmarked. Either
  way the next restore starts again from a fresh listing and reads the
  bucket: a node uses a local file as it is only after checking it
  against the bucket's history. The request that waited gets a 503 with `Retry-After`, as for a
  bucket that does not answer (a history that cannot be restored without
  losing data stays an error, 500), the node gives the actor up so
  another may try, and
  `wasmkeep_restore_failures_total` counts it
  ([monitoring](monitoring.md)).
- `storage.delete-self` is recorded in the bucket, so a deleted actor stays
  deleted wherever it runs next. Like a plain `exec`, it is replicated when
  the event ends: if replication fails at that moment, the delete can be
  lost. `storage.delete-self-durable` is the durable one: it returns only
  once the bucket holds the delete, or an error (`internal`: not known to
  be durable; the actor is then restored from what the bucket holds), and
  storage calls after it in the same event are refused. Once the delete
  is recorded, the actor's history in the bucket is erased (see
  [History in the bucket](#history-in-the-bucket)). An operator deletes
  an actor with `wasmkeep actor delete` ([Deleting one actor](cluster-operations.md#deleting-one-actor)).
- Inside a transaction, `exec-durable` takes only the `COMMIT`: it returns
  once the whole transaction is in the bucket (in a `gated` class, once it
  is committed on the node). Any other statement there is
  refused before it runs, since nothing is durable before `COMMIT`.
- Pending alarms are listed in the bucket (`alarms/`, by due time). Every
  node reads the overdue part of that list every 10 s and fires alarms
  overdue by more than a lease period plus grace, so an alarm whose node
  died still fires ([ADR 0009](adr/0009-alarms-in-a-cluster.md)).
- When a node rebuilds a database from the bucket, the local file it
  replaces is kept as `<name>.db.replaced.<n>` rather than deleted (`n` is
  the time in milliseconds), unless the bucket holds exactly that point of
  the actor's history, with the same checksum (an earlier holder's file of
  an actor that moved on): such a file holds nothing the bucket does not
  hold, and is removed. The bucket is asked with one small read. A file
  with no record of its bucket position, one changed since, or one at a
  position the bucket no longer lists or never built on is kept. A copy
  never replaces another, and the node logs its path. They stay until the
  actor is deleted, which removes them all with a warning naming each, or
  until an operator removes them.

### Unused local copies

After an actor sleeps or moves, its database stays on the node, so that
the next wake there needs no download. A node removes such a copy once
nobody has used it for seven days. A wake that only reads counts as a
use once the actor sleeps again, and a restart of the node changes nothing.

Set the time with `--local-copy-retention-secs`, or
`[process] local-copy-retention-secs` in the
[node file](reference/node-file.md) if you use one: 3600 seconds at least,
or `never`.
When free space falls below the readiness limit (1 GiB or 5% of the disk,
whichever is less), the node keeps unused copies for one hour, except
with `never`.

A copy goes only if the bucket holds exactly the same data now:

- the actor's ownership record names the copy's position and checksum,
  and no other node may still hold writes of it;
- the actor's history in the bucket is complete and ends there;
- the file is what its replication sidecar says, with nothing in its
  write-ahead log.

In any doubt the file stays. So these copies stay on the disk:

- the copy of an actor that was written on another node since. The next
  wake here replaces it;
- a file changed after its last upload, or without a sidecar;
- one beside [a copy that a restore set aside](#copies-a-restore-set-aside);
- one written before this node used this bucket and prefix;
- the file of an actor whose long name was shortened with a hash.

`wasmkeep_local_copies_not_in_use_bytes` counts all of them, and
`wasmkeep_local_reclaimed_bytes_total{reason="unused"}` what was freed
([Local copies not in use](monitoring.md#local-copies-not-in-use)).

Every ten minutes a node looks at up to 1,000 files of each app. One that
is old enough costs a read of its ownership record, at most once a day while
it stays. One that goes also costs a listing of the actor's history and six
small reads, and in an encrypted app a read of the first bytes of each
object that a restore would need. No history is downloaded.

### Copies a restore set aside

A `<name>.db.replaced` or `<name>.db.replaced.<n>` in a node's data
directory is an older database of that actor, whole. No node reads it again.
An actor returning after the bucket's
[history retention](#history-in-the-bucket) (one hour by default) leaves
one: the node can no longer tell that the bucket had all of it. The copies
already there stay. In an encrypted app, a copy is also left if the bucket's
object at that point is larger than 8 MiB.

If a copy has no `-wal`, look at the copy with the next number too before you
recover data from it. If there are two, the first can lack the
latest writes. Check the second copy with its `-wal` before choosing one.

Each node counts them, and the bytes they take, as `wasmkeep_local_copies`
and `wasmkeep_local_copies_bytes` ([monitoring](monitoring.md)). To count
them on its disk:

```bash
find "$DATA_DIR/state" -type f -regextype posix-extended \
  -regex '.*\.db\.replaced(\.[0-9]+)?(-wal|-shm)?' -printf '%s\n' |
  awk '{ n++; b += $1 } END { print n+0, "files,", b+0, "bytes" }'
```

**Keep a copy, or move it out of the data directory, if one of these is
true.** It may then be the only place some writes exist:

- `wasmkeep actor accept-loss` was run for the actor
  ([an actor that waits for its witness](cluster-operations.md#an-actor-that-waits-for-its-witness));
- the bucket was restored, rolled back or replaced since the copy was last
  written, or the node was given another bucket or prefix;
- the database is from before the node joined the cluster, or was changed
  by something other than WasmKeep;
- the actor misses data that it should have.

**Otherwise it is not needed.** To make sure for one actor, compare a table
that only grows with what the actor has now: `sqlite3 -readonly` opens the
copy, and [`wasmkeep actor sql`](reference/cli.md#wasmkeep-actor-sql)
reads the actor from the bucket.

Removing copies is safe while the node runs. This removes those last written
more than 30 days ago, with their `-wal` and `-shm`, and nothing else (a
plain `*.db.replaced*` could match the live database of an actor with such a
name):

```bash
find "$DATA_DIR/state" -type f -regextype posix-extended \
  -regex '.*\.db\.replaced(\.[0-9]+)?(-wal|-shm)?' -mtime +30 -print -delete
```

**Existing data does not join a cluster**. If an app was served without a
cluster (`serve --project`, a component or `--actor` alone, `--app` without `--node-id`),
its data is in no bucket, and a start with `--node-id` over that data directory is
refused. It names the directory and changes nothing in it. Go on without the cluster, or
give the node another `--data-dir`: the app then begins with what the bucket has
([start with a bucket](deploy/single-node.md#5-start-with-a-bucket)). If a cluster's
node was started once without its cluster, move the directory that the refusal names out of
the data directory: the node restores its actors from the bucket, without what was written
alone. A database replaced by
mistake can be recovered from `.replaced` (or a numbered `.replaced.<n>`), until the actor
is deleted, so copy it elsewhere before then.

## Try it locally

Any S3-compatible store with conditional writes works. Each node proves
it at start, before it writes or takes anything: on a throwaway object
under `probe/`, a create over an existing object and a replace with a
stale version must both be refused. A store that accepts them (it
ignores the conditions) would let two nodes own one actor, so the node
logs why, stays not ready and `wasmkeep serve` exits. A bucket that does
not answer yet is tried again, as at any start. Cloudflare R2 and
OVHcloud Object Storage pass it (tested); AWS S3 and MinIO document both
conditions. The bucket's listings must also be strongly consistent
after a write: a node that takes an actor over plans its restore from one
listing of the actor's history, at once after a voluntary hand-over, so a
segment the listing omits would restore an older head and fork the
history. `wasmkeep cluster diagnose --bucket s3://BUCKET` checks the rest of
what a cluster needs from a bucket (listings, deletes, large objects,
last-modified times, the clock) under a scratch prefix it deletes
afterwards, and says whether these checks observed the required
behaviour; it samples the bucket, it does not prove it safe
([buckets](deploy/buckets.md)). For a quick local try,
[moto](https://github.com/getmoto/moto)'s S3 server is enough (it keeps
everything in memory):

```bash
pip install "moto[server]" && moto_server -p 5055 &
curl -X PUT -H "Content-Length: 0" http://127.0.0.1:5055/wasmkeep-demo

export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
  AWS_REGION=us-east-1 AWS_ENDPOINT=http://127.0.0.1:5055 AWS_ALLOW_HTTP=true
W=examples/counter/target/wasm32-wasip2/release/counter.wasm

wasmkeep serve --actor counter=$W --data-dir .wasmkeep/a --listen 127.0.0.1:8081 \
  --node-id a --advertise http://127.0.0.1:8081 --bucket s3://wasmkeep-demo \
  --cluster-listen 127.0.0.1:7481 --cluster-advertise https://127.0.0.1:7481 &
wasmkeep serve --actor counter=$W --data-dir .wasmkeep/b --listen 127.0.0.1:8082 \
  --node-id b --advertise http://127.0.0.1:8082 --bucket s3://wasmkeep-demo \
  --cluster-listen 127.0.0.1:7482 --cluster-advertise https://127.0.0.1:7482 &
```

```bash
curl -i -X POST localhost:8081/actor/counter/alice   # 1, x-wasmkeep-node: a
curl -i -X POST localhost:8082/actor/counter/alice   # 2, forwarded to a
```

## Flags

| Flag | Meaning |
| --- | --- |
| `--node-id` | This node's id, `[a-z0-9-]`, unique in the cluster (see below) |
| `--advertise` | URL the other nodes use to reach this one |
| `--bucket` | `s3://BUCKET[/PREFIX]`; several clusters can share a bucket under different prefixes |
| `--cluster-listen` | Address of the cluster listener, e.g. `0.0.0.0:7443`: the port other nodes use, with mutual TLS (see below). Needed unless `--cluster-plaintext accept`; give it with `--cluster-advertise` |
| `--cluster-advertise` | `https://HOST:PORT` the other nodes reach the cluster listener at |
| `--cluster-plaintext` | `refuse` (default) or `accept`: whether plain HTTP between nodes is still used (see below). With `refuse`, a node needs `--cluster-listen` |
| `--failover-wait-secs` | How long a `GET` or `HEAD` without a body, or a WebSocket upgrade, for an actor whose node died or is stopping is kept until another node took the actor over, instead of a 503 at once; default 25 (from the lease timing), 0 turns it off (see "When a node dies: what a caller sees") |
| `--local-copy-retention-secs` | Keep [unused local copies](#unused-local-copies) for this many seconds (default 604800, minimum 3600) or `never` reclaim them. |
| `--history-retention-secs` | How long old actor history stays in the bucket before garbage collection may delete it; default 3600, 0 allowed (see "History in the bucket") |
| `--no-idle-sweep` | Disable the recovery sweep over released ownership records; `[process] idle-sweep = false` says the same. On by default, with one node per app listing every 30 minutes, ±10% jitter. App-wide: set this switch on every node serving the app, or on none; peers still defer to a disabled elected sweeper. |
| `--no-idle-compaction` | Never take a snapshot at the head when an actor hibernates, nor run the idle pass a retention window later ([ADR 0042](adr/0042-compacting-an-idle-actors-history.md), see "History in the bucket"); on by default; `[process] idle-compaction = false` in a node file says the same. App-wide: set this switch on every node serving the app, or on none; peers still defer to a disabled elected sweeper. |
| `--ended-record-age-secs` | How long the ownership record of an ended actor (deleted, or never written) stays unwritten before it is removed with its last history ([ADR 0054](adr/0054-ownership-records-that-are-removed.md), see "History in the bucket"); default 86400, at least 7200. Under `existing` access a deleted name is unknown again after it |
| `--no-lease-removal` | Never remove released node leases (see "How it works"); by default the lowest-id live node of the app removes them a day after their release; `[process] lease-removal = false` in a node file says the same |
| `--secrets-key FILE` | With `--app`: the key the app's secrets are sealed with (`wasmkeep secrets new-key`); given twice during a key change (see "Secrets in the bucket") |
| `--no-placement` | Never send a wake-up of an actor nobody holds to a lighter node, nor receive one ([ADR 0041](adr/0041-placement-at-wake-up.md)): the node keeps every actor it wakes and does not announce `place`. Placement is on by default; `[process] placement = false` in a node file says the same |
| `--no-alarms` | Never fire an actor's alarms on this node and sweep none from the bucket's index; requests are still served and the alarms stay pending for a node without the flag. For a node on a restored copy (see [backup and restore](deploy/backup-and-restore.md)). The node logs once at start that alarms are off |
| `--no-secrets` | With `--app`: run without the app's secrets from the bucket (`--env` only); without it and without a key, a node refuses to start once the app has secrets |

**Node ids must be unique.** A node may take back its own lease at once
(that is how a restarted node recovers its actors quickly), so two processes
sharing an id would be treated as one node and could both run the same
actor. A node therefore checks its id when it starts, before its first
heartbeat and before any lease. It reads `nodes/<id>` every half period for
the lease's ttl plus grace (15 s by default), the time any other
node waits before taking a dead node's actors, even when there is no such
object (a process whose object was deleted while it ran is given time to
show itself). A process still running rewrites it: the new one then exits
with an error naming the other's address, having taken no actor. A peer's
fence or the old process's own release of it does not count as running:
that process lapsed once the object's last live write is those 15 s old,
and the new one goes on then. An object it cannot read is watched for those 15 s too. Unchanged until
the end: the previous process is gone, and the new one writes its first
heartbeat, conditioned on the version it read last. So:

- A first start, or a restart while the previous heartbeat is still live,
  waits those 15 s before `wasmkeep serve` listens (it logs "checking that
  no other process runs with this node id").
- **A restart after a clean stop waits for nothing** when the node that
  stopped wrote in its lease that nothing it sent can still reach the bucket. If it
  could not say so (an actor or an upload that did not end in time, a request to
  the bucket that got no answer in the last 40 s), or after
  a peer's fence, the next one waits until that lease's last write is 15 s old.
- A restart while the old process still runs, or still finishes its
  graceful shutdown, waits 5 s for it to leave the data directory and is then
  refused: let the service manager retry it. A process locks its app's part of the
  data directory (`.locks/`) as long as it lives. On a file system without locks the
  node says so, and always waits the 15 s. Do not share a data directory between
  machines: NFS mounted with `nolock` gives each of them the lock. A server without a
  cluster takes the same lock, and `wasmkeep dev` too.
- If the bucket cannot be read, the node keeps retrying and does not
  start serving.
- Two processes started within a moment of each other can both pass the
  check, but only one of their first writes can land: each is conditioned
  on the object the check read last. The other process's write fails; if
  it was already running, its next write fails the same way. That one
  drops its leases at once, takes no new lease, stops heartbeating, and
  `wasmkeep serve` shuts down and exits with an error; the other goes on.
  The listing of the heartbeats still catches a heartbeat with another
  token. Until then both may run the same actor, so still start a
  node only once the previous process with its id has stopped.
- Deleting a running node's heartbeat makes that node exit at its next
  write, for the same reason.
- `wasmkeep serve` exits with an error when its node id is refused at
  start too. A service manager that
  restarts it at once (`Restart=always`, a Kubernetes rollout bringing a
  new pod up before the old one stops, both with one fixed `--node-id`)
  retries until the other process has stopped.

When replacing a node, stop the old process before starting the new one
with the same id.

**WebSockets.** A client may open a socket on any node: a node that does
not own the actor relays the upgrade to the owner and joins the two
connections, so everyone in a room shares one actor wherever they connected.
If the actor later moves, its sockets close with code 1012; clients
reconnect. A room that hibernates with sockets open keeps them, and keeps
its ownership record naming its node
([ADR 0024](adr/0024-socket-home.md)): a request, a call (from a front,
say) or an upgrade that reaches the room through another node is relayed
to that node and wakes the room there, so its clients stay connected. The
record is released when the room's last socket there closes, so the room's
next event may then wake it anywhere. A room parked like this stays on its
node until then (a move or a drain closes its sockets, below); if its node
dies, the room is free once the node is fenced, typically 15 to about
16 s after its last heartbeat with the defaults, like any actor of that node. If the record changes behind the
node's back anyway (a fault), the sockets close with 1012 when one of them next sends a message,
or at the node's owner sweep (once a minute), so a client that only
listens is closed too, a minute later at most (ten minutes for a room the
node had parked). Sockets also close with 1012 when their node drains and
another node can take its actors ([Draining a node](cluster-operations.md#draining-a-node)), and when
its lease runs out (no write reached
the bucket for ttl minus safety, 8 s with the defaults): before any other
node can take its actors, and without waiting for the bucket to answer
again. A socket closed because its node lost the actor gets no
`on-websocket-close` there; a room keeping a list of who is in it should
rebuild it from `connections()`. Such a close can reach every client of
a node at once (a lease that runs out closes them all): clients should
reconnect after a random delay on 1012, backing off on each failure, so
they do not all reconnect in the same instant. A client that does not
answer a close within 5 s is dropped. If the owner does not answer the
upgrade, the client gets a
503 and may open the socket again; over mutual TLS between nodes, that 503
can take up to four heartbeat periods (12 s with the defaults) when the
owner refuses the relaying node's certificate (see "A caller its peer
briefly stopped trusting" below).

**Sockets through the front.** A front on any node can hand a client's
WebSocket to a room ([ADR 0027](adr/0027-sockets-through-the-front.md)).
When the room is owned by another node (or parked there with its sockets),
the front's node relays the upgrade to it **signed**, as a call between
nodes is: the front's caller value and the upgrade mark are among the
signed headers, and each relay is accepted once. The owner opens the
socket as the front's, so an `internal` room accepts it, and the socket
lives there, under the socket home rules above. An unsigned upgrade,
whatever headers it carries, is a client's: an `internal` room refuses
it.

**Calls between nodes.** `actors.call` reaches an actor wherever it runs.
Nodes prove to each other that a call comes from the cluster with a
signature: HMAC-SHA256, keyed with a random secret the first node stores at
`cluster/secret` in the bucket, over the node the call is for, the method,
path, body, calling actor, chain of waiting actors, the calling node's app,
a timestamp and a nonce
unique to each send (valid for a minute, and accepted once). Only a signed call's
caller (`x-wasmkeep-caller`, and `x-wasmkeep-caller-incarnation` between nodes) and chain are believed, so a client cannot pass
for an actor or reach an `internal` class, and a call cycle across nodes is
refused instead of deadlocking. The secret itself never travels; a malformed
one in the bucket stops calls between nodes rather than weakening them.

**The app on every hop.** A forwarded request, a relayed WebSocket upgrade
and a call between nodes name the sending node's app in
`x-wasmkeep-app: tenant/app` (signed on calls). A node refuses a hop for
an app it does not serve before reading it: 503, `Retry-After: 1`, "not
this app's node"; the actor does not run. Nodes started without `--app`
run as the implicit app `default/default`. A client's header is never
believed or passed on: it is removed from what clients send to actors and
from what actors send, and never reaches an actor
([ADR 0022](adr/0022-app-owned-state-and-the-one-time-migration.md)).

Credentials, region and endpoint come from the standard `AWS_*` environment
variables.

**Encryption between nodes.** Nodes talk to each other over mutual TLS,
on a cluster listener every node needs: a node started with `--node-id`
and without one refuses to start, unless given `--cluster-plaintext
accept`. In that mode, nodes without a listener talk over plain HTTP: a
call between actors is signed, its body included, but nothing is
encrypted and responses are not signed. Keep such nodes on a private
network (a node warns at start when `--advertise` is a public address).
A cluster listener on every node:

```bash
wasmkeep serve ... --node-id a --advertise http://10.0.0.11:8080 \
  --cluster-listen 0.0.0.0:7443 --cluster-advertise https://10.0.0.11:7443
```

Forwarded requests, relayed WebSockets and `actors.call` between two nodes
that both have one then travel over mutual TLS 1.3 on that port, in both
directions. There is nothing to provision: each node makes a key and a
self-signed certificate in memory at start (a restart is a new key) and
publishes the certificate's fingerprint in its heartbeat; a node accepts a
peer only if the peer's certificate matches a live heartbeat in the bucket
([ADR 0011](adr/0011-node-to-node-mtls.md)). So whoever can write the
bucket controls the cluster, as with the call secret.

- Both flags go together, and only with `--node-id`; `--cluster-advertise`
  must be `https://`. The cluster port serves actor paths and the health
  and readiness checks, nothing else, and only to other nodes.
- **Firewall:** only the other nodes need to reach the cluster port; do not
  expose it to clients or put it behind the load balancer. `--listen`
  still serves clients as before.
- A node with a listener reports not ready (`/_wasmkeep/ready`) for a few
  seconds after start, until its fingerprint has been published long
  enough for peers to have seen it.
- Rolling it out on a cluster that ran in `accept` mode: restart nodes
  one at a time with the flags, keeping `--cluster-plaintext accept`.
  Nodes reach peers that have a listener over TLS and the others over
  plain HTTP, and still accept plain signed calls on `--listen`, so a
  mixed cluster keeps working. A peer that publishes a TLS address is
  reached over TLS or not at all (a 503 the caller retries), never in
  plain text after a TLS failure. Until every node refuses plain HTTP
  (below), keep the public port's node traffic private too.
- **Refusing plain HTTP** (`--cluster-plaintext refuse`, the default): a node's call
  then counts only on the cluster port. A signed call arriving on
  `--listen` is treated as a client's (access rules apply, no calling
  actor, `internal` classes refused; a take or an alarm hand-off, which
  only a verified node call may carry, gets a 503), and peers without a cluster
  listener are not used: requests and WebSockets for actors they own get
  a 503 from this node and `actors.call` to them fails (it logs which
  peers it skips, once a minute). Clients are served on `--listen` as
  before. A refusing node next to plain peers still reports ready
  (`/_wasmkeep/ready`): the load balancer will not take it out, so do not
  get into that state (below).
- **Moving a cluster from accept to refuse**: first give every node a
  cluster listener (restart them one at a time with the two flags and
  `--cluster-plaintext accept`, and check with
  [`wasmkeep cluster status`](cluster-operations.md#checking-a-cluster) that every live node
  shows a cluster address and a pin, and no warning about plain nodes: no
  node may still be plain). Then restart them one at a time again,
  without `--cluster-plaintext accept`. Doing it the other way round
  breaks the cluster while it is mixed: a refusing node cannot reach a
  plain node's actors (503), and a plain node's calls to it count as a
  client's (`internal` classes refuse them, callees see no caller). Going
  back is the reverse: add `accept` everywhere before removing a
  listener.
- The cluster port has its own connection cap (1,024, less when the
  open-files limit is low; its share is counted before the client
  connections and resident actors are sized).
- **What it costs:** on a pooled connection, TLS adds about 9 to 12 µs to a
  forwarded request and 15 to 21 µs to an `actors.call` between nodes, on top
  of a hop of about 40 µs over loopback
  ([measured](benchmarks.md#between-nodes-plain-http-against-mutual-tls)).
  Connections between nodes are kept alive, so full handshakes are rare.
- **How fast a removed node loses access:** revoke a node's process with
  `wasmkeep cluster fence <node> --bucket ...` (ADR 0020): it stops at its
  next heartbeat write, and its actors are free 15 s after its last write.
  If its heartbeat was deleted, the fence is created and dated 40 s
  ahead (later, by the bucket's time, if this machine's clock is behind),
  so a create that lands late frees nothing early: its actors are free
  15 s after that date, and a process of that node id starting over it
  writes its first heartbeat only once that date plus twice the allowed
  clock skew (2 s with the defaults) has passed on its clock, and logs
  that wait.
  A service manager that restarts it brings it back as a new process; to
  remove a machine, stop and disable its service too, and rotate its
  bucket credentials ([security](security.md#layers), "Revocation"). A
  node stops trusting a peer whose heartbeat is fenced, released, deleted
  or names a new key at its next read of
  the heartbeats (one per heartbeat, 3 s by default), and one whose
  heartbeat stops at its expiry: three heartbeat periods plus the allowed
  clock skew, 10 s with the defaults, also when the node cannot list the
  bucket. Relayed WebSockets are cut within 500 ms after that
  ([security](security.md#layers), "Revocation"; timed in
  `crates/wasmkeep-server/tests/revocation.rs`).
- **A caller its peer briefly stopped trusting:** if a peer refuses a
  node's certificate at the handshake (it saw that node's heartbeat
  expire, as a slow bucket write can make it), an `actors.call` is sent
  once more after the caller's next heartbeat reached the bucket and two
  more periods passed (12 s at most with the defaults; it is not sent
  again if that heartbeat does not land within two periods); the peer
  never read the first one. Then it fails with "refused this node's certificate". A
  relayed WebSocket upgrade, which has no body, is sent once more the
  same way, the client waiting meanwhile; if it is refused again, or the
  heartbeat does not land, the client gets a 503 asking it to retry. A
  forwarded request gets that 503 at once: its body is not kept. A call
  or an upgrade that came back unsent on a new TLS connection to the
  peer is treated as one refused at the handshake (a refusal can close
  the connection before the request is written; whatever closed it, the
  peer read nothing). A take (a move of a spread actor, or a socket
  asking its home to take one) refused at the handshake is sent again,
  newly signed, as one answered `503` is: every 250 ms for 2 s. If the
  peer refuses it throughout, the move ends `busy` and the peer is left
  out of moves and cold sockets for a heartbeat horizon, but it is not
  suspected: it is alive, and not ready yet. Nothing else is sent again: not a request whose
  connection could not be opened, and not one written into a connection
  that then failed, which the peer may have read.

  The price is the client's wait when the peer keeps refusing. The
  upgrade's 503 then comes after up to four heartbeat periods if the
  heartbeat lands and the second try is refused too (12 s at most with
  the default 3 s period, 9 s or less when the next heartbeat lands on
  time: up to one period for it, then two), and after two periods (6 s)
  if the heartbeat does not land; a call waits as long for its failure.
  Answering at once would be faster in that case only: a peer that
  refuses a live node does so for a moment, and then the wait ends in
  the open socket or the call's answer, where a 503 at once would leave
  the client to open the socket again and fail the call. A client that
  gives up on a WebSocket handshake sooner than that sees its own
  timeout instead.

An upgrade of WasmKeep itself is another matter:
[Upgrading WasmKeep](cluster-upgrades.md#upgrading-wasmkeep). One that
changes the format of signed calls upgrades every node together.

## Deploying, operating and upgrading

The rest of this guide is on three pages:
[Deploying to a cluster](cluster-deploying.md),
[Checking and operating a cluster](cluster-operations.md) and
[Upgrading WasmKeep](cluster-upgrades.md). The sections that were on this
page keep their anchors here:

| Section | Now on |
| --- | --- |
| <a id="deploying"></a>Deploying | [Deploying to a cluster](cluster-deploying.md#deploying) |
| <a id="deploying-static-assets"></a>Deploying static assets | [Deploying to a cluster](cluster-deploying.md#deploying-static-assets) |
| <a id="deploying-the-front"></a>Deploying the front | [Deploying to a cluster](cluster-deploying.md#deploying-the-front) |
| <a id="access-rules-and-configuration"></a>Access rules and configuration | [Deploying to a cluster](cluster-deploying.md#access-rules-and-configuration) |
| <a id="secrets-in-the-bucket"></a>Secrets in the bucket | [Deploying to a cluster](cluster-deploying.md#secrets-in-the-bucket) |
| <a id="checking-a-cluster"></a>Checking a cluster | [Checking and operating a cluster](cluster-operations.md#checking-a-cluster) |
| <a id="verifying-a-bucket"></a>Verifying a bucket | [Checking and operating a cluster](cluster-operations.md#verifying-a-bucket) |
| <a id="draining-a-node"></a>Draining a node | [Checking and operating a cluster](cluster-operations.md#draining-a-node) |
| <a id="moving-one-actor"></a>Moving one actor | [Checking and operating a cluster](cluster-operations.md#moving-one-actor) |
| <a id="seeing-where-an-actor-runs"></a>Seeing where an actor runs | [Checking and operating a cluster](cluster-operations.md#seeing-where-an-actor-runs) |
| <a id="deleting-one-actor"></a>Deleting one actor | [Checking and operating a cluster](cluster-operations.md#deleting-one-actor) |
| <a id="idle-expiry"></a>Idle expiry | [Checking and operating a cluster](cluster-operations.md#idle-expiry) |
| <a id="deleting-an-app"></a>Deleting an app | [Checking and operating a cluster](cluster-operations.md#deleting-an-app) |
| <a id="versions-the-upgrade-floor-and-finalize"></a>Versions, the upgrade floor and `finalize` | [Upgrading WasmKeep](cluster-upgrades.md#versions-the-upgrade-floor-and-finalize) |
| <a id="rolling-upgrades-and-new-storage-functions"></a>Rolling upgrades and new storage functions | [Upgrading WasmKeep](cluster-upgrades.md#rolling-upgrades-and-new-storage-functions) |
| <a id="the-recorded-head-ownership-format"></a>The recorded-head ownership format | [Upgrading WasmKeep](cluster-upgrades.md#the-recorded-head-ownership-format) |

## Upgrading WasmKeep

Follow [Upgrading WasmKeep](cluster-upgrades.md) for the `wasmkeep` binary.
From the last patch of 0.28, upgrade one node at a time. From an older
version, stop every node and retire every old command before the first new
start. Each app with state or registered nodes needs a floor of at least
0.19 for the jump. Then finalize.

## Several apps in one process

One process can serve several apps behind one public, one
cluster and one metrics port: the [node file](reference/node-file.md)
lists them. Each app keeps its own node id, lease, state and restarts; the
process shares its listeners, its certificate (named for `[process] id`),
its engine and its budgets. `wasmkeep cluster status` groups node ids by
process, and `wasmkeep cluster drain --process ID` drains them all.

## History in the bucket

Every write an actor commits becomes an object in the bucket, and every 64
writes its owner adds a snapshot (tried again later when its upload fails,
see [Replication](#replication)). After such a snapshot, the owner deletes
the history it makes unnecessary: older writes and snapshots, and uploads
of earlier owners that no restore would use
([ADR 0012](adr/0012-bucket-garbage-collection.md)). It keeps what a
restore needs and anything younger than `--history-retention-secs`
(default 3600, one hour; 0 deletes as soon as the rule allows), so a bug
can be noticed before history is gone. The window compares the bucket's
timestamps with the node's clock: a node whose clock runs ahead shortens
it by that much (safety does not depend on it). Deleting an actor erases
its history right away, whatever the window: two small objects remain, so
it is still known to exist until its record is removed (below). If the bucket refuses, the erasure is retried
a few times while the node holds the actor; after that the history stays
until the actor writes again, counted by
`wasmkeep_history_collect_failures_total`. Collection runs in the
background, never delays a write, and stops if the node loses the actor's
lease; deleted objects are counted by `wasmkeep_history_collected_total`
([monitoring](monitoring.md)). An actor that stops writing is compacted
([ADR 0042](adr/0042-compacting-an-idle-actors-history.md)), in two steps:

- **At hibernation.** When an actor hibernates or is evicted, the node
  that wrote its last write first uploads a snapshot there (after 8 writes
  since the last snapshot, or one for a database of 256 KiB or less, never
  above 64 MiB), so the next restore reads one object, and collects below
  it as after a periodic snapshot, honouring the retention window. An
  actor that writes a little at each wake therefore keeps its last
  snapshot, the write under it and what the window keeps.
- **One window later, the idle pass.** The node remembers each actor it
  released after writing, in memory (at most 100,000; a full queue
  refuses new actors, counted by `wasmkeep_idle_passes_dropped_total`).
  Once the window and the clocks' skew bound have passed, it takes the
  actor's record again, only if it is still the one its release wrote,
  without running the actor's code or restoring it, lists its history
  once, deletes what the window kept below the snapshot at the head, and
  releases it. The actor then holds two objects: that snapshot and the
  write at the head. Up to 4 passes run at once per node and app, a new
  one starting as soon as one ends; a pass deletes for at most 5 s, and
  stops as soon as a request for the actor waits behind it or the node
  begins draining. A pass stopped at its 5 s leaves the rest to another
  pass 5 s later, on the record its own release wrote, and so on until
  the history is compact (up to 1,000 passes, given up after 3 in a row
  that delete nothing): a large history takes one of the 4 at a time,
  behind every other pass due. A wake, a move or an expiry in between changed the
  record, and the pass is dropped; so is one on a draining node, of an
  app deleted, restoring or recreated since the node started, or of a
  class with `expire-after-idle` (the pass's rewrites would restart its
  idle clock). A node at its resident limit, behind the deployed version
  or not hearing from the bucket tries again a few seconds later, a few
  times. Counted by `wasmkeep_idle_compactions_total{outcome}`, its
  deletes by `wasmkeep_history_collected_total`.

A sweep recovers lost **first passes** from ownership records that still
name nobody at the writer's generation. The app's lowest-id live node lists `owners/` every 30 minutes, ±10% jitter,
first after 30 minutes, streaming the listing: it keeps only the 1,000
oldest records it may judge, not the listing. It judges at most 1,000 records older than
retention + skew + 10 minutes, in circular oldest-first order, four at once, and queues at
most 500. A full queue or a busy pass can be recovered next round.
A cursor on `(last_modified, key)` wraps so repeaters cannot monopolize
the judgment budget. Records judged held, compact or undecodable are cached by key and ETag
(up to 200,000); unchanged ones need no further GET or actor LIST.
`--no-idle-sweep` disables recovery alone. With R records, its nominal
steady-state added cost is 2 × ceil(R/1000) LIST/hour (two for a nonempty
app with up to 1,000 records), plus initial and changed-record judgments.
The cache evicts records no longer listed at that ETag; records beyond its
200,000-entry cap are revisited, so larger apps cannot assume a LIST-only
total. Every LIST and GET (including its body) has the lease-attempt timeout.
Both idle switches are app-wide: set each on every node serving the app,
or on none; peers still defer to a disabled elected sweeper.

What stays uncompacted: a read-only wake that raised the record beyond
the writer's generation, a record naming a dead holder (including a node
killed during a pass), and a pass or continuation chain interrupted after
acquisition once its memory is gone or its three fruitless passes are
spent. A clean stop takes no idle snapshot. These cases still need a
later write and rest; durable recovery of them needs a separate record
format decision. A release that landed with its reply lost is recovered
when the record is still the writer's release.
`--no-idle-compaction` disables snapshots, passes and recovery.
Late uploads of
earlier owners that land after a pass stay until the next pass. Old
deploy versions are removed by `wasmkeep deploy` (see
[Deploying](cluster-deploying.md#deploying)).

**Ended actors go** ([ADR 0054](adr/0054-ownership-records-that-are-removed.md)). A deleted actor, or one acquired and
never written, keeps its ownership record and its last two objects only
until the record has not been written for `--ended-record-age-secs`
(86400, a day, by default; 7200 at least). The release of a delete's
hold writes an empty entry under `state/<tenant>/<app>/ended/`; every
pass period the app's collecting node (the lowest-id live node) lists that index, each class from a cursor of its own (ten
pages a class at most), takes the classes in turn, and starts up to
1,000 removals, from four to 16 at once as many are due and the node has
resident room to spare. A pass cut short while it removed is followed by
the next at once, so a backlog is worked with no pause until every class
was listed to its end since the last one; a record read
too young to be due is not read again before it can be. Once the
generation floor is above 0, each round of up to 64 actors raises it
once, before its removals.
A removal takes the record under a
hold, only as listed and naming nobody, restores the actor and checks
that its database is a delete's own (or empty) with nothing written
since, that nothing older than the delete is left, that it has no alarm
and no delete or move request pending; then it raises the app's
generation floor to its hold's generation, writes the mark
`wasmkeep-owner-removed 1` over the record, deletes the history (only
keys at or below that generation), deletes the mark, then the entry.
Each request is sent only while the node's lease is valid and the app is
not deleted. A removal stopped after its mark is finished by the next
acquisition or pass that meets the mark once it is 51 s old (its
delete's deadline, plus the 40 s a request may still land after it was
sent, plus the skew, at the defaults), after claiming it; until then a
request for the actor answers 503. Idle
expiry removes a deleted actor it visits the same way, and takes no
actor that has an entry. Afterwards the name is unknown again under
`existing` access, and a new actor of that name starts above every
generation the removed one had. Counted by
`wasmkeep_records_removed_total{by}`.
