# Socket admission options

`wasmkeep serve` accepts these options:

| Option | Requested default | Meaning |
| --- | --- | --- |
| `--max-sockets-per-actor N` | 1,000 | Opening, active and closing sockets belonging to one actor on its owner. |
| `--max-sockets-per-app N` | Node cap | Sessions belonging to this app; set below the node cap for per-app isolation. |
| `--max-sockets-per-node N` | 50,000 | Sessions on this process, including sessions it relays to another owner. |
| `--max-queued-bytes-per-node N` | 1 GiB | Bytes all of this process's sockets may hold queued toward their clients. |
| `--max-queued-bytes-per-client N` | an eighth of the app's | Bytes the sockets of one client address may hold queued toward their clients; 0 turns this ceiling off (behind a load balancer, see [queued bytes](#queued-bytes)). |
| `--max-channels-per-socket N` | 32 | Channels one channel socket may carry, pending and closing ones included; at most 256; 0 turns channels off ([ADR 0050](../adr/0050-channels-several-actors-over-one-websocket.md)). |
| `--max-channel-bytes-per-socket N` | 16 MiB | Bytes one channel socket may hold queued toward its client, shared by its channels. |

Zero refuses every WebSocket at that scope, except for
`--max-queued-bytes-per-client`, where it removes that ceiling. These are
concurrent session limits, not request rates. An upgrade over capacity receives HTTP 503 with
`Retry-After: 5`; a slot is reserved before 101 or an outbound relay connection.
Closing sockets retain their slot through transport and close-event cleanup.
Failover-held upgrades reserve only after the hold ends and admission probes
complete. Relays allow 250 ms for the reverse stream after either direction
finishes, then release both transports and the ingress slot.
A local front hand-off uses one session, not two. A relay occupies one session
on each process involved. No protocol or bucket format changes are needed.

At startup the soft `RLIMIT_NOFILE` is raised toward the hard limit, up to
1,048,576. The resulting soft limit bounds an admission estimate. First, 512
descriptors for each app are set aside for its [connections](../connections.md),
and at most a quarter of what is above the reserve. From the rest:
256 reserved descriptors, one per public or cluster connection, three per
resident actor and two per socket session. Cluster connections receive at
most an eighth of the unreserved capacity (and at most 1,024); public
connections receive at most a quarter of the remainder. By default, actors
retain capacity alongside a minimum socket share of the smaller of the
requested sessions and a quarter of the remaining descriptors (two descriptors
per session). Actors keep their full request when it fits alongside that share;
sockets receive unused actor capacity. An explicit `--max-sockets-per-node`
shares the remainder between actors and sockets, reallocating unused shares.
Both HTTP and socket slots
are held during upgrade handover, so that transition is counted conservatively.
At very low limits, startup retains at least one requested public connection,
resident actor and cluster connection, with no socket capacity if none fits.
It logs a degraded-start warning when reserved headroom cannot be met;
raise the OS limit to restore capacity.

With the defaults, a soft limit of 65,536 admits about 25,500 sessions per
node (25,522 on a cluster node, 26,034 on a single node), not 50,000. The node
logs one INFO line with the effective number and no warning, since nothing was
asked for beyond the default. An explicit `--max-sockets-per-node` that does
not fit is a warning ("socket session capacity reduced by descriptor budget").
To admit more, raise `LimitNOFILE` (about two descriptors per session).

The startup log and [metrics](../monitoring.md#open-files) expose requested
and effective socket ceilings. The effective actor ceiling cannot exceed
the app or process ceiling. Outbound clients and bucket activity are not all
bounded by this calculation: it is an admission estimate, not a guarantee
against descriptor exhaustion. If the OS limit cannot be read, requested
limits remain in effect and startup logs a warning.

A process can serve several apps. Embedders hosting several `ActorService`s
must share one `SocketBudget` across their configurations; `SocketLimits`
adds an app ceiling beneath that shared process ceiling. Per-app isolation
requires `--max-sockets-per-app` (or `SocketLimits::per_app` for embedders)
set below the effective node cap. The default remains the requested node cap
(50,000 for embedders) for compatibility with single-app deployments; it
does not isolate apps from one another. Choose app ceilings so one app cannot
consume the whole node allowance.

## Channels

A channel socket ([ADR 0050](../adr/0050-channels-several-actors-over-one-websocket.md))
is one more session of the node and of the app, as a relay is, and each of
its channels is one more, from its subscribe until its cleanup is done
(pending, open, cancelled and closing channels all count). A channel to an
actor on this node is also an entry of the actor's sockets (it counts in
`--max-sockets-per-actor`); one to an actor on another node costs a session
there too, as every relay. So a client with *n* channels uses *n* + 1
sessions on its node, where *n* sockets used *n*: one client connection
can hold up to 33 sessions at the defaults (and run 4 fronts at once for
its subscribes), where a plain socket holds one. Lower
`--max-channels-per-socket` if that matters more than saving
connections. A subscribe past a ceiling is refused with `503`.

Per socket: `--max-channels-per-socket` channels (32), 4 subscribes in
flight (each holds a front slot until the front answers), one channel per
actor (`409`), and `--max-channel-bytes-per-socket` bytes (16 MiB) queued
toward the client. Each channel has a reserved share of those bytes (16 MiB
over 32: 512 KiB) that no other channel can take; past its share it takes
from what no existing channel reserves, up to the socket's 4 MiB. A
relayed channel's buffer on the socket's node holds at most 64 messages or
2 MiB, and a channel whose buffer overflows is closed (1013, `slow`). The
worst case for one channel socket at the defaults is 16 MiB queued toward
the client, plus one message per channel that held nothing, and for each
channel 64 KiB of its client's messages plus one. A socket with no
channel for 30 s is closed.

## Queued bytes

What an actor sends on a socket waits in that socket's queue until the
client reads it. Four ceilings bound those bytes, and a message that would
pass any of them is refused: the actor's `send` returns `backpressure`, as
it does for one slow client, and the message is not queued.

| Scope | Default | Set by |
| --- | --- | --- |
| One socket | 256 messages or 4 MiB | fixed |
| One client address (IPv4, or an IPv6 64-bit prefix) | an eighth of its app's bytes | `--max-queued-bytes-per-client` (0: none), the node file's `max-queued-bytes-per-client` |
| One app | its share of the process's bytes, in proportion to its socket sessions (`--max-sockets-per-app` of `--max-sockets-per-node`): the whole for one app, an equal part each when a process serves several apps with no socket ceiling of their own | `SocketLimits::queued_bytes_per_app` for embedders |
| The process | 1 GiB | `--max-queued-bytes-per-node`, the node file's `max-queued-bytes-per-node` |

Without the app and process ceilings, slow readers could make a node hold
4 MiB each: 4 GiB for one actor at 1,000 sockets, 195 GiB for an app at
50,000. With them, the node holds at most the process ceiling, and an app
whose session ceiling is a quarter of the node's holds at most a quarter
of the bytes. A full ceiling refuses every socket of that scope, a fast
reader's included, until bytes are written or dropped: a room's edge then
tells its slowest clients they are `behind` and closes them (4802,
[ADR 0040](../adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md)),
which gives their bytes back. A close, a ping and an empty message are
never refused. Bytes are given back when written, when a close discards
the queue, and when the socket goes.

So that one client cannot pin those ceilings for every other one, a client
address holds at most an eighth of its app's bytes (or
`--max-queued-bytes-per-client`), and a socket holding nothing
may always queue one message of up to 16 KiB past the client's, the app's
and the process's ceilings: a pinned node still sends each socket a
room's frame. The ceilings can be overshot by at most 16 KiB per session
that way. A socket's address is its connection's; a socket relayed by
another node is charged to the client address that node vouched for; a
channel to the address of its channel socket.

Behind a load balancer or a reverse proxy, every socket's address is the
balancer's (forwarded addresses are not trusted), so all its clients
share one client ceiling: an eighth of the app's bytes, 128 MiB at the
defaults, refused with `scope="client"` once full. Turn it off there with
`--max-queued-bytes-per-client 0` (`max-queued-bytes-per-client = 0` in
the node file): the app's and the process's ceilings and the 16 KiB a
socket holding nothing may always queue still apply, but one slow client
can then take the app's bytes from the others, until a room's edge closes
its slowest clients. A balancer with several addresses toward the nodes
gets one share per address; a value in bytes sets a share of that size.

`wasmkeep_socket_queued_bytes` and `wasmkeep_socket_queued_bytes_limit`
show the process's bytes and ceiling;
`wasmkeep_socket_queue_refused_total{scope}` counts the messages refused,
by the ceiling that refused them (see [monitoring](../monitoring.md)).

## Tuning examples

For a node intended to hold 10,000 sessions, with at most 2,000 on one actor:

```sh
# Also set LimitNOFILE=65536 in the service unit when using systemd.
ulimit -n 65536
wasmkeep serve --actor chat=chat.wasm \
  --max-sockets-per-actor 2000 --max-sockets-per-node 10000
```

To disable WebSocket admission while retaining HTTP actor requests:

```sh
wasmkeep serve --actor chat=chat.wasm --max-sockets-per-node 0
```

Raise caps only with memory and descriptor observations under the intended
workload. `bench/room.sh` sets the caps to its requested room size plus 1,000
slots for reconnect and close-cleanup overlap; override
with `ROOM_MAX_SOCKETS_PER_ACTOR` and `ROOM_MAX_SOCKETS_PER_NODE` to measure
clamping and refusal. `roomload sample` records requested/effective limits
and session usage alongside its existing FD and resident-memory samples.
No new room-size performance result is implied by these options.

## Room memory after clients leave

Socket caps also bound how many per-connection allocations can be live at
once. They are not RSS limits. The release CLI uses Rust's system allocator
(glibc on the GNU/Linux release target), with no mimalloc feature or global
allocator override. Freed allocations can remain in its arenas and be
reused without their pages leaving RSS. `[heap]` alone misses secondary
arenas, which are anonymous `mmap` regions.

The current socket configuration eagerly allocates a 128 KiB read buffer
per transport: 125 MiB of capacity at 1,000 owned sockets, before tasks,
registrations and frames. The send queue is limited to 256 messages and
4 MiB per socket; the protocol write-buffer limit is 8 MiB and the incoming
message/frame limit is 1 MiB. These are separate limits, not an observed
per-socket footprint or an exact bound on allocation capacity. Relayed
sessions have transports on both nodes. Closing sessions retain admission
until the reader, writer and close callback finish; their buffers and
permits are then dropped. The socket registry can retain its bounded
high-water capacity.

An edge's replay buffer is bounded to 512 messages or 1 MiB of encoded
content, with additional JavaScript object overhead. The room history is
bounded to 2,000 rows or 8 MiB of bodies in SQLite. JavaScript collection
does not shrink Wasm linear memory. The instance must hibernate before its
pages can be released; socket closes do not directly evict it, and further
publishes, alarms or other events can keep it resident.

With Wasmtime 50.0.5's pool defaults, dropping a store decommits
linear memories and tables (`keep_resident = 0`, decommit batch size 1).
Async stack pages are retained for reuse, and bounded by the instance pool.
The enormous reserved virtual address space is not committed RSS.

Use these controls together:

- `--max-sockets-per-node` and, for isolation, `--max-sockets-per-app` cap
  concurrent sessions. Leave room for reconnect/close overlap; the actor
  cap alone cannot bound a room distributed across many edges.
- `--max-instances` caps live front and actor instances, and the async
  stack pool. `--max-front-requests` reserves a part of those slots for
  the front; the remaining slots bound resident actors. For example,
  64 slots with eight reserved for the front allow 56 resident actors.
  Each component is limited to two linear memories of at most 128 MiB
  each by the current runtime configuration; these are ceilings, not
  expected consumption. Embedders can lower `RuntimeConfig::max_memory_bytes`.
- Keep `--idle-timeout-secs` finite (30 by default). On Linux/glibc,
  `--idle-memory-trim-secs` samples resident actors plus sockets in use
  (60 seconds by default; 0 disables it). It trims when the sum falls to
  at most half its sampled peak since the last trim, or is zero, with a
  process-wide 60-second minimum cooldown and serialization. The peak
  resets after every actual trim. A busy app does not prevent reclamation
  after a large enough drop, but steady nonzero activity never triggers it.
  This cannot release live allocations, thread caches, partly used pages
  or live pool instances, and has no RSS target.
- `--malloc-arena-max N` sets glibc's arena cap at CLI startup, before worker
  threads start. The default is available parallelism clamped to **2..8**
  (2 if detection fails). `0` leaves glibc's default/environment policy
  untouched; explicit positive values override it. This is a no-op outside
  Linux/glibc. Fewer arenas can reduce retention but increase allocation
  contention; fleet measurement is pending. For a service unit, use
  `Environment=MALLOC_ARENA_MAX=8` together with `--malloc-arena-max 0` to
  let the environment choose the cap; see [operations](../operations.md#allocator-policy).

Choose socket and instance caps from the intended payload, history and
slow-client workload, then measure at those caps. Do not extrapolate the
small-actor memory estimate or multiply one room measurement into a hard
RSS guarantee. A service/container memory limit is the final process
ceiling, with an OOM/restart consequence; admission caps should leave
headroom below it.

The [local diagnosis](../benchmarks.md#local-room-memory-recovery) attributes
retention to free allocator pages. Patched workstation runs paged; fleet
measurement is pending.
