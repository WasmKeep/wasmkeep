# WebSocket limits

How many WebSockets a node accepts, how much it holds for slow clients, and how
to size both. For example, a node for 10,000 WebSockets, with at most 2,000 on
one actor:

```bash
ulimit -n 65536     # with systemd: LimitNOFILE=65536
wasmkeep serve --actor chat=chat.wasm \
  --max-sockets-per-actor 2000 --max-sockets-per-node 10000
```

| Flag | Default | What it limits |
| --- | --- | --- |
| `--max-sockets-per-actor` | 1,000 | WebSockets of one actor |
| `--max-sockets-per-app` | The node's | WebSockets of one app on this node |
| `--max-sockets-per-node` | 50,000, or less with few [open files](#open-files) | WebSockets of the node |
| `--max-queued-bytes-per-node` | 1 GiB | [Bytes that wait](#queued-bytes) for slow clients |
| `--max-queued-bytes-per-client` | An eighth of the app's | The same for one client address. 0 is no limit |
| `--max-channels-per-socket` | 32 | [Channels](#channels) on one WebSocket, 256 at most. 0 turns them off |
| `--max-channel-bytes-per-socket` | 16 MiB | Bytes that wait on one channel socket |

- **Over a limit**, a new WebSocket gets `503` with `Retry-After: 5`.
- With 0, a `--max-sockets-*` flag refuses every WebSocket. HTTP requests still
  work.
- These limits count open WebSockets, and those that are opening or closing. Leave
  room for clients that reconnect.
- When the actor is on another node, the WebSocket counts on both nodes.
- **With several apps on a node, set a limit for each one.** Otherwise one app can
  take all the WebSockets. In a [node file](node-file.md) the key is `max-sockets`.

A message from a client has at most 1 MiB.

## Open files

Each WebSocket needs two open files. **With a limit of 65,536 open files, a node
accepts about 25,500 WebSockets, not 50,000.** To accept more, raise `LimitNOFILE`.

At start, the node raises its own limit up to the system's hard limit, 1,048,576 at
most. Then it divides the files:

| For | Open files |
| --- | --- |
| The node itself | 256 |
| [Connections to databases](../connect/connections.md) | 512 for each app, a quarter of the rest at most |
| Each public or cluster connection | 1 |
| Each actor in memory | 3 |
| Each WebSocket | 2 |

- The log shows the real number at start, and so do the
  [metrics](../operate/monitoring.md#open-files).
- If you set `--max-sockets-per-node` and it does not fit, the log warns
  `socket session capacity reduced by descriptor budget`.
- This is an estimate. Outbound requests and the bucket use files too, and these
  are not all counted.
- If the node cannot read the system's limit, it keeps the numbers that you asked
  for and logs a warning.

## Channels

With [channels](../build/concepts.md#websockets), one WebSocket reaches several
actors. Each channel counts as one more WebSocket, on the node and in the app. So a
client with 32 channels counts for 33. Lower `--max-channels-per-socket` if this is
too much for one client.

| Limit on one channel socket | Value |
| --- | --- |
| Channels | 32, `--max-channels-per-socket` |
| Subscribes at once | 4. Each uses a front request |
| Channels to the same actor | 1. A second one gets `409` |
| Bytes that wait for the client | 16 MiB, `--max-channel-bytes-per-socket`. Each channel has its own part, 512 KiB by default. It can use more, up to 4 MiB, if the others do not need it |
| Waiting for a channel to an actor on another node | 64 messages or 2 MiB. Over it, the channel closes with 1013, `slow` |
| Time without any channel | 30 s, then the WebSocket closes |

A channel over a limit is refused with `503`.
[ADR 0050](../adr/0050-channels-several-actors-over-one-websocket.md) has the
protocol.

## Queued bytes

A message that an actor sends waits in a queue until the client reads it. When a
queue is full, the message is not sent: the actor's `send` returns `backpressure`.

| Scope in the metric | Limit | How to change it |
| --- | --- | --- |
| `socket`: one WebSocket | 256 messages or 4 MiB | Fixed |
| `channel`: one channel socket | 16 MiB | `--max-channel-bytes-per-socket` |
| `client`: one client address. For IPv6, a 64-bit network | An eighth of the app's | `--max-queued-bytes-per-client` |
| `app`: one app | Its part of the node's, in proportion to its WebSocket limit. Equal parts when no app has a limit | `--max-sockets-per-app` |
| `process`: the node | 1 GiB | `--max-queued-bytes-per-node` |

**Behind a load balancer, set `--max-queued-bytes-per-client 0`.** The node sees all
clients with the balancer's address, so they share one limit, 128 MiB by default.
With 0, one slow client can take bytes from the others in its app.

- When the limit of an app or of the node is full, fast clients are refused too. A
  room then closes its slowest clients with 4802, `behind`, to free the bytes.
- An empty queue always takes one message of up to 16 KiB, even when the client,
  app or node limit is full. So the node can go over by 16 KiB for each WebSocket.
- Closes, pings and empty messages are never refused.

Watch `wasmkeep_socket_queued_bytes`, `wasmkeep_socket_queued_bytes_limit` and
`wasmkeep_socket_queue_refused_total`. [Monitoring](../operate/monitoring.md) says
what to do.

## Room memory after clients leave

**The limits above are not memory limits.** Measure your own app at the limits you
choose, and set a memory limit on the service above that.

What uses memory:

| Part | Size |
| --- | --- |
| Reading, for each WebSocket | 128 KiB: 125 MiB for 1,000 |
| Messages that wait | See [queued bytes](#queued-bytes) |
| Each actor or front in memory | At most 2 memories of 128 MiB |
| A room's edge, for clients that reconnect | 512 messages or 1 MiB, and some more in JavaScript |

After clients leave, the process can stay large. The memory is free, but the
system's allocator keeps it for later. An actor gives its own memory back only when
it goes idle.

| Flag | Default | What it does |
| --- | --- | --- |
| `--max-instances` | 1,000 | Actors and front requests in memory at once |
| `--max-front-requests` | A tenth of that | The part kept for the front |
| `--idle-timeout-secs` | 30 | When an idle actor leaves memory |
| `--idle-memory-trim-secs` | 60 | How often the node checks if it can give memory back. It does so when actors and WebSockets fell to half of their peak, once a minute at most. 0 turns it off |
| `--malloc-arena-max` | 2 to 8, by CPU | How many memory pools the allocator uses. Fewer keep less memory, but can be slower. 0 leaves it to the system or `MALLOC_ARENA_MAX` |

The last two work only on Linux with glibc. Their effect was measured on a
workstation, not yet on servers: see the
[benchmark](../about/measurements.md#local-room-memory-recovery).
