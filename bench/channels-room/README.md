# Channels room: the room over channel sockets

A benchmark-only app: the SDK's reconnecting room
([ADR 0040](../../docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md))
served over channel sockets
([ADR 0050](../../docs/adr/0050-channels-several-actors-over-one-websocket.md)),
in two groups of rooms, `cha` and `chb`, with a revoke on request. Its load
generator and checker are [`bench/channelsload`](../channelsload/README.md).

It is `examples/ts-big-room` with three changes: many rooms instead of one
lobby, a front that accepts `wasmkeep.channels.v1`, and an edge that can close
one user's connections.

## The app

Five TypeScript components, as in `examples/ts-big-room`: `front`, `room` (the
sequencer and history), `pusher` (delivery and scaling, capacity 150 sockets
per edge), `edge` and `relay`; and `directory`, the Rust component of a release. Each room `R` is its own set of
actors: `room/R`, `pusher/R`, `directory/bg:R`, and edges and relays named
from `R` by the pusher. `R` is `cha-K` or `chb-K`, `K` from 0 to 999; a room
exists once something joins or publishes to it.

| Request | Answer |
| --- | --- |
| `GET /channels` | A channel socket: the front accepts it only when the host marks it as a channel handshake, and lets its `sub`s name `/r/*`. Anything else at this path is `400`: it hands nothing off. |
| `GET /r/R/join?name=U[&e=E&n=N]` | Handed to the room's edge (through its directory) when it is a channel's `sub` or a plain WebSocket upgrade; otherwise `400`. `e` and `n` are the client's position (rule 5). |
| `POST /r/R/publish?name=P` | `{"text": "...", "id": "..."}`: the message `P: text`, numbered once per id. Answers the position. |
| `GET /r/R/history?name=U[&after=E.N][&limit=L]` | The room's history page, as the room client reads it (rule 6). |
| `GET /r/R/stats?name=U` | The room's head and the persisted edge and relay counts. |
| `POST /r/R/revoke?name=U` | The edge that a join of `U` reaches now closes every connection of `U` with **4403** (`revoked`): `{"closed": n}`. On a channel socket that channel gets its one `closed` frame and the socket and its other channels stay. |

Names are 1 to 24 letters, digits, `_` or `-`. Names are labels, not
authentication, and the revoke is not authorized: run this app only where
the load machines alone reach it.

The edge keeps each connection's user in a table of its own, so a revoke
still finds them after the edge was woken. The channel client does not
resubscribe a channel closed with 4403.

## Build

From the repository root:

```sh
(cd sdks/typescript && npm ci)
(cd bench/channels-room && npm ci && npm run build)
(cd examples/sharded-kv/directory && cargo build --release --target wasm32-wasip2)
cp examples/sharded-kv/directory/target/wasm32-wasip2/release/sharded_kv_directory.wasm \
  bench/channels-room/directory.wasm
cargo build --release --locked -p wasmkeep-cli
```

`npm run build` runs the routing tests (`npm test`) first and writes five
`.wasm` files here. A release has the sixth, `directory.wasm`, built from that very source.

## One node

```sh
B=bench/channels-room
target/release/wasmkeep serve $B/front.wasm --listen 127.0.0.1:8080 \
  --data-dir target/channels-room/data \
  --actor room=$B/room.wasm --actor pusher=$B/pusher.wasm --actor edge=$B/edge.wasm \
  --actor relay=$B/relay.wasm --actor directory=$B/directory.wasm \
  --access room=internal --access pusher=internal --access edge=internal \
  --access relay=internal --access directory=internal \
  --writes pusher=batched --writes edge=batched
```

Then run the generator's dry run ([`bench/channelsload`](../channelsload/README.md#a-one-node-dry-run)).
The first join of a new room can be refused once (`503`, the room's
directory is created by its pusher's first round); the client retries.

## A cluster

Deploy the same components to the app, with the pusher's writes batched as
the room example says, and the edge's:

```sh
B=bench/channels-room
wasmkeep deploy --no-project --app TENANT/APP --bucket s3://BUCKET/PREFIX \
  --front $B/front.wasm \
  --actor room=$B/room.wasm --actor pusher=$B/pusher.wasm --actor edge=$B/edge.wasm \
  --actor relay=$B/relay.wasm --actor directory=$B/directory.wasm \
  --access room=internal --access pusher=internal --access edge=internal \
  --access relay=internal --access directory=internal \
  --writes pusher=batched --writes edge=batched
```

The edge writes a row at each socket's open and close (its users, for the
revoke); `batched` uploads them behind the events, so a burst of joins (a
node's restart) is not one upload each. Its configuration is still written
durably. A row lost with a node is harmless: an edge that moved closed its
sockets (4801), and a revoke skips connections no longer open.

Every node serving the app (`wasmkeep serve --app TENANT/APP ...`) answers
the channel path; a channel whose room's edge lives on another node is a
relayed leg there (ADR 0050, section 1).

## Tests

```sh
(cd bench/channels-room && npm test)
```

CI builds the app with the examples.
