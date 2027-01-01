# Live rooms

How to send each message to thousands of open pages, in order. With
`CONFIRM=true`, no message that went out is lost.

One actor holds up to 1,000 sockets by default. For more people in one room, use
the SDK's **room**. It numbers the messages, keeps a history, and sends them
through several actors:

```text
publish ─▶ room ─▶ pusher ─▶ edges ─▶ clients
        (order,             (hold the
         history)            sockets)
```

Clients that lose the connection come back and get what they missed, in order.
If your lists are independent, use several rooms.

## Set up a room

Take `big-room.wasm` and `directory.wasm` from
`wasmkeep-components-<version>.tar.gz` in the release
([command](react.md#the-front-for-live-updates)):

```toml
[classes.room]
component = "big-room.wasm"

[classes.pusher]
component = "big-room.wasm"
writes = "batched"

[classes.edge]
component = "big-room.wasm"

[classes.relay]
component = "big-room.wasm"

[classes.directory]
component = "directory.wasm"
```

Then write [the front](#write-the-front) and [the page](#write-the-page). An
actor can publish and read the history too ([names in each
language](../reference/api.md#big-rooms)). The complete example is
[`ts-big-room`](../../examples/ts-big-room/README.md).

Always deploy the four room classes together, with one `config` file:

| Setting | Meaning |
| --- | --- |
| `CONFIRM` | `true`: a message goes out only when it is safe. Default `false`: it goes out faster, but the last one or two uploads' worth can be lost if the node dies. The answer to a publish never means that the message is safe, or that a client has it |
| `CAPACITY` | Sockets for each edge: 1 to 500, default 500 |
| `HYSTERESIS_MS` | How long an edge stays empty before it is removed. Default 60000 |
| `DIRECTORY` | The room's map, with `{name}` in it. Default `directory/bg:{name}`. Give the front's `join` the same one |
| `EDGES` | A fixed list, such as `edge/a,edge/b`, in place of a room that grows |
| `ROOM_CLASS`, `PUSHER_CLASS`, `EDGE_CLASS`, `RELAY_CLASS` | Your class names, if they differ |

A wrong value gives a `500` that names it. **A wrong setting name is not
reported.** After a deploy, look at `GET /stats` of the pusher: it shows the
settings in use. Two rooms with different settings need two sets of classes.

`room.serve`, below, works only with the default `DIRECTORY`, no `EDGES`, and
classes named `room` and `pusher`.

## Write the front

The SDK answers the three routes of a room: join, history and publish. You say
who may do what:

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

It is `room.serve` in Python, `room.Serve` in Go, `wk_rooms_serve` in C and
`wk.room.serve` in Zig.

- **Refuse rooms that your app does not have.** The first person who gets in
  creates the room. If every name is allowed, anybody can fill your bucket.
- **Take the author from the session,** in `message`, never from what the page
  sent.
- **`who` answers `401`, `403`, or `{ name }`,** with `write: true` to let them
  publish. Anything else is logged and gives a `500`. It is not `async`:
  `actors.call` answers at once.
- **Other sites are refused.** With `origins` (`origin` in Rust) you can allow
  one. **A page of that site then acts as your user** in every room that `who`
  allows. Only add a site that you trust as your own, and never `null`. Your
  session cookie then needs `SameSite=None; Secure`.
- **Your proxy must pass `Host` on.** If it cannot, name your own site in
  `origins`. With `X-Forwarded-Proto: https`, a page over `http` is another
  site.
- **In a [channel](concepts.md#channels-several-actors-over-one-socket),** name
  `cookie` in the headers to keep. It is as old as the connection, so check that
  the session is still valid.
- A client publishes over HTTP, through the front. The socket only receives. A
  publish must have `content-type: application/json`. The SDK's client does this.

## Write the page

`@wasmkeep/sdk/browser` connects, reconnects and fetches what was missed.
`/rooms/lobby` is the path of your front.

**To reload when something changes,** publish a word after each change:

```ts
import { live } from "@wasmkeep/sdk/browser";
const page = live("/rooms/lobby", async () => show(await load()));   // yours; page.close() ends it
```

All pages start to load within 250 ms of a change. With thousands of pages,
spread them more: `{ spread: 5000 }`. A load that fails is tried again, after at
most 30 seconds.

**To show the messages,** for a chat or a feed:

```ts
import { openRoom } from "@wasmkeep/sdk/browser";
const lobby = openRoom("/rooms/lobby");                  // shows the last 50, keeps 500
lobby.subscribe(() => draw(lobby.get().messages, lobby.get().state));
await lobby.send("hello");                               // waits while the room is away, arrives once
```

**Write a message into the page as text, never as HTML.** Another user wrote it.

**In React** 18 or later:

```tsx
import { useLive, useRoom } from "@wasmkeep/sdk/react";
const { data, error, state, refresh, connect } = useLive("/rooms/lobby", load, { user });   // user: who is signed in
const lobby = useRoom("/rooms/lobby", { user });                     // messages, state, send, connect
```

- **Always give `user`.** When it changes, the room starts again, and nothing of
  the last user is shown or sent. Without React, call `close()` and open a new
  one.
- `state` is `ready` when the page is up to date. At `signed-out` or `ended` it
  has stopped. Let the user sign in, then call `connect()`.
- `send` tries for up to a minute. If it fails with `unknown`, the message may
  be there.
- Messages that wait to be sent are lost when the page closes.

[A React app](react.md) uses `useLive`. For more control, use `RoomClient` in
`@wasmkeep/sdk/room-client`. To write a client of your own, follow the [client
protocol](../adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#6-the-client-protocol).

## Take a client's access away

1. **First, make your front refuse the client** for join, history and publish.
   If not, the client comes back at once.
2. Call `disconnect` with the name that your front gave:

   ```rust
   let done = room::Client::new("room/lobby").disconnect("ann")?;   // closed: 2, moved: 0
   ```

3. **If you get an error, call it again.** Some connections may still be open.
4. **If it matters, call it again after 30 seconds.** An edge that restarts in
   that time forgets the refusal.

`closed` counts the client's connections. `closed: 0` can mean that you gave
another name than the front did. `moved` counts connections that the edge no
longer knew: they are closed too, and join again within 2 seconds through your
front. It can be up to 500 people.

If a button in your page does this, limit how often. Each call can send a whole
edge through your front again. To let someone in again, wait 30 seconds.

## Keep the room and its pusher apart

A busy room and its pusher should run on different nodes. On one node, uploads
get slow and the room waits. **WasmKeep does this for you** when the classes are
named `room` and `pusher`. Edges (`edge`) spread over the nodes too.

With other names, say it in `wasmkeep.toml`:

```toml
[classes.feed]
component = "feed.wasm"

[classes.fan]
component = "fan.wasm"
apart-from = "feed"   # fan/<name> and feed/<name> wake on different nodes
```

For edges with another name, use `spread = true`. To turn a default off, use
`apart-from = false` or `spread = false`. `serve --no-placement` turns off all
of it.

They can still end up together, for example after a node died, or on two nodes
after a rolling restart. A busy actor does not move by itself. Check, and move
the pusher if you must:

```bash
wasmkeep actor where --app acme/chat room/lobby pusher/lobby --bucket s3://acme-wasmkeep/prod
wasmkeep actor move --app acme/chat pusher/lobby --to node-b --bucket s3://acme-wasmkeep/prod
```

The target must be live and not draining. See [Moving one
actor](../operate/cluster-operations.md#moving-one-actor).

To see if the room waits for uploads, look at `wasmkeep_segment_upload_seconds`
and `wasmkeep_batched_waits_total{reason="age"}`
([metrics](../reference/metrics.md)).

## When some clients cannot join, or hear nothing

This can happen after you restored or deleted a pusher, an edge or the
directory, and sometimes after you restored a whole app. The messages are still
in the room's history. The room repairs itself, in seconds after you restored the
pusher or the whole app, and in about a minute and a half otherwise.

**To restore a room, restore only the room.** Leave its pusher, edges, relays
and directory as they are. Open pages then drop what the room no longer has,
without a reload.

[Idle expiry](../operate/cluster-operations.md#idle-expiry) can delete a room
and its history. It skips the directory, the pusher and the edges.

## Limits of a room

| What | Limit |
| --- | --- |
| Sockets for each edge | 500, and never more than the node allows for one actor |
| Edges | 256. That is 128,000 sockets on paper; it is not tested |
| History | The last 2,000 messages, or 8 MiB |
| What an edge keeps for slow clients | The last 512 messages, or 1 MiB. After that, the client reads the history |

Messages arrive **at least once and in order**. The SDK's client drops repeats.
If it comes back after more than the history holds, `RoomClient` calls
`onReset`: load your data again. It calls `onLost(first, last)` when the room no
longer has messages that you showed: remove them from the page. `openRoom` and
`useRoom` do this for you.

| Close code | Meaning | The SDK's client |
| --- | --- | --- |
| 1012 | The edge moves to another node | Joins again |
| 4801 | The edge was split, or let you go | Joins again |
| 4802 | You read too slowly | Joins again |
| 4403 | Your access was taken away | Stops with `ended` |

The largest test had 6,000 clients, 10 messages a second and three nodes. The
p99 was under one second, with no message missed or repeated, in one run on
[0.10.0](../about/measurements.md#a-big-room-on-three-nodes-0100). A node that dies
and 10,000 clients were not tested.
