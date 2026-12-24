# 0050. Channels: several actors over one WebSocket

- Status: accepted (2026-12-02), built in 0.12.0 (see
  [As built](#as-built)); revised after an adversarial
  review (the app accepts each channel socket and names what a `sub` may
  reach; no `sub` under `/actor/`; a browser's fallback is a second
  connection; message counts beside bytes; closes and pings never wait
  for credit; a pending channel has one terminal answer; channel numbers
  kept as one high-water mark; the wire's validation)
- Milestone: `0.12.0`, the record and the build.
- Follows: [ADR 0003](0003-websockets-wit-v0.2.md) (sockets owned by the
  host), [ADR 0024](0024-socket-home.md) (socket home),
  [ADR 0027](0027-sockets-through-the-front.md) (the hand-off; "one
  socket for several actors, each a channel" was left to its own record),
  [ADR 0036](0036-per-node-ingress-rate-limits.md) (rate limits),
  [ADR 0037](0037-socket-session-admission.md) (socket sessions),
  [ADR 0040](0040-directory-broadcast-groups-and-the-reconnecting-room.md)
  (section 6, the room's client protocol) and
  [ADR 0043](0043-rolling-upgrades.md) (section 2, the gate table).
- Amends, when built: ADR 0027, "The relaying node only copies bytes" (a
  node that holds a channel socket ends the relayed socket itself);
  ADR 0040, section 6, rules 4 and 5 (what is kept per channel and what
  per socket, [section 5](#5-reconnect) here).

## Context

A WebSocket carries one actor. A client that follows five rooms and one
inbox opens six sockets: six TCP and TLS handshakes, six connections of
the balancer's and of `--max-connections`, and, in a browser, six of the
few connections a page may hold to one origin.

The host already owns every socket (ADR 0003), keeps for each one who
opened it (ADR 0027) and a bounded queue (256 messages or 4 MiB), and
relays an upgrade to the node that owns the actor. What is missing is a
way to carry several of those sockets over one client connection.

What must not change: actors and their WIT (an actor cannot tell a
channel from a socket), fronts that do not ask for channels, the
ownership record and the socket home rules, and the rule that a front
decides each open.

Words used below:

- a **channel socket** is a client's WebSocket on which the node selected
  the subprotocol of section 2. It carries no actor by itself;
- a **channel** is one subscription on it: one actor, one path, one
  number;
- a **leg** is the host's side of a channel: either a socket in this
  node's registry (the actor is owned here), or a relayed socket to the
  node that owns the actor.

## Decision

### 1. Where the socket ends

The channel socket ends on the node that accepted it, and stays there.
That node holds one leg per channel.

**A leg is opened as a hand-off by the front is opened today**
(ADR 0027), with the channel in place of the client's connection:

- **The actor is owned here, parked here, or free**: the leg is an entry
  in this node's socket registry (`websocket.rs`, `Conn`), with its own
  connection id, opener mark, queue and `deleted` flag. A free actor is
  acquired here as a hand-off arriving here would acquire it, the
  placement rules of ADR 0040, section 14, included. To the actor and to
  socket home it is a socket: the actor hibernating with it parks its
  record (ADR 0024), the last one going releases the record, the owner
  sweep reads it.
- **Another node owns the actor**: the leg is the relay that exists. The
  node sends the owner the signed relayed upgrade of ADR 0027, with a
  WebSocket handshake of its own making (its own key; nothing of the
  client's handshake but what that relay carries today), and the owner
  opens an ordinary socket in its own registry. **No new hop and no new
  message between nodes.** One thing differs on the relaying side: it
  does not copy bytes to the client. It is the WebSocket client of that
  leg: it answers the owner's pings, reads its close frame and maps
  messages to and from the channel.

So socket home is unchanged: an actor's sockets are on its owner, and a
channel whose actor is elsewhere is, on the owner, a relayed socket like
any other. A channel socket holds no ownership record and parks nothing.
Only its local legs do, each as the socket it is.

A leg's upgrade never offers the subprotocol, and a node never selects
it on an upgrade that arrived relayed (the forwarded mark, or the cluster
port). A leg is therefore never a channel socket, and "a relay is never
sent on again" still holds.

A channel socket belongs to the app its handshake resolved to (ADR 0038).
Every channel on it is in that app.

Cost, stated plainly: a channel to an actor on another node costs one
connection between the two nodes, as a relayed socket does today.
Channels save the client's connections, not the nodes'.

### 2. The frame

**Negotiation.** The client offers `Sec-WebSocket-Protocol:
wasmkeep.channels.v1` on an upgrade at a path the app chose for channel
sockets. The node selects that protocol, in its 101, **only when the
app's front accepts the socket** ([section 3](#3-authorisation)). The
version is in the token: a second version is a second token, and a node
selects the highest it knows among those offered. No extension
(compression) is negotiated, as on every socket of the host.

On a channel socket:

- **A text message is a control frame**: one JSON object with a type
  `t`.
- **A binary message is data**: byte 0 is `0x00` for a binary message or
  `0x01` for a text message, bytes 1 to 4 are the channel number
  (big-endian), the rest is the message as the actor sent it or will
  receive it.

**Channel numbers** are the client's: from 1 to 4,294,967,295,
**strictly increasing on a socket and never reused**. The host keeps one
number per socket, the highest a `sub` used, and its table of channels
that are not yet gone (at most the socket's limit). A frame for a number
at or below that mark and not in the table is **stale**: dropped, never
an error, since the two ends can cross. A frame other than `sub` for a
number above the mark is a protocol error. Numbers may skip; nothing is
remembered per number once a channel is gone. Connection ids of the
registry never reach the client, and channel numbers never reach an
actor.

Client to server:

| Frame | Meaning |
|---|---|
| `{"t":"sub","c":7,"p":"<path>","w":65536,"m":32}` | Open channel 7 at `p`, a path and query (at most 8,192 bytes, starting with `/`). `w` and `m`, optional: the client's first window, in bytes and in messages ([section 4](#4-independent-backpressure)). |
| `{"t":"unsub","c":7,"code":1000,"r":""}` | End channel 7, as a client's close frame does (`code` 1000 or 3000 to 4999, `r` at most 123 bytes; both optional). |
| `{"t":"credit","c":7,"n":32768,"m":16}` | The client can take `n` more bytes and `m` more messages on channel 7. |

Server to client:

| Frame | Meaning |
|---|---|
| `{"t":"hello","v":1,"max":32,"pending":4,"w":65536,"m":16}` | First frame. The limits of this socket ([section 6](#6-limits)) and the window the host gives each channel. |
| `{"t":"open","c":7}` | `on-websocket-open` accepted channel 7. Data may flow. |
| `{"t":"refused","c":7,"s":403,"a":0,"r":"..."}` | Channel 7 was not opened. `s` is the HTTP status a hand-off of it would have got, `a` its `Retry-After` in seconds (0: none), `r` a reason of at most 123 bytes. |
| `{"t":"closed","c":7,"code":1012,"r":"..."}` | Channel 7 ended, with the code and reason its socket would have closed with. |
| `{"t":"credit","c":7,"n":32768,"m":16}` | The host can take `n` more bytes and `m` more messages on channel 7. |
| `{"t":"going","d":30}` | This node will close this socket in `d` seconds ([section 8](#8-a-drain-a-rebalance-of-edges-a-nodes-stop)). |

**The life of a channel.** A number is *pending* from its `sub`, then
*open*, then *closing*, then gone; or pending, then gone.

- Every `sub` the host accepts as a frame gets **exactly one terminal
  frame, `refused` or `closed`, and it is the last frame for that
  number**. `open` comes at most once, and never after the terminal
  frame.
- A refusal is `refused`, never `open` followed by `closed`: the host
  waits for `on-websocket-open` before it answers, as a hand-off does
  (ADR 0027, "Errors reach the client as HTTP"), and a relayed hand-off
  is refused by its owner before any 101. The statuses are that
  record's: `403` (the actor's refusal, whose reason is `r`; a path the
  socket may not name), `404`, `400`, `429` (a rate limit), `503` with
  `a` (capacity, the actor unavailable, the owner unreachable, too many
  subscribes in flight), `500` (broken hand-off headers), and one of
  this record's, `409` (the socket already has a channel on that actor).
  When the front answers without handing off, `s` is the front's status
  and `a` its `Retry-After`; its body is not read and its instance is
  stopped at the head, as for a hand-off.
- **An `unsub` of a pending channel, or the socket going while one is
  pending, cancels it.** The client gets `closed` with 1000 at once (no
  frame if the socket went). The open under way is not abandoned: one
  task owns it to its end, as one task owns an upgrade's open today. If
  the front refuses, nothing more happens. If the actor accepts after
  the cancel, the host closes that leg (1000, `cancelled`) and delivers
  its close event, since its open event ran. No frame follows the
  terminal one. The channel's place, its session, its hold on the actor
  ([section 6](#6-limits)) and its place among the subscribes in flight
  stay taken until that cleanup is done.
- An open channel that ends (the actor's close, the host's, an `unsub`)
  is *closing* until its close event is delivered. It still counts.

**Validation.** Each of these **closes the socket**, with 1002 unless
said otherwise:

- a text message over 16,384 bytes; one that is not one JSON object;
  an object with a nested value (every value is a string or an integer),
  a repeated key, more than 8 keys, or no `t`. An unknown `t` or an
  unknown key is ignored, so version 1 can gain frames, and still counts
  against the control budget ([section 4](#4-independent-backpressure)).
  Amended (2026-12-09): that growth is narrower than it reads. A frame
  is judged by its shape before its `t`, so a new frame or key is
  ignored by an older reader (the node's parser and the TypeScript
  client's) only while it keeps this shape: one flat object of at most
  8 keys, every value a string or an integer. A boolean, a `null`, an
  array, a nested object or a ninth key closes the socket on every
  older reader, and `hello` already uses six of the eight keys. So any
  frame or key outside that shape is `wasmkeep.channels.v2`, a second
  token as the negotiation above says, never a change to v1. `hello`'s
  `v` is written as 1 and not compared by the client today;
  a v2 node is chosen by the token, not by `v`.
  Decided (2026-12-24, issue #484, item 6): the readers stay as strict.
  Relaxing them now would let nobody send a new shape: the nodes and the
  client libraries released since 0.12 would still close the socket on it,
  so a sender would first have to know that the other side reads it, which
  is what the token says. It would only add nested input for every node to
  parse. `conformance/channels/frames.json` holds the rule: a `hello` with
  another `v` is read as v1's, one that grows within the shape is read, one
  that grows out of it closes the socket, and so does an unknown `t` with
  such a value; a unit test keeps every frame the host writes in the shape.
- a number that is not a JSON integer without fraction or exponent, or
  out of range: `c` from 1 to 4,294,967,295; `n` and `w` from 1 to
  4,194,304; `m` from 1 to 256; `code` 1000 or 3000 to 4999; a `p` that
  is not a path and query starting with `/`, or too long; an `r` over
  123 bytes;
- a `sub` whose number is not above the mark;
- a binary message shorter than 5 bytes, with another first byte, or
  with channel number 0; data for a pending channel;
- a data message marked text whose rest is not valid UTF-8 (1007): the
  actor receives it as a string, and the WebSocket layer checked only
  the control frames;
- a message whose rest is over 1 MiB (1009). The socket's own limit is
  1 MiB plus 5 bytes, applied to the whole message while its fragments
  arrive, however it is fragmented.

Windows are added with checked arithmetic: a sum above its cap (4 MiB,
256 messages) is the cap, and nothing wraps. Reasons the host writes
are cut at a character boundary within 123 bytes. The server and every
client library are tested against one shared file of malformed inputs
and the outcome each must give.

**A node of an earlier version, and the fallback.** Such a node does not
read the header: it gives the upgrade to the front marked as a plain
WebSocket upgrade, and answers with no protocol selected. **A browser
then fails the connection**: it reports an error, and the script sees
neither the status nor a socket. So the fallback is never "use the
socket I got". It is a second connection:

- A client first tries a channel socket. If the handshake fails, or
  succeeds with no protocol selected (a client that is not a browser
  closes that socket at once and sends nothing on it), it opens **one
  plain socket per actor, without offering the protocol**, each at that
  actor's own path, as before channels.
- It then does not try channels again for 5 minutes, so a client facing
  older nodes pays one failed attempt per 5 minutes, not one per
  connection. If the plain sockets fail too, it is an ordinary outage
  and the ordinary reconnect delays apply; the 5 minutes are not
  counted from a failure that proves nothing.
- **What the failed attempt did.** On an older node it was one request
  to the front at the channel path, charged once to the rate limits.
  A front that accepts channels answers that path with a refusal when
  the request is not marked as a channel handshake (the SDK helper does
  this), so no actor was opened and none sees an open followed by a
  close. A front that hands that path off to an actor instead would
  open it and drop it at each attempt: the channel path must hand
  nothing off.
- A client must never send channel frames on a socket whose protocol
  was not selected: they would reach an actor as messages.

### 3. Authorisation

**The app turns channels on, in its front, for each socket.** An
upgrade that offers the protocol at a path outside `/actor/` reaches the
front as a `GET` marked **`x-wasmkeep-upgrade: channels`** (the range is
stripped from the client's request first, as always). The front accepts
by answering with:

| Header | Value |
|---|---|
| `x-wasmkeep-channels` | `v1` |
| `x-wasmkeep-channels-path` | A path a `sub` may name: exact, or a prefix ending in `/*`, in the syntax and with the matching of ADR 0036's rules. One to eight times. |
| `x-wasmkeep-channels-keep` | Names of request headers of this handshake to show the front again at each `sub`. Optional, at most eight names, none by default. |

The host then answers 101 with the protocol selected. Any other answer
is the client's answer, and no protocol is selected; hand-off headers on
a handshake marked `channels` are a broken answer (`500`). An app
without a front, a front built before this record, and a front that
does not want channels on that path all refuse by doing nothing. Under
`/actor/` the protocol is never selected. The SDK helpers are
`accept_channels(request, paths, keep)` / `acceptChannels(...)`, which
refuse a request not marked `channels`.

Accepting a socket **authorises no actor**. It says who may hold a
channel socket (a front should check the session and the `Origin`
there), which paths its `sub`s may name, and which of its headers
count.

**Each `sub` is decided by the front, and by nothing else.** There is no
`sub` under `/actor/`: a path under it, or outside the socket's
`channels-path` list (tested on the raw and on the resolved form, as
ADR 0036 matches), is `refused` with `403` before any front runs.
Otherwise the host makes a request through one entry point of its own
(a **virtual upgrade**, which needs no client handshake and no
connection to upgrade): `GET <p>`, the handshake's `Host` and `Origin`,
the headers the front named in `channels-keep` and no other header of
the client's, and the mark **`x-wasmkeep-upgrade: channel`**. It runs
the front's current version, under the rate-limit rules current then.
A hand-off (the three headers of ADR 0027) opens the leg as an inside
caller's; any other answer is a `refused`.

The mark differs from a plain upgrade's (`websocket`) on purpose:
`is_websocket` stays false for it, so a front hands a `sub` off only
where its author wrote `is_channel(&request)` / `isChannel(req)`.

**Why not show the handshake's headers again, all of them, on any
path.** An earlier draft did, and called it the same as opening several
sockets. It is not:

- A proxy before the node that allows or denies WebSocket paths sees
  the handshake's path and never a `sub`'s. With channels, **such a
  rule does not apply to what a `sub` names.** The `channels-path` list
  is where the app states what one socket may reach, and the docs will
  say that a path closed at a proxy must be left out of it or checked
  in the front.
- A proxy may add headers that are true of one request only (a user it
  authenticated for that path, a client certificate's subject). Shown
  again on another path they would say something the proxy never
  checked. So nothing is kept unless the front names it.
- A kept header ages. A cookie that was valid at the handshake proves
  nothing at a later `sub`. **A front that keeps a cookie must check
  the session at each `sub` against what it knows now, and must have
  checked `Origin` (which the host always passes) as it would for any
  socket a browser opens with cookies.** A credential that must be
  fresh goes in the `sub`'s query.

**The mark is the channel's.** Each leg has its own registry entry and
its own opener, `Front` for every channel. Nothing is authorised once
per socket, and one channel's actor or path is never read for another.
As ADR 0027 says, an actor trusts what the front put in its path only
when its class is `internal`: a class that can also be reached at
`/actor/` gets paths from anyone, and must not trust them.

**An ended grant.** The host keeps no grant: the front's answer is a
decision made once, at the open, exactly as for a socket today. Nothing
checks it again later, and a session that expires does not close the
channels it opened. A channel ends, alone, when:

- its actor closes it (`websockets.close`): this is how an app revokes.
  The front, or anything inside, calls the actor, which closes the
  connections of the user it no longer admits. **All of them**: a user
  may hold several, and a client moving between two channel sockets
  ([section 5](#5-reconnect)) holds two to one actor for a moment;
- its actor is deleted, moved or drained (1012 for the last two);
- the front's version changes: every channel socket that an older
  version accepted is told `going`, and closed after its delay, so the
  new front accepts and lists paths again.

In the first two cases the client gets `closed` for that number and the
other channels are not touched. A lifetime set by the front on a
hand-off is not decided here: it would have to hold on plain sockets
and on every node, so it would need a capability word.

**Rate limits (ADR 0036) are counted per subscription.** The handshake
is charged once, as the request it is. Each `sub` is charged as a `GET`
of its path against the app's rules, before the front runs or an actor
wakes, with the socket's TCP peer for an `ip` key; a rule with a
`header` key reads the handshake's header of that name, which the host
keeps for that use alone and shows the front only if it is named in
`channels-keep`. Over the limit:
`refused` with `429` and `a`. A relayed leg is the front's signed
hand-off, which is not charged again.

### 4. Independent backpressure

One TCP connection has one flow control, so a client that reads slowly
slows everything. To make one channel slow without the others, **each
channel has a window of its own, in each direction, counted in bytes
and in messages**. A message costs one message and the bytes of its
rest; an empty message still costs one. A side sends on a channel only
while both counts are above zero; the byte count may go below zero by
one message.

**Host to client.** A leg's queue is the socket queue of today: 256
messages or 4 MiB, within the socket's byte allowance
([section 6](#6-limits)), and `send` past it returns `backpressure` to
the actor. The writer takes a message from a leg only when that
channel's window allows and the socket can be written, one message per
channel in turn. The window starts at the `sub`'s `w` and `m` (65,536
and 32 when absent) and grows by each `credit`.

So a client that stops granting credit on a channel stops that channel
only. Its messages wait in its own queue, its actor sees `backpressure`
when the queue is full and does what it would do for a slow socket (the
room's edge sends `behind`, then closes with 4802, ADR 0040), and no
other channel waits behind it.

**A close and a ping never wait for credit.**

- A local leg's close is its own slot beside the data queue
  (`OutgoingQueue`), and the writer looks at it whatever the window.
  When a leg closes, the messages queued before it that the window
  covers now are sent, the rest are dropped, and `closed` follows. A
  client without credit cannot hold a channel open against its actor.
- **A relayed leg is always read**, or its owner's pings and close
  would sit behind data. What is read and cannot yet be written to the
  client waits in a buffer of that leg, here: 64 messages or 2 MiB.
  **When it overflows the channel is closed** (1013, `slow`) and the leg
  with it, so the actor on the owner sees a close rather than
  `backpressure`. This is the one place a relayed channel differs from
  a local one for a slow client, and a client that resubscribes resumes
  as after any close.

**The bound**, per channel, for the host: a local leg holds at most its
queue; a relayed leg at most that queue on the owner and that buffer
here. The client holds at most its window plus one message.

**What the client is told.** Nothing while a channel only waits. If a
channel has messages queued and gets no credit for the write-idle limit
(60 s), the host closes it: `closed` with 1008 and `stalled`, and its
actor's close event. If the socket itself cannot be written for that
long, it ends as a socket does today, and every leg closes with 1006.

**Client to host.** A client's message becomes one event of its actor,
in order. Today the reader waits for the mailbox, which would block
every channel behind one busy actor. On a channel socket the reader
never waits: each channel has an inbound queue and the client a window
for it, given in `hello` (65,536 bytes and 16 messages). A client that
sends past its window gets that channel closed (1008, `credit`), not
the socket. The host gives the window back at a point that depends on
the leg:

- **local**: when the message has been handed to the actor's mailbox;
- **relayed**: when the message has been written to the connection to
  the owner. The relay gives no word that the owner's mailbox took it,
  and this record promises none: the owner's reader waits for its
  mailbox as it does today, the connection between the nodes then
  fills, the writes here stop, and so does the credit. The write buffer
  of that connection is capped at one message.

So the host holds inbound, per channel, at most the window plus one
message, and for a relayed leg one more in the write buffer. An actor
whose mailbox refuses the event closes that channel with 1013 or 1011,
as it closes a socket.

**Control frames have a budget of their own**, since no window covers
them:

- **Inbound**: 64 control frames at once, refilled at 16 a second, per
  socket; stale and ignored frames count. A socket over it is closed
  (1008, `control`). Reading control frames never delays other
  sockets: they are handled in the socket's own task, and a `sub`'s
  work is bounded by the subscribes in flight.
- **Outbound**: there is no queue to grow. The host owes a channel at
  most one `open`, one terminal frame and one `credit`, the last kept
  as a pair of counters that later credit adds to; `hello` and `going`
  are one each. That is at most three frames per channel of the socket.
- **Order**: the writer sends at most eight control frames, then one
  data message if any channel may send, and so on. Control frames
  cannot starve data, and a terminal frame waits behind at most one
  data message.

### 5. Reconnect

A channel never outlives its socket, and nothing about channels is
stored. When the socket is lost every leg closes (1006 to each actor,
as when a client's connection drops), and the client opens a new socket
and sends a `sub` for each channel it still wants. **Each `sub` resumes
or not on its own**: its position is in its own path, and its front
decides again.

**A client numbers its sockets** (a generation). Every callback of a
channel carries the generation of the socket it came on, and a room
takes frames from one generation at a time. This matters when two
sockets overlap, after `going`:

- the client opens the new socket and subscribes its channels there,
  **at most `hello.pending` at a time**, the rest waiting their turn;
- a room moves to the new generation only when its new channel is
  ready for the app (for the room protocol: its `ready` came and its
  history caught up). From then on frames of the old generation for
  that room are dropped, and the old channel is unsubscribed;
- at `going`'s delay the node closes the old socket whatever is left
  (1012). A room that had not moved yet is then simply reconnecting.

The room's client protocol (ADR 0040, section 6), rule by rule:

| Rule | Kept |
|---|---|
| 1, 2, 3 (`last`, void messages, gaps and `history`) | **Per channel.** Each room has its `last = (e, n)`, its client id and its held frames. The frames are the room's own, unchanged, inside data frames. Two generations never feed one `last`. |
| 4, keepalive | **Per channel**: the `ping` is the edge's, and an edge that says nothing is that edge's fault. No frame 10 s after it: `unsub`, then `sub` again; the socket stays. The socket's own liveness is the host's ping, once per socket. |
| 5, reconnect | The join path and position are **per channel**, in the `sub`'s `p`, never an edge's address. A `closed` with 4801, 4802, 1012 or 1013 resubscribes that channel alone, after the delay rule 5 gives a close of that code (1013 as 4802), with a counter `k` per channel. A lost socket has one counter of its own with the same delays; once it is open again the channels resubscribe, `hello.pending` at a time. A `refused` with `a` waits `a`, then rule 5's delay. |
| 6, HTTP retries | **Per channel**, unchanged: `history` is fetched over HTTP, not over the channel socket. |

The delivery guarantee of that record (at least once, in order, per
room) is unchanged, since a channel is a socket to its edge.

### 6. Limits

**A channel is a socket for every ceiling, and the channel socket is one
more session.**

- The channel socket reserves one session of the node and of the app
  (ADR 0037) at its handshake, as a relay does.
- Each channel reserves one more, here, **from its `sub` until its
  cleanup is done**: pending, open, cancelled and closing channels all
  count, here and in the channel count below. A local leg is also an
  entry of the registry, so it counts in the actor's 1,000 and the
  node's ceiling. A relayed leg costs a session on the owner too, as
  every relay.
- So a client with *n* channels uses *n* + 1 sessions on its node, where
  *n* sockets used *n*. The descriptor budget (two per session) is then
  generous for local legs, which hold no descriptor, and exact for
  relayed ones. `socket_limits.rs` needs no new counter. A `sub` past a
  ceiling is `refused` with `503`.
- **Channels per socket**: 32, `--max-channels-per-socket` (the node
  file's `max-channels-per-socket`), at most 256. **Zero turns channels
  off on the node**: it selects the protocol for nobody, whatever a
  front answers.
- **One channel per actor on a socket.** When the front's answer names
  the actor, and before anything is opened, the host adds that address
  to the socket's set of held actors, in one step under the socket's
  lock. A `sub` that finds it there is `refused` with `409` and `a` of
  1, whether the first is pending, open or closing; two `sub`s in
  flight for one actor therefore cannot both pass. The address leaves
  the set when the channel's cleanup is done, which is when a new `sub`
  for that actor can succeed: a client that resubscribes sooner waits
  `a` and tries again. One connection thus takes one of an actor's
  1,000 places, not 32.
- **Subscribes in flight**: 4 per socket. Each holds a front slot until
  the front's answer, and may wake an actor; a fifth is `refused` with
  `503` and `a` of 1. A cancelled one keeps its place until it ends.
- **A socket with no channel**, pending or open, for 30 s is closed
  (1000, `idle`).
- Per message: unchanged (1 MiB).

**Bytes.** Counts alone do not bound memory, so one socket has an
allowance for what the host queues toward the client:
`--max-channel-bytes-per-socket`, 16 MiB, shared by its legs' queues
and its relayed legs' buffers.

- Each channel has a **reserved share**, the allowance divided by the
  channel limit (512 KiB at the defaults), which no other channel can
  use. A channel may always queue up to its share, and one message
  when it has nothing queued.
- Past its share, a channel queues from what is not reserved for a
  channel that exists, up to today's 4 MiB. When that is used up, a
  local leg's `send` returns `backpressure` and a relayed leg's buffer
  counts as overflowing, earlier than their own bounds.

So one busy channel cannot take what another was promised, and one
connection cannot make the host hold 32 queues of 4 MiB. The worst case
for one channel socket at the defaults, on its node:

| What | Bound |
|---|---|
| Queued toward the client, all channels | 16 MiB, plus one message per channel that had nothing queued |
| Inbound, per channel | 64 KiB window plus one message, and one more for a relayed leg |
| Control frames owed | three per channel |
| Subscribes in flight | 4, each one front slot |
| The handshake's kept headers | at most eight for the front and those the app's rate-limit rules name, within the request head's limit |

A relayed leg's queue on its owner is that node's, bounded there as any
socket's. The node's total is its sessions times these, as before
channels it was its sessions times 4 MiB.

### 7. Mixed versions

**The subprotocol alone carries it. No capability word, no manifest
line, no WIT change.** In the terms of ADR 0043's table:

| Thing | What the previous version does with it | Rule |
|---|---|---|
| `Sec-WebSocket-Protocol: wasmkeep.channels.v1` on a client's upgrade | Reads past it: answers as before, with no protocol selected | No gate; a test, and the client's fallback (section 2) |
| `x-wasmkeep-upgrade: channels` and `channel`, to the front | Never sends them: its front sees `websocket` on the handshake and refuses, and no `sub` exists | Not on a hop: the node that marks the request runs the front. No gate |
| `x-wasmkeep-channels*` in a front's answer | Strips them, as the whole range; the client gets the rest of the answer | No gate |
| A leg to another node | It is the signed relayed hand-off that node already reads and answers, sent only to an owner announcing `handoff` | Nothing new on a hop |
| Deploy manifest | No line: the front accepts each socket | No new number |
| Guest interface | No import, no export, no argument. The two marks and the helpers are the SDK's | None |
| Node file | `max-channels-per-socket`, `max-channel-bytes-per-socket` | New keys: "remove before going back", as that table says |

During a rolling upgrade a client lands on either kind of node at each
connection, and negotiates each time; on an older node it falls back
for 5 minutes. Going back needs nothing: an older node stops selecting
the protocol. An older node that relays a client's upgrade to a newer
owner forwards the header with it; the owner does not select on a
relayed upgrade (section 1).

Why the app's consent is not a manifest line: the front's answer is
already the app's word for each socket, it can depend on who asks, and
it changes with a deploy of the front and nothing else.

### 8. A drain, a rebalance of edges, a node's stop

- **An actor is moved, or its node drains**: its sockets close with
  1012, as today. For a channel that is `closed` with 1012, whether the
  leg was local or relayed. The other channels stay. The client
  resubscribes that channel, and its new leg goes wherever the actor is
  now.
- **Edges are rebalanced** (ADR 0040, sections 7 and 14): an edge whose
  range moved or that drains closes its sockets with 4801. That channel
  is `closed` with 4801 and rejoins through the front's path; the
  client's other rooms are not disturbed.
- **The node holding the channel socket drains**: it accepts no new
  channel socket (503, `Retry-After: 1`, unless it is `stuck` with no
  peer and keeps serving) and refuses new `sub`s with `503`. It sends
  `going` with a delay of 30 s on every channel socket; the client
  moves as [section 5](#5-reconnect) says, and at the delay the socket
  is closed with 1012. Channels to actors handed over close with 1012
  as above, sooner if the hand-over is sooner. A channel socket holds
  no record, so `drained` waits for nothing new.
- **That node stops**: every channel socket closes with 1012 and every
  leg with it: local ones as the sockets they are, relayed ones by the
  relay closing, which the owner delivers to the actor as a client gone.
- **That node's lease runs out**: its local sockets close with 1012
  (ADR 0024), so local legs are `closed` with 1012; the channel socket
  and its relayed legs stay.
- **The owner of a relayed leg stops or dies**: a clean stop closes the
  leg with 1012 and the channel is `closed` with it. A dead owner breaks
  the relay: `closed` with 1006. The client resubscribes; until the
  actor is free it gets `refused` with `503` and `a`, as an upgrade
  does.
- **The node holding the channel socket dies**: the client reconnects
  (section 5). Actors parked there with local legs are free after the
  fence, as ADR 0024, section 4, says; owners of relayed legs see their
  relays cut.

### Metrics

- `wasmkeep_channel_sockets` (gauge) and `wasmkeep_channels{leg}`
  (gauge; `local` or `relayed`).
- `wasmkeep_channel_handshakes_total{outcome}`: `accepted`, `refused`
  (the front did not accept), `off`, `draining`.
- `wasmkeep_channel_subscribes_total{outcome}`: `open`, `refused` (by
  the front or the actor), `path`, `duplicate`, `rate`, `capacity`,
  `unavailable`, `cancelled`.
- `wasmkeep_channel_closes_total{reason}`: `client`, `actor`, `moved`
  (1012), `stalled`, `credit`, `slow` (a relayed leg's buffer),
  `socket` (the channel socket ended).
- `wasmkeep_channel_socket_closes_total{reason}`: `protocol`, `control`,
  `idle`, `going`, `transport`.

## Consequences

- A client holds one connection for every actor it follows, and each
  channel slows, closes and resumes alone.
- Actors, the ownership record, the socket home simulation and every
  format between nodes are untouched. A channel is a socket to its
  actor, and an actor cannot learn otherwise.
- A front must be changed to offer channels: it accepts the socket,
  lists the paths, names the headers it wants again, and hands a `sub`
  off where it means to. Nothing is on by default.
- Channels reach only what a front hands off. A class that clients open
  at `/actor/` keeps plain sockets.
- A rule on WebSocket paths at a proxy does not see a `sub`. The front's
  path list and its own checks replace it.
- A node that holds a channel socket ends its relayed legs instead of
  copying bytes: more work per relayed message than a relay, one
  connection between nodes per relayed channel, and a slow client's
  relayed channel is closed where a local one sees `backpressure`.
- A session is checked at each `sub`, not between them. Ending a channel
  early is the app's, through its actor, on every connection the user
  holds.
- A browser facing an older node pays one failed connection per 5
  minutes before its plain sockets.
- A client library is needed: the frame, the windows, the fallback, the
  generations and the per-channel reconnect are not something a page
  writes by hand.

## Alternatives

- **Select the protocol on any upgrade, with no word from the app**
  (this record's first draft). Any client could then hold a channel
  socket on any app, and an app that never thought of channels had its
  proxy's path rules bypassed.
- **A `sub` under `/actor/`, opened as an outside caller.** Also in the
  first draft. Admission would be the outside one, so not a way around
  an access rule; but a proxy that closes `/actor/` to the outside would
  not see it, and the owner of a relayed outside upgrade answers 101
  before the actor's refusal, so such a channel could only report
  `open` and then `closed`, which a client cannot tell from an open
  that was revoked. One door, the front's, has neither problem.
- **Show the handshake's headers again at every `sub`.** See section 3.
- **Use the socket an older node returns as the first channel.** A
  browser never gets that socket.
- **Authorise the socket once, through the front, then trust its
  `sub`s.** One check for many actors: a front that admits a socket
  would admit every room named later.
- **A `sub` that names an actor (`class`, `name`).** A second way to
  name an actor from outside. A path is what the front already decides
  on.
- **Carry the socket frames to wherever each actor runs** over a new
  hop between nodes. ADR 0024 rejected it for one actor; the relay that
  exists does the same work with no new protocol.
- **Read a relayed leg only when its channel has credit**, so the
  owner's queue is the only one. Its pings and its close would wait
  behind data a client refuses to take.
- **Windows in bytes only.** Empty messages would cost nothing.
- **No windows, only the queues.** The queues isolate a chatty channel,
  but a slow consumer of one channel can then only be slow on the whole
  connection.
- **One pool of queued bytes per socket, with no reserved share.** It
  lets one channel take what the others need.
- **Remember every closed number**, to tell "closed" from "never used".
  Numbers may skip, so the memory has no bound. One mark is enough.
- **A capability word `channels` and a manifest line.** Nothing between
  nodes changes, and the front's answer is the app's consent.
- **Telling the actor** (a channel argument, or a caller on
  `on-websocket-open`). A change of `actor-core` for every built actor,
  for something no actor needs to know.
- **JSON envelopes for data.** Binary messages would need an encoding,
  and every message a parse. Five bytes of header carry both kinds.

## Not decided here

- A lifetime on a hand-off, enforced by the host (section 3).
- Several relayed legs between two nodes over one connection.
- Moving a channel socket to another node without the client
  reconnecting.
- A caller per socket readable by the actor (still as ADR 0027 left it).
- A byte allowance per node for channel sockets, beside the one per
  socket.

## As built

Built in 0.12.0 as decided above, with these choices where the record left
room, and these departures.

**Where the code is.** The frame and its validation are
`channels/frame.rs`; the socket (reader, writer, table and mark, held
actors, windows, each channel's task) is `channels/socket.rs`; the legs are
`channels/leg.rs` and `actor/sockets.rs` (`run_leg`); the front's two marks
and the virtual upgrade are in `front.rs` (`serve`, now generic over the
request body). Authorisation is one function, `open` in
`channels/socket.rs`, in the order of section 3: the listed path (and
never `/actor/` nor `/_wasmkeep/`, raw and resolved, with the rate-limit
rules' own matcher), the channel's session, the rate limits (`admit_ingress`,
the request the host builds for the path, with the socket's peer and the
headers the rules name), then the front. The shared file of malformed
inputs is `conformance/channels/frames.json`; the server and the
TypeScript client run every case of it.

**The leg.** A `sub`'s request carries one extension the wire cannot set
(`SubRequest`): the channel's session, its share of the socket's bytes,
the host's own WebSocket handshake headers, the host's side of a local
leg and the place a relayed leg's connection goes. The front's hand-off
goes through the hand-off's own routing (`hand_off`, `open_socket`) with
nothing copied: where `open_socket` would wait for the client's upgrade
it runs `run_leg` over the channel instead (a local leg: a registry entry
with its own id, opener `Front`, queue, close slot and `deleted` flag);
where it relays, `forward_upgrade` gives the owner's connection to the
channel, which ends it as the WebSocket client, instead of joining a
client connection. `run_socket`, `accept_socket`'s registration, socket
home, the ownership record and the park path are unchanged. The front
claims the actor for the channel (one per actor, `409` with `a` 1) between
its answer and the open, under the socket's lock.

**Departures and choices.**

- A local leg's close discards what its registry queue held, as a plain
  socket's close does; only a message already handed to the channel (one
  at most) goes before `closed` when the window covers it. Section 4 asked
  for every queued message the window covers.
- An `unsub` of an open channel gets `closed` (with the client's code) at
  once; the channel is then *closing* until its close event ran, and its
  place, session and hold on the actor stay taken until then.
- A credit's `n` and `m` are each optional (absent is 0); a credit naming
  neither closes the socket. The host leaves a count of zero out of its
  own credits.
- `refused` after the front's own answer carries its status and
  `Retry-After` and an empty `r`; after the host's (a hand-off refused) the
  first line of the host's text. The front's request counts as `handoff`
  in `wasmkeep_front_requests_total` when it accepts a channel socket or
  hands a `sub` off.
- The headers a rate-limit rule keys on are those of the rules when the
  front accepted the socket; a rule added later and keyed on another
  header finds none there (`400`, as for any request without its key).
- `Host` reaches the front's `wasi:http` request as its authority, not a
  header.
- `going`: a socket checks every second (`ChannelLimits::check_every`) for
  a drain (not when `stuck`), a new deploy of the front (its deployed
  configuration, so a change of the front's secrets alone does not count)
  and a stop. A stop closes the socket with 1012 at once.
- A channel whose window is spent looks at its leg's queue every eighth of
  the stall limit, since nothing else wakes it when the actor queues more.
- The socket's own liveness is the plain socket's: a ping after 25 s of
  silence, closed (1001) after 30 s more. A socket that cannot be written
  for 60 s ends as a plain socket does, by the connection's write-idle
  limit.
- **A budget per process and per app for every socket's queued bytes** was
  added in the same release, against "`socket_limits.rs` needs no new
  counter" and the "Not decided here" item on a per-node allowance: every
  socket's queued bytes are charged, all or nothing, to the socket (4 MiB),
  its app and its process (`--max-queued-bytes-per-node`, 1 GiB; an app
  gets the share of its socket sessions), and past any of them `send`
  returns `backpressure`. A channel's share of its socket's allowance is a
  fourth charge in the same place (`QueuedBytes`). A relayed leg's buffer
  is charged the same way (its own 2 MiB, the app, the process, the
  share), and a message stays charged until the channel socket has
  written it, local or relayed, so no channel byte escapes the ceilings.
  After a security review two more rules were added, so that one client
  cannot pin those shared ceilings for everyone: each client address (an
  IPv4 address or an IPv6 64-bit prefix; a relayed socket's from the forward's
  checked proof, a channel's from its channel socket) holds at most an
  eighth of its app's bytes; and a socket holding nothing may always queue
  one message of up to 16 KiB past the shared ceilings (at most that much
  over them per session). A relayed channel whose buffer meets a shared
  ceiling closes with 1013 and reason `busy` (metric reason `budget`),
  not `slow`, which stays for the channel's own buffer. A process serving
  several apps gives each an equal part of its bytes unless the app has a
  socket ceiling of its own.
- Section 4 says outbound "there is no queue to grow". There is one: the
  refusals of subscribes that never got a place in the table (draining,
  the table full, four in flight, a path the socket may not name) are
  control frames too, and a client reading slowly could keep adding them.
  The control frames a socket owes are bounded at three per channel plus
  64, and past that the socket is closed (1008, `control`). A channel's
  terminal frame drops a data message the writer has not taken yet, so
  nothing follows it; a leg's close first waits for the last message it
  covers to go out.
- The client's close reaches a leg in a slot of its own, beside its
  messages: an `unsub`'s code reaches the actor even when the queue is
  full or the leg's writer waits for the window, and the messages still
  queued are not delivered once the client closed or went.
- One client connection can hold up to 33 sessions (the socket and 32
  channels) and run 4 fronts at once, where a plain socket holds one.
  `--max-channels-per-socket` lowers both; the per-address byte share
  bounds what those sessions queue.
- A `sub`'s path with a backslash, an empty segment, or an escaped slash
  or backslash is refused before any front runs.
- The listed paths allow a `sub` only when both its raw and its resolved
  form match (a raw path whose dot-dot segment leaves a listed prefix does
  not pass for that prefix); a
  closed path (`/actor/`, `/_wasmkeep/`) refuses it when either does.
- A relayed leg pings a silent owner as a socket pings a silent client,
  and gives the leg up (1006) when the owner stays silent, or does not
  answer its close within the close wait: a dead owner never holds a
  channel, its session or its hold on the actor.
- When the channel socket goes, a relayed leg's connection is closed
  (the owner sees a close frame, 1005, rather than a cut, 1006).
- The client switches a room to the new generation when its new channel
  is `open`, not when the room's own `ready` came and its history caught
  up: the room's frames are the application's, inside data frames.
- A channel's path may be a function, asked again at each subscribe, so
  a room puts its position in the query (section 5, rule 5).
- Not built in 0.12.0: the typed Rust client (the TypeScript client is the
  one library); a test against a real browser (test 11: the browser
  behaviour of a handshake without the selected protocol is covered by the
  TypeScript client's tests with a socket that reports no protocol, and an
  older node by a node with channels off); a test of `going` after a
  redeploy of the front. The socket home simulation is not extended: no
  ownership record or hand-off record changed.

## Implementation (to build)

- `front.rs`: the handshake marked `channels` and its accept headers;
  **the virtual upgrade**, one function that runs the front for a `sub`
  from a path and a short header list and returns a hand-off or an
  answer. Today's path (`Upgrade::take`) needs the client's WebSocket
  headers and the connection's upgrade handle, which a `sub` does not
  have, so it cannot be reused by setting a mark.
- `actor/upgrade.rs`: opening a hand-off gives a leg (local, or a relay
  this node ends, with a handshake it makes) instead of answering a
  request. The task that owns an open to its end stays the owner of a
  cancelled one.
- `actor/sockets.rs`: `run_socket` is written over a WebSocket stream,
  and its reader waits for the mailbox. A leg needs that loop apart from
  the transport: a source and a sink of messages, with the pings and
  the close wait left to the channel socket. The open (`accept_socket`,
  the registry entry, the refusal) is used as it is.
- `websocket.rs`: the channel socket's reader (validation, budgets,
  inbound queues), its writer (control first within its turn, one
  message per channel with credit, the close slot whatever the credit),
  the table of live channels with its mark, the held actors, the byte
  allowance. `socket_limits.rs`: one more permit per channel, no new
  counter.
- `actor/socket_owners.rs`, the ownership record and the park path: not
  touched.

## Tests (to build)

Real-code tests on a cluster; the socket home simulation is extended
only if a leg's ownership turns out to differ from a socket's.

1. Two channels on one socket, one given no credit: the other's
   delivery time does not rise; the first one's actor sees
   `backpressure`, and after the write-idle limit only that channel is
   closed. The same with the slow channel relayed: its buffer
   overflows, it alone closes, and the owner's pings were answered
   throughout.
2. An actor closes a channel that has no credit: `closed` arrives at
   once. A client that sends past its window, in bytes or with empty
   messages, loses that channel only; a busy actor on one channel does
   not delay another; a relayed channel's credit stops when the owner's
   mailbox is full.
3. A flood of control frames closes the socket and delays no other
   socket; `sub` and `unsub` in a loop never hold more than the limits;
   data keeps flowing under a stream of `credit` frames.
4. Pending channels: `unsub` before the front answers, before the actor
   answers and after; the socket dropped at each of those points; the
   actor accepting late gets its close event; exactly one terminal
   frame each time, no `open` after it, and every permit back at zero.
5. Two `sub`s in flight whose paths resolve to one actor: one `409`. A
   resubscribe during the first one's cleanup: `409`, then accepted.
6. Authorisation: a front that does not accept gets no channel socket;
   a `sub` under `/actor/` or outside the listed paths (dot segments
   and escapes included) is refused before the front runs; a header not
   named in `keep` never reaches the front on a `sub`, a proxy's header
   included; a front that admits one `sub` and refuses the next; an
   actor closing one user's connections ends those channels alone.
   Negative: a client's own `x-wasmkeep-upgrade` or
   `x-wasmkeep-channels` changes nothing; an upgrade forging the
   front's opener is outside; a message on one channel never reaches
   another channel's actor or client, with numbers reused across
   sockets.
7. The shared file of malformed inputs, against the server and each
   client library: every case of section 2's validation, fragmented
   messages at the limit, invalid UTF-8 in a text data message, numbers
   out of range, windows that would overflow, stale numbers below the
   mark, a high number used to probe the mark.
8. Rate limits: a `sub` over its rule is `refused` with `429` before
   the front runs; a relayed leg is not charged twice.
9. Ceilings: the channel count with pending and closing ones, subscribes
   in flight, the actor's and the node's socket ceilings, the byte
   allowance and the reserved share; sessions return to zero when the
   socket goes, whatever state each channel was in.
10. The node of the socket drained (`going`, the client's move with two
    generations and no frame of the old one applied after the switch,
    1012 at the delay); a channel's actor moved; an owner killed; the
    node's lease lapsing; the front redeployed.
11. Mixed versions, **in a real browser** as well as the library's own
    tests: against a node of the previous version the first attempt
    fails, the plain sockets open, no actor saw the failed attempt, and
    no second attempt comes within 5 minutes; an upgrade offering the
    protocol and relayed by an older node to a newer owner is a plain
    socket; `--max-channels-per-socket 0` selects nothing.
12. A text message shaped like a control frame, sent on a plain socket,
    reaches the actor as a message and nothing else.

An adversarial review of this record, then of the build's
authorisation and socket path.
