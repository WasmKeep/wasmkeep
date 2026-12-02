# 0050. Channels: several actors over one WebSocket

- Status: proposed (2026-12-02), not built
- Milestone: `0.12.0` for this record. The build follows in `0.12.0` or
  in the release after it; the [roadmap](../../ROADMAP.md) says which.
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
channel from a socket), built fronts, the ownership record and the
socket home rules, and the rule that a front decides each open.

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

**A leg is opened by the path that opens a socket today**
(`ActorService::upgrade` and `open_socket`), with the channel in place of
the client's connection:

- **The actor is owned here, parked here, or free**: the leg is an entry
  in this node's socket registry (`websocket.rs`, `Conn`), with its own
  connection id, opener mark, queue and `deleted` flag. A free actor is
  acquired here as an upgrade arriving here would acquire it, the
  placement rules of ADR 0040, section 14, included. To the actor and to
  socket home it is a socket: the actor hibernating with it parks its
  record (ADR 0024), the last one going releases the record, the owner
  sweep reads it.
- **Another node owns the actor**: the leg is the relay that exists. The
  node sends the owner the relayed upgrade of today (signed as ADR 0027
  when the front handed off, with the ingress proof of ADR 0036
  otherwise), and the owner opens an ordinary socket in its own registry.
  **No new hop and no new message between nodes.** One thing differs on
  the relaying side: it does not copy bytes to the client. It is the
  WebSocket client of that leg: it answers the owner's pings, reads its
  close frame and maps messages to and from the channel.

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
wasmkeep.channels.v1` on an upgrade at any path of the app. A node with
channels on answers 101 with that protocol selected, **without running
the front and without opening any actor**. The version is in the token:
a second version is a second token, and a node selects the highest it
knows among those offered.

On a channel socket:

- **A text message is a control frame**: one JSON object with a type
  `t`. An unknown `t` is ignored, so version 1 can gain frames.
- **A binary message is data**: byte 0 is `0x00` for a binary message or
  `0x01` for a text message, bytes 1 to 4 are the channel number
  (big-endian), the rest is the message as the actor sent it or will
  receive it. The 1 MiB limit applies to that rest, so the socket's own
  frame limit is 1 MiB plus 5 bytes.

**Channel numbers** are the client's: 32 bits, from 1, **strictly
increasing on a socket and never reused**. A frame about a closed
channel therefore always means the old one. Connection ids of the
registry never reach the client, and channel numbers never reach an
actor.

Client to server:

| Frame | Meaning |
|---|---|
| `{"t":"sub","c":7,"p":"<path>","w":65536}` | Open channel 7 at `p`, the path and query an upgrade for it would have asked for (at most 8,192 bytes, starting with `/`). `w`, optional: the client's first window ([section 4](#4-independent-backpressure)). |
| `{"t":"unsub","c":7,"code":1000,"r":""}` | Close channel 7, as a client's close frame does (`code` 1000 or 3000 to 4999, `r` at most 123 bytes; both optional). |
| `{"t":"credit","c":7,"n":32768}` | The client can take `n` more bytes on channel 7. |

Server to client:

| Frame | Meaning |
|---|---|
| `{"t":"hello","v":1,"max":32,"pending":4,"w":65536}` | First frame. The limits of this socket ([section 6](#6-limits)) and the window the host gives each channel. |
| `{"t":"open","c":7}` | `on-websocket-open` accepted channel 7. Data may flow. |
| `{"t":"refused","c":7,"s":403,"a":0,"r":"..."}` | Channel 7 was not opened. `s` is the HTTP status the same upgrade would have got, `a` its `Retry-After` in seconds (0: none), `r` a reason of at most 123 bytes. |
| `{"t":"closed","c":7,"code":1012,"r":"..."}` | Channel 7 ended, with the code and reason its socket would have closed with. Sent once, the last frame for that number, also in answer to `unsub`. |
| `{"t":"credit","c":7,"n":32768}` | The host can take `n` more bytes on channel 7. |
| `{"t":"going"}` | This node is leaving ([section 8](#8-a-drain-a-rebalance-of-edges-a-nodes-stop)). |

A refusal is `refused`, not `open` followed by `closed`: the host
waits for `on-websocket-open` before it answers, as a hand-off does
(ADR 0027, "Errors reach the client as HTTP"). **One exception**: a
`sub` under `/actor/` whose actor is on another node. That owner answers
a relayed outside upgrade as it does today, 101 and then a close (1008
with the actor's reason, or 1013 when the actor was evicted meanwhile),
and the node holding the channel socket cannot tell that 101 from an
accepted open. Such a channel is `open`, then `closed` with that code.
Changing the owner's answer would be a new behaviour on a hop
([section 7](#7-mixed-versions)); a client treats a `closed` with 1008
right after `open` as a refusal. Legs opened here, and every leg the
front handed off, are always `refused`. The statuses are that
table's: `403` (an `internal` class from outside, or the actor's
refusal, whose reason is `r`), `404`, `400`, `429` (a rate limit),
`503` with `a` (capacity, the actor unavailable, the owner unreachable,
too many subscribes in flight), `500` (broken hand-off headers), and one
of this record's, `409` (a second channel to one actor,
[section 6](#6-limits)). When
the front answers without handing off, `s` is the front's status and `a`
its `Retry-After`; its body is not read and its instance is stopped at
the head, as for a hand-off.

**A protocol error closes the socket with 1002**: a control frame that
is not a JSON object or lacks what its type needs, a binary message
shorter than 5 bytes or with another first byte, a `sub` whose number is
not above every earlier one, data or `credit` for a number never used in
a `sub`, data for a channel still waiting for its `open`. Data, `credit`
or `unsub` for a channel that has closed is dropped: the two ends can
cross.

**A node of an earlier version does not read the header.** It answers as
it always did, with no protocol selected: at `/actor/<class>/<name>` a
101 and a socket on that actor; at a front path whatever the front
decides (a hand-off and a socket on one actor, or an HTTP answer). The
client sees that no protocol was selected and **falls back to one socket
per actor**. So that the socket it just opened is not wasted or
misread, a client connects at the path of its first channel: with the
protocol selected it then sends that path in a `sub`; without, the socket
it holds already is that channel. A client must never send channel
frames on a socket whose protocol was not selected: they would reach an
actor as messages.

### 3. Authorisation of each subscription

**The handshake authorises nothing.** No front runs for it, and it gives
no access to any actor. It is rate limited and counted
([section 6](#6-limits)), and a channel socket with no channel open or
waiting for 30 s is closed (1000, `idle`).

**Each `sub` is decided as an upgrade at its path would be, by the same
code, and by nothing else.** The host builds the request the upgrade
would have been: `GET <p>`, with the handshake's request headers (its
`Host`, `Origin`, `Cookie`, `Authorization` and the rest, the
`x-wasmkeep-` range stripped as always, the `Sec-WebSocket-*` headers
left out), and then:

- **outside `/actor/`**: sets `x-wasmkeep-upgrade: websocket` and calls
  the front. A hand-off (the three headers of ADR 0027) opens the leg as
  an inside caller's, with the `Front` mark; any other answer is a
  `refused`. A built front needs no change and cannot tell a `sub` from
  an upgrade;
- **under `/actor/<class>/<name>`**: opens the leg as an outside
  caller's (`admit(true)`, the class's access rule, ADR 0010), with the
  `Outside` mark.

There is no third door, and a `sub` names a path, never an actor: only
the front's answer or the `/actor/` route does.

**The mark is the channel's.** Each leg has its own registry entry and
so its own opener: one socket may carry a channel the front opened and
one opened from outside, and every event of each admits as its own
opener. Nothing is authorised once per socket, and one channel's mark,
actor or path is never read for another.

The handshake's headers are kept with the socket for its life and shown
again to the front at each `sub`. They are the client's own, and they
age: a front must check a session at each `sub` against what it knows
now (an expiry, a revocation list), not trust that the cookie was valid
when the socket opened. This is what several sockets opened one after
the other with the same cookie already amount to. A credential a client
wants checked afresh goes in the `sub`'s query.

**An ended grant.** The host keeps no grant: the front's answer is a
decision made once, at the open, exactly as for a socket today. Nothing
checks it again later. A channel ends, alone, when:

- its actor closes it (`websockets.close`): this is how an app revokes.
  The front, or anything inside, calls the actor, which closes the
  connection of the user it no longer admits;
- a deploy makes its class `internal`: a channel opened from outside
  closes at its next event with 1008 (ADR 0013); one the front opened
  stays;
- its actor is deleted, moved or drained (1012 for the last two).

In each case the client gets `closed` for that number, and the other
channels of the socket are not touched. A lifetime set by the front on a
hand-off (a channel that expires by itself) is not decided here: it
would have to hold on plain sockets and on every node, so it would need
a capability word.

**Rate limits (ADR 0036) are counted per subscription.** The handshake
is charged once, as the request it is. Each `sub` is charged as a `GET`
of its path against the app's rules, before the front runs or an actor
wakes, with the socket's TCP peer for an `ip` key and the handshake's
header for a `header` key. Over the limit: `refused` with `429` and `a`.
A relayed leg carries the signed client identity and its charged bit, as
a relayed upgrade does. A client's first channel on a node with channels
is thus charged twice at one path (the handshake, then its `sub`); rules
on socket paths should allow for it.

### 4. Independent backpressure

One TCP connection has one flow control, so a client that reads slowly
slows everything. To make one channel slow without the others, **each
channel has a window of its own, in each direction, counted in message
bytes**.

**Host to client.** A leg's queue is the socket queue of today: 256
messages or 4 MiB, and `send` past it returns `backpressure` to the
actor. The writer of the channel socket takes a message from a leg only
when that channel's window is above zero and the socket can be written,
one message per channel in turn, control frames first. The window starts
at the `sub`'s `w` (65,536 when absent), grows by each `credit` and is
capped at 4 MiB outstanding. It may go below zero by one message.

So a client that stops granting credit on a channel stops that channel
only. Its messages wait in its own queue, its actor sees `backpressure`
when the queue is full and does what it would do for a slow socket (the
room's edge sends `behind`, then closes with 4802, ADR 0040), and no
other channel waits behind it. A relayed leg is read only when its
channel may write, so the queue that fills is the owner's, where the
actor sees it.

**The bound.** For a channel the host holds at most its queue (256
messages or 4 MiB; for a relayed leg that is on the owner, plus one
message in hand here), and the client at most its window plus one
message. There is no pool shared between channels, since a shared pool
is how one channel would starve another.

**What the client is told.** Nothing while a channel only waits. If a
channel has messages queued and gets no credit for the write-idle limit
(60 s), the host closes it: `closed` with 1008 and `stalled`, and its
actor's close event. If the socket itself cannot be written for that
long, it ends as a socket does today, and every leg closes with 1006.

**Client to host.** A client's message becomes one event of its actor,
in order, as today; today the reader waits for the mailbox, which would
block every channel behind one busy actor. On a channel socket the
reader never waits: each channel has an inbound queue and the client a
window for it, given in `hello` (`w`, 65,536) and renewed by the host's
`credit` as each message is handed to the mailbox. A client sends on a
channel only while its window is above zero. One that sends more gets
that channel closed (1008, `credit`), not the socket. The host therefore
holds, per channel, at most the window plus one message. An actor whose
mailbox refuses the event closes that channel with 1013 or 1011, as it
closes a socket.

### 5. Reconnect

A channel never outlives its socket, and nothing about channels is
stored. When the socket is lost every leg closes (1006 to each actor,
as when a client's connection drops), and the client opens a new socket
and sends a `sub` for each channel it still wants. **Each `sub` resumes
or not on its own**: its position is in its own path, and its front
decides again.

The room's client protocol (ADR 0040, section 6), rule by rule:

| Rule | Kept |
|---|---|
| 1, 2, 3 (`last`, void messages, gaps and `history`) | **Per channel.** Each room has its `last = (e, n)`, its client id and its held frames. The frames are the room's own, unchanged, inside data frames. |
| 4, keepalive | **Per channel**: the `ping` is the edge's, and an edge that says nothing is that edge's fault. No frame 10 s after it: `unsub`, then `sub` again; the socket stays. The socket's own liveness is the host's ping, once per socket. |
| 5, reconnect | The join path and position are **per channel**, in the `sub`'s `p`, never an edge's address. A `closed` with 4801, 4802 or 1012 resubscribes that channel alone, after the delay rule 5 gives a close of that code, with a counter `k` per channel. A lost socket has one counter of its own with the same delays; once it is open again every channel resubscribes at once (the socket's delay was the jitter). A `refused` with `a` waits `a`, then rule 5's delay. |
| 6, HTTP retries | **Per channel**, unchanged: `history` is fetched over HTTP, not over the channel socket. |

The delivery guarantee of that record (at least once, in order, per
room) is unchanged, since a channel is a socket to its edge.

### 6. Limits

**A channel is a socket for every ceiling, and the channel socket is one
more session.**

- The channel socket reserves one session of the node and of the app
  (ADR 0037) at its handshake, as a relay does.
- Each channel reserves one more, here. A local leg is also an entry of
  the registry, so it counts in the actor's 1,000 and the node's
  ceiling. A relayed leg costs a session on the owner too, as every
  relay.
- So a client with *n* channels uses *n* + 1 sessions on its node, where
  *n* sockets used *n*. The descriptor budget (two per session) is then
  generous for local legs, which hold no descriptor, and exact for
  relayed ones. `socket_limits.rs` needs no new counter. A `sub` past a
  ceiling is `refused` with `503`.
- **Channels per socket**: 32, `--max-channels-per-socket` (the node
  file's `max-channels-per-socket`), at most 256. **Zero turns channels
  off**: the node selects the subprotocol for nobody, and clients fall
  back.
- **One channel per actor on a socket.** A `sub` that resolves to an
  actor this socket already has a channel on is `refused` (`409`). One
  connection can thus take one of an actor's 1,000 places, not 32.
- **Subscribes in flight**: 4 per socket. Each holds a front slot until
  the front's answer, and may wake an actor; a fifth is `refused` with
  `503` and `a` of 1.
- Per message and per queue: unchanged (1 MiB, 256 messages or 4 MiB).

What grows is what one connection can hold: up to 32 queues of 4 MiB
where a socket had one. The node's total is bounded as before, by its
sessions; `--max-connections` no longer bounds sockets per client as
tightly, and the per-app rate limits on socket paths are the control
for that.

### 7. Mixed versions

**The subprotocol alone carries it. No capability word, no manifest
line, no WIT change.** In the terms of ADR 0043's table:

| Thing | What the previous version does with it | Rule |
|---|---|---|
| `Sec-WebSocket-Protocol: wasmkeep.channels.v1` on a client's upgrade | Reads past it: answers as before, with no protocol selected | No gate; a test, and the client's fallback (section 2) |
| A leg to another node | It is the relayed upgrade that node already reads, answered as it answers one today (section 2's exception follows from that); a hand-off's relay is still sent only to an owner announcing `handoff` | Nothing new on a hop |
| An `x-wasmkeep-*` header | None is added | None |
| Deploy manifest | No line: an app does not declare channels, its front decides each `sub` | No new number |
| Guest interface | No import, no export, no argument | None |
| Node file | `max-channels-per-socket` | A new key: "remove before going back", as that table says |

During a rolling upgrade a client lands on either kind of node at each
connection, and negotiates each time. Going back needs nothing: an older
node stops selecting the protocol, and the clients it receives fall
back. An older node that relays a client's upgrade to a newer owner
forwards the header with it; the owner does not select on a relayed
upgrade (section 1), so that socket is a plain one.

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
- **The node holding the channel socket drains**: it selects the
  protocol for no new socket (503, `Retry-After: 1`, unless it is
  `stuck` with no peer and keeps serving) and refuses new `sub`s with
  `503`. It sends `going` on every channel socket. A client then opens
  a socket elsewhere, subscribes its channels there and closes the old
  one, channel by channel, so no room is left without a channel in
  between. Channels to actors handed over close with 1012 as above;
  relayed legs keep working until the node stops. A channel socket holds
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
- `wasmkeep_channel_subscribes_total{outcome}`: `open`, `refused` (by
  the front or the actor), `rate`, `capacity`, `unavailable`.
- `wasmkeep_channel_closes_total{reason}`: `client`, `actor`, `moved`
  (1012), `stalled`, `credit`, `socket` (the channel socket ended).

## Consequences

- A client holds one connection for every actor it follows, and each
  channel slows, closes and resumes alone.
- Actors, fronts, the ownership record, the socket home simulation and
  every format between nodes are untouched. A channel is a socket to its
  actor, and an actor cannot learn otherwise.
- A node that holds a channel socket ends its relayed legs instead of
  copying bytes: more work per relayed message than a relay, and one
  connection between nodes per relayed channel.
- Anyone can open a channel socket, as anyone can open a connection. It
  grants nothing, costs one session, and is closed after 30 s without a
  channel.
- A session checked from the handshake's cookie is checked at each `sub`,
  not between them. Ending a channel early is the app's, through its
  actor.
- A client library is needed: the frame, the windows, the fallback and
  the per-channel reconnect are not something a page writes by hand.

## Alternatives

- **Authorise the socket once, through the front, then trust its
  `sub`s.** One check for many actors: a front that admits a socket
  would admit every room named later. Each `sub` is the unit an app
  already knows how to check.
- **A `sub` that names an actor (`class`, `name`).** It would be a
  second way to name an actor from outside, beside the front's answer
  and `/actor/`. A path is what both already decide on.
- **Carry the socket frames to wherever each actor runs** over a new
  hop between nodes. ADR 0024 rejected it for one actor; the relay that
  exists does the same work with no new protocol.
- **No windows, only the queues.** The queues isolate a chatty channel,
  but a slow consumer of one channel can then only be slow on the whole
  connection.
- **A shared pool of queued bytes per socket.** It bounds one
  connection more tightly, and lets one channel take what the others
  need.
- **A capability word `channels` and a manifest line.** Nothing between
  nodes changes and no app declares anything, so there is nothing for
  them to gate.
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

## Implementation (to build)

- `actor/sockets.rs`: `run_socket` is written over a WebSocket stream,
  and its reader waits for the mailbox. A leg needs that loop apart from
  the transport: a source and a sink of messages, with the pings and
  the close wait left to the channel socket. The open
  (`accept_socket`, the registry entry, the refusal) is used as it is.
- `actor/upgrade.rs`: `open_socket` gives a leg (local, or a relay this
  node ends) instead of answering a request; the handshake selects the
  protocol before the front or `/actor/` routing sees the request.
- `websocket.rs`: the channel socket's reader, its writer (one message
  per channel with credit, in turn) and the table from channel numbers
  to legs. `front.rs`: a `sub` as a marked request. `socket_limits.rs`:
  one more permit per channel, no new counter.
- `actor/socket_owners.rs`, the ownership record and the park path: not
  touched.

## Tests (to build)

Real-code tests on a cluster; the socket home simulation is extended
only if a leg's ownership turns out to differ from a socket's.

1. Two channels on one socket, one given no credit: the other's
   delivery time does not rise; the first one's actor sees
   `backpressure`, and after the write-idle limit only that channel is
   closed.
2. A client that sends past its window loses that channel only; a busy
   actor on one channel does not delay messages to another.
3. A front that admits one `sub` and refuses the next; a class made
   `internal` closes the outside channel and keeps the front's on the
   same socket; an actor closing one user's connection ends that channel
   alone.
4. Every protocol error of section 2 closes with 1002; a number is
   never accepted twice; data for a closed channel is dropped; a text
   message shaped like a control frame, sent on a plain socket, reaches
   the actor as a message and nothing else.
5. Rate limits: a `sub` over its rule is `refused` with `429` before
   the front runs; a relayed leg is charged once.
6. Ceilings: the channel count, one channel per actor, subscribes in
   flight, the actor's and the node's socket ceilings, each `refused`
   with its status; sessions return to zero when the socket goes,
   whatever state each channel was in.
7. The node of the socket drained (`going`, then 1012 at stop); a
   channel's actor moved (1012 on that channel, the new leg relayed);
   an owner killed (1006, then `503` until the actor is free); the
   node's lease lapsing.
8. Mixed versions: a client against a node of the previous version
   falls back, at `/actor/` and at a front path; an upgrade offering the
   protocol and relayed by an older node to a newer owner is a plain
   socket; `--max-channels-per-socket 0` selects nothing.
9. The client library against shared vectors of the frame, in each
   language that has one.

An adversarial review of this record, then of the build's
authorisation and socket path.
