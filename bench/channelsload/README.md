# channelsload: the room's client protocol per channel

The load generator for [`bench/channels-room`](../channels-room/README.md), and
`bench/channels_check.py`, which judges several generators' files together.

Each client is one channel socket (`wasmkeep.channels.v1`) holding two
channels, one to a `cha` room and one to a `chb` room (client `i` takes
`cha-K` and `chb-K`, `K = i % rooms`). Each channel follows the room's client
protocol of ADR 0040, section 6, as ADR 0050, section 5, keeps it per
channel:

- the SDK's own channel client (`sdks/typescript/src/channels-client.ts`)
  and room receiver (`Receiver` in `room-client.ts`), bundled from the tree
  with the SDK's esbuild: the `last` position, void messages, gaps and their
  recovery by `history` over HTTP (429 and 5xx retried, the page halved after
  a 5xx), are the library's, not a copy;
- a channel closed with 4801, 4802, 1012, 1013 or 1006, or refused with
  `503`, `409` or `429`, subscribes again by the library's delays, its
  position in the `sub`'s path; one closed with a code the library treats as
  final (1008 `stalled` or `credit`, 1011) subscribes again here, after 1 s;
  4403 (the app's revoke) ends it;
- a ping on the channel after 45 s of silence, a new channel if nothing
  comes 10 s later (rule 4);
- no plain fallback: a failed handshake (a node down or draining) is
  counted, and the channel socket is tried again; a node that answers
  without selecting the protocol is counted as an error.

Counted per channel, as `bench/room-group.mjs` counts them for one room:
deliveries, **gaps** (void numbers after recovery), **repeats** (a number the
application was handed twice, `bench/room-order.mjs`), resets, discards,
history requests and recovered pages, resubscribes, every `closed` code and
`refused` status the host sent, and messages of another room (`misrouted`).
Delivery latency is measured on the messages this process published, on its
own clock, in a histogram per group.

Publishers: one per published room, `--rate` messages a second, each publish
retried under its id for 30 s (`bench/room-publish.mjs`); one never
acknowledged is **unacknowledged**. `--publish I/N` gives each of N
generators its share of rooms (both groups), so every generator measures
latency on both.

## Phases

`--phases name:SECONDS,...` runs in order; `name:signal` lasts until the
process gets `SIGUSR1` (a step done by hand or by a script: a rolling
restart). Four names act; the others only label the lines:

- `join`: the clients are admitted evenly over the phase (without it, all at
  the start);
- `slow`: `--slow-share` of the clients (a third by default) withhold credit
  on their `cha` channel: the client's `credit` frames for it are held back
  in the socket and sent at the phase's end. The host then closes a starved
  channel (1008 `stalled` after its write-idle limit, 1013 for a relayed
  leg's buffer, 4802 from the edge), and it subscribes again, still starved,
  until the phase ends. Their `chb` channels go on, and are what the phase
  measures;
- `revoke`: `--revoke` users (never slowed, their `cha` channel ready) are
  revoked on their `cha` room;
  for each, the line says whether that channel got its one terminal frame
  (4403), whether the socket stayed open, how long after the close the same
  socket's `chb` delivered a message, and its gaps and repeats since.

After each phase the room heads are read (each room's `stats` route) and, `--settle`
seconds later, every channel not at its room's head is listed as
**incomplete**, with `slow` set for a `cha` channel whose credit was held
back, in the slow phase's own check only (its client's `chb`, and every
later phase, count). History requests take one of `--history-concurrency`
slots each (not one per recovery, so a room retrying holds none while it
waits); the wait for a slot is in the `generator` lines.

## Output

One JSON object per line (`--out`, which must not exist):

| `t` | When | What |
| --- | --- | --- |
| `start` | first | the settings, phases, rooms published, commit |
| `window` | every `--window` s, per group | deliveries, gaps, repeats, ready channels, latency `{count, p50_ms, p99_ms, max_ms}`; `cha` split into slowed and not |
| `generator` | every `--window` s | CPU, RSS, event-loop delay, history requests in flight, socket counters; `saturated` when the generator, not the server, may be the limit |
| `phase` | each phase's end | its name, start and end |
| `publish` | each phase's end, per published room | acknowledged, unacknowledged, failed attempts, highest position acknowledged |
| `complete` | `--settle` s after each phase | channels checked, heads unknown, the incomplete ones |
| `revoke` | at the end, per revoked user | as above, and `ok` |
| `channel` | at the end, per channel | every count above and the last position |
| `end` | last | totals, generator validity |

`--trace` adds an `event` line for each open, close, refusal, `going`,
control frame of the room and resubscribe. The process exits 1 on a gap, a
repeat, a misrouted message, an unacknowledged publish, an incomplete
channel in a judged phase (`--judge`; by default every phase of a fixed
length: a signal phase is where something outside happens), a failed revoke
or a node that did not select the protocol.

## Checking several generators

```sh
python3 -I bench/channels_check.py [--loss-phases hold,post] [--p99-ms 1000] \
  [--revokes 20] g0.ndjson g1.ndjson g2.ndjson
```

`losses` (gaps, repeats, misrouted over every channel; unacknowledged and
incomplete in the loss phases), `slow` (each file's worst `chb` window p99 in
the slow phase) and `revoke` (each revoke line, and how many), each `ok`,
`MISS` with what missed, or `skipped` when the files have no such phase.
Exit 0 when nothing missed. Its own test: `python3 -I bench/test_channels_check.py`.

## A one-node dry run

Node 22 or later, `npm ci` in `sdks/typescript`, the app built
([`bench/channels-room`](../channels-room/README.md#build)) and served on one
node at `127.0.0.1:8080` as its README says. Then, about 40 s:

```sh
node bench/channelsload/channelsload.mjs --url http://127.0.0.1:8080 \
  --out target/channels-room/g0.ndjson --clients 6 --rooms 2 \
  --phases join:5,hold:10,slow:15,revoke:10
python3 -I bench/channels_check.py target/channels-room/g0.ndjson
```

A 15 s slow phase does not reach the host's 60 s write-idle limit; give it
80 s to see the starved channels closed (1008) and resubscribed. To go
through a node restart, add a signal phase, restart the node (same data
directory) while it runs, then signal the generator:

```sh
node bench/channelsload/channelsload.mjs --url http://127.0.0.1:8080 \
  --out target/channels-room/g1.ndjson --clients 6 --rooms 2 \
  --phases join:5,hold:10,restart:signal,settle:10,post:15,slow:80,revoke:15 &
# ... stop the node, start it again, then:
kill -USR1 %1
```

Each channel then gets `closed` 1012 from the stopping node, subscribes
again with its position once the node is back, and recovers what it missed
by `history`. Through the restart the library's backoff grows while the
handshakes fail, so a channel can wait tens of seconds after the node is
back: completeness is judged in the phases after it.

## Three nodes

Serve the app on each node ([cluster deploy](../channels-room/README.md#a-cluster)),
then run one generator per load machine, each with its own `--id` and its
share of the publishers, all of them given every node. Client `i` keeps the
node `i % targets` for its whole run, as `bench/room-group.mjs` does: when
that node restarts its channels wait for it, and the sockets stay spread
over the nodes afterwards (the `generator` lines count them per target in
`sockets_by_target`). `--rotate` moves a failing client to the next node
instead.

```sh
# on load machine I of 3 (I = 0, 1, 2), from a checkout with sdks/typescript npm ci'd
ulimit -n 65536
node bench/channelsload/channelsload.mjs \
  --url https://node1.example --url https://node2.example --url https://node3.example \
  --id gI --clients N --rooms R --publish I/3 \
  --phases join:120,hold:300,restart:signal,settle:60,post:120,slow:120,revoke:60 \
  --revoke K --out gI.ndjson
```

Each group has `R` rooms with one publisher each (`--rate` messages a
second), the publishers split over the three generators by `--publish`;
client `i` of every generator joins pair `i % R`, so with `N` a multiple of
`R` every pair gets the same number of clients. The slow phase must outlast
the host's 60 s write-idle limit to close starved channels. Send `SIGUSR1` to
every generator when the step done by hand (here a rolling restart, one node
at a time) is over. Then gather the files on one machine and run
`bench/channels_check.py` on them, with `--loss-phases` naming the phases
where nothing may be lost and `--revokes` the total wanted. Latency is
measured on each generator's own clock; nothing assumes the machines'
clocks agree.

## Tests

```sh
node --test bench/test/*.test.mjs        # needs npm ci in sdks/typescript
python3 -I bench/test_channels_check.py
```

`scripts/check.sh` runs both when these files change.
