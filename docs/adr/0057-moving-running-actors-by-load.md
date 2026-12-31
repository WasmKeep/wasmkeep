# 0057. Moving running actors by load

- Status: accepted (2026-12-18, proposed and reviewed the same day),
  built behind `--rebalance-by-load`, off by default; see
  [As built](#as-built). Statements marked *(inferred)* were not read in
  the code; numbers marked *(chosen)* are first values, not measured.
- Milestone: `0.17` (the releases that follow `0.16`): this record, then
  the build behind a setting that is off.
- Follows: [ADR 0041](0041-placement-at-wake-up.md) (the load line, the
  fill, placement at wake-up),
  [ADR 0017](0017-moving-one-actor.md) (the move and the take call),
  [ADR 0040, section 14](0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)
  (the rebalance after a rejoin: the pass, its pauses, its pacing, the
  move started from memory),
  [ADR 0014](0014-draining-a-node-and-moving-an-actor.md) (drains),
  [ADR 0020](0020-one-lease-per-node.md) (one holder at a time),
  [ADR 0032](0032-external-databases-and-brokers.md) (transactions across
  calls) and [ADR 0055](0055-pool-limits-for-a-whole-cluster.md) (claims).
- Amends, when built:
  - ADR 0041: "the load rule never moves a running actor" holds for
    placement; this record adds a second rule that does, with the setting
    on. Simulation property 3 ("nothing resident moves") holds with the
    setting off.
  - ADR 0040, section 14: the pass gains a second kind of move, which
    shares its budgets ([section 7](#7-with-the-rebalance-after-a-rejoin)).
  - ADR 0017, "What a move does not promise": an operator's move onto a
    node that stays loaded can be undone by this rule after the rest time.
- **No new protocol step**: no WIT change, no bucket key, no format row,
  no gate, no change to the take call. One capability word and one key on
  the load line ([section 10](#10-the-word-the-setting-and-mixed-versions)).
  The node's own code gains pieces that do not exist yet
  ([What the build adds](#what-the-build-adds)).

## Context

Placement at wake-up (ADR 0041) decides where an actor nobody holds
starts. It moves nothing that runs, and says so: "a cluster whose actors
never hibernate does not fill a new node at all". Three situations leave
one node holding most of an app's residents for as long as they stay
busy:

- a node joins, or comes back from a restart, under actors that are
  called often enough never to hibernate;
- a rolling restart: each drain hands a node's actors to the others, and
  the node comes back empty;
- two nodes fail or restart together, and the third takes over
  everything a request reaches.

The only tools today are a drain and `wasmkeep actor move`, both an
operator's. Spread classes (a big room's edges) have their own automatic
rule, by name: they return to their home (ADR 0040, section 14).

Everything a move needs exists. An owner can move an actor it holds
from memory, with no move key: close its sockets, flush, record the
move, release, send the target a signed take call. That sequence is what
the rebalance after a rejoin runs for a spread actor, and nothing in it
is a spread class's own: read in the code, `move_resident`
(`actor/moving.rs`) takes an address, a target and a key for the attempt,
and reads neither the class nor the home. It does read the key: a key
that starts with `rebalance/` is what keeps an attempt "still wanted"
without an operator's request, so a move by load uses that prefix or the
check is widened to its own. The rebalance's `move_home` adds a log line
and its metric. On the target, a take of an actor of a class that does
not spread already records when it arrived (`take_here`); that record is
kept 60 s today, not the rest time of section 3
([What the build adds](#what-the-build-adds)). What is missing is a rule that
says **when a node should give actors away because of its load, which
ones, to whom, and how slowly**. This record is that rule and nothing
else.

## Decision

With the setting on, a node whose resident fill has stayed above the
app's fill over the cluster, and more than 25 % above a peer's, for five
minutes moves actors it holds to peers that stay at or under the
cluster's fill and at 80 % of its own or less: at most 20 a
minute, none taken twice within ten minutes, never one that is in an
event or otherwise held, and nothing while any node of the app drains,
is not serving or is away. A move is the existing one. Off by default.

### 1. The measure

The measure is the **resident fill** of ADR 0041, section 2, for this
app on this node: `actors * 1000 / (actors + actor_room)`, in
thousandths, integer arithmetic, rounded down. A node reads its own from
memory. It reads its peers' from their heartbeats, and only while
**fresh**: first seen less than three heartbeat periods ago on this
node's monotonic clock (9 s at the default 3 s period), as ADR 0041,
section 3.

The **cluster fill** `m` is the same ratio over the nodes that count:
`1000 * Σ actors / Σ (actors + actor_room)`, rounded down. The nodes
that count are this node and every live peer of the app. If one of them
has no fresh load with both room fields, `m` is **unknown**, and unknown
means no move.

For the trigger only, a peer's last load stays usable for **five**
periods (15 s): one or two late heartbeats do not make `m` unknown. A
target is still chosen on a fresh load only (section 3).

`actor_room` is bounded by the process, which several apps can share
(ADR 0041, section 2), so one app's fill moves when another app of the
process wakes or hibernates actors. The rule reads each app's fill as
placement does; the simulation has a case for it
([Tests](#tests)).

Why residents, and not a rate:

- It is the measure placement uses. Two rules that move the same actors
  on two measures could pull against each other: one sending busy actors
  one way while the other sends wake-ups back. On one measure both only
  ever send from a fuller node to an emptier one.
- A move changes it by exactly one, on both nodes, at once. The rates on
  the load line (`events_per_min`, `front_per_min`) lag by a minute, and
  one hot actor can be most of a node's rate: moving it moves the hot
  spot, and the rule would chase it.
- It is what the three situations of Context have in common.

What it does not see is in [Not decided here](#not-decided-here): a node
whose few actors are each very busy is not "loaded" by this measure.

### 2. The trigger

Once per heartbeat period, in the loop that runs the rebalance pass, a
node with the setting on computes, for each app, its fill `s` and the
cluster fill `m`. It is **above** when all three hold:

1. **Floor.** `s >= 200`: a node under a fifth of its capacity gives
   nothing away, as it places nothing (ADR 0041, section 5, rule 1).
2. **Above the mean.** `s > m`.
3. **Margin.** Some peer that counts has a fill `c` with
   `s * 4 > c * 5`: this node is more than 25 % above it, placement's
   band (ADR 0041, section 5, rule 3).

The margin is against a peer, not against the mean, because of what the
mean hides. With `N - 1` equal nodes at fill `s` and one that just
joined at 0, `m` is `s (N - 1) / N`: no node is 25 % above the mean once
there are five nodes or more, and the empty one would never be filled.
Against the lightest peer, each of the others is above, whatever `N`.
The mean keeps its part: a node at or under it never gives. The margin
is judged against the lightest peer that counts, whether or not that
peer can receive now (it may lack the word, or room): the node is then
above, finds no target, and says so (`no_target`).

The node may move by load only once it has been above **without a break
for 300 s** *(chosen)* on its own monotonic clock. The count starts
again when a look finds the node not above, when the pass is paused for
one of the reasons of [section 6](#6-pauses) that restart it, or when
`m` has been unknown for 60 s. It does **not** start again because a
peer is suspected or backed off, a heartbeat is late, or a take failed:
those are ordinary in a working cluster, and a count that any of them
reset would seldom reach 300 s. The time is read from the clock at each
look, not counted in looks: the loop also runs each time a move ends.
The count is kept in memory: a process that restarts starts again.

Moves go on, at the pace of section 4, for as long as the node stays
above. They stop at the first period in which it is not; a new start
needs a new 300 s.

So the band is where moves stop, and the time is what keeps a burst of
wake-ups, a deploy or a restart from starting any. A node that joins
changes `m` at its first heartbeat; the others, if that puts them above,
start five minutes later, when the joiner has long settled.

### 3. Which actors, and where

**An actor may be moved by load** when all of these hold at the pass:

- this node holds it resident, under a valid node lease, and has held it
  for at least 300 s *(chosen)*. An actor that woke a moment ago was put
  here by placement, on a newer view than this rule's. The node does not
  record today when it acquired an actor: the build adds that;
- its class does not spread, and is not one of a pair kept apart (ADR
  0041's amendments): a rule about names already chose those actors'
  nodes, and this one does not argue with it;
- it was not acquired here through a take call in the last **600 s**
  *(chosen)*: the **rest time**. A take is how a move arrives: this
  rule's, an operator's, a rebalance's. A drain's hand-over does not
  arrive by a take (the draining node releases, and the peer acquires at
  the next event), so after a rolling restart the actors a node received
  from a drain are protected only by the 300 s they must first be
  resident here, and by the 300 s above, not by the rest time. The node that took an actor remembers when, for 60 s today (the
  rebalance's stay); the build keeps each entry for the longer of the
  two, and the rebalance's own check stays at 60 s;
- no event of it runs and none waits in its mailbox. This covers a
  transaction (ADR 0032): one is rolled back at the end of the event
  that opened it, so an actor between two events holds none;
- nothing else holds it: a move under way, an operator's move request,
  a restore, a delete of the actor or of its app (a take of a deleted
  actor is refused, and a refused take would blame a healthy target), a
  hold parked for its sockets (ADR 0024), or a backoff after a move from
  this node that did not finish;
- it has at most **100 open sockets** *(chosen)*. The move closes them
  (section 5), and a room with thousands of clients is one resident: no
  count of residents is worth that reconnect.

Among those, the pass takes the actors with no socket first, then the
others by socket count, each group in the order of their addresses.
Address order means the same actors are looked at first every time; the
rest time and the 300 s here are what stop one actor being moved over
and over. Another order (the longest here, the smallest database) is
[not decided](#not-decided-here).

**The look is advisory.** Between the look and the move's job an event
can arrive. The move closes the actor's sockets first and then waits for
its job behind the queued events: the 30 s cover the queue and the job's
start only. A job that started is waited for, however long its flush and
its release take, and it looks once more, after the flush, whether the
node drains, an operator's request was withdrawn or the target can no
longer take actors, keeping the actor if so. An event that runs past the 30 s ends the move `busy`, with the
sockets already closed and the actor still here. That costs those clients one reconnect for nothing,
and the actor a backoff. It is the existing move's behaviour, met more
often by a rule that picks actors itself.

**A peer may receive it** when all of these hold in this node's view:

- it is live, serves the same app, shows `serving`, is not asked to
  drain, can be reached, answers take calls, and has been seen `serving`
  without a break for three heartbeat periods (the rebalance's target
  conditions);
- it announces the word of section 10;
- its load is fresh, it has resident room, and its socket fill is below
  800 (ADR 0041, section 4);
- it is not suspected, and not backed off after a failed take or
  forward. This takes it out as a target for that time and does nothing
  else: no pause, and no new 300 s;
- **it stays at or under the cluster's fill, and at 80 % of this node's
  fill or less, with this actor**: with `actors` and `actor_room` from
  its heartbeat, `k` the moves by load this node has started toward it
  since that heartbeat was first seen, and `g = min(m, s * 4 / 5)`,
  `(actors + k + 1) * 1000 <= g * (actors + actor_room)`;
- **this node's share of its gap is not used up**: with
  `t = g * (actors + actor_room) / 1000`, rounded down, this node starts
  at most `(t - actors) / (N - 1)` moves toward it per heartbeat of it,
  rounded down, `N` being the nodes that count. A share of 0 moves
  nothing: there is no minimum of one, as in ADR 0041;
- for every binding with a `pool-total` that the actor's class uses, its
  lease shows a claim above 0 (ADR 0055, section 2): an actor is not sent
  where it could not use its database.

The target is chosen as placement chooses: the two highest rendezvous
weights for the actor's address among those peers, then the lower
estimated fill, then the higher weight. With no such peer the actor
stays, and the pass looks at the next one.

**Direction.** Every move by load leaves a node above the cluster's
fill and goes to a node that, by the sender's estimate, stays at or
under it, across a gap of more than 25 %. A node at or under the mean
never gives; a node above it never receives. Both are judged in the
sender's view: two nodes whose views differ can for a moment each see
the other differently, which the limits of section 4 bound. Moves end
when no node
above the mean is more than 25 % above a node under it: the band
placement narrows a gap to, reached here for actors that do not wake.

### 4. The limits, with their numbers

| Limit | Value | Counted |
|---|---|---|
| Time above before the first move | 300 s | per app, read from the node's monotonic clock at each look |
| Moves by load started | **20 a minute** per app and node: at least 3 s on the clock between two starts, no burst *(chosen)*. Not "one per look": the loop looks again each time a move ends | whatever their outcome |
| Moves in flight | 2 per app and node, **shared** with the rebalance's moves home (ADR 0040, section 14) | |
| Sockets closed | 500 per heartbeat period per app and node, **shared** with the rebalance; a move that goes over puts the next period in deficit | what a move closed |
| Sockets on one moved actor | at most 100 | at the pass |
| Rest time | 600 s after any take | on the node that took it, in memory |
| Resident here before a move | 300 s | |
| Toward one target | this node's share of its gap, per heartbeat of the target | section 3 |

On `N` nodes at most `20 (N - 1)` moves by load start per minute for an
app in the whole cluster while views agree: a node above is never a
target, and at least one node is at or under the mean. The values are
constants in the first build, not settings.

**Small capacities.** The share rounds down, so a sender stops up to
`N - 2` residents short of `t` for a target, as placement does. A node
can then be above with nothing it may send: the status says `above`,
`wasmkeep_load_moves_kept_total{reason="share"}` counts it, and nothing
moves. That is the rule at rest, not a fault.

**How long it takes.** A node that must give `e` residents to reach the
band needs about `300 s + e / 20` minutes. Three nodes of equal
capacity, one holding all 3,000 residents: it gives until the two others
stand at 80 % of it, at about 1,154 against 923 each, so about 1,846
moves, 92 minutes after the first five *(derived)*. Five nodes of 1,000
residents each and a sixth that joins empty: each gives about 138, the
joiner ends near 690 against 862, about 7 minutes after the first five,
since five nodes give at once *(derived)*. These figures assume every
take succeeds; a failed take costs its 3 s and takes its target out for
a heartbeat horizon or more. This is slow on purpose: every move
restarts an actor's instance and costs its callers a wait (section 5).

**What the limits do not bound.** The take call carries no load and the
target does not judge it ([Alternatives](#alternatives)), so a target
can pass the cluster's fill when senders hold different heartbeats of it
or wake-ups reach it meanwhile. Through moves by load it passes it by at
most what the senders start within one freshness horizon plus what they
have in flight: `(3 + 2)(N - 1)` actors at the default periods. Wake-ups
that reach the target directly, and placements, are not in `k` and not
in this bound; they are placement's to bound, by its arrival check. To
give anything back, a node must stand above `m` and 25 %
above a peer for five minutes, so that overshoot is not a move in the
other direction, except for capacities so small that a few residents are
25 %; there the rest time is what bounds it, to one move per actor per
ten minutes.

### 5. What a client sees

A move by load is ADR 0017's move of a resident actor, started from
memory as the rebalance starts it. Nothing below is new; it now happens
without an operator.

- **The instance restarts.** The actor is closed on the old node and
  started on the target from its database, as after a hibernation.
  Memory the guest kept outside its database is gone, as at any
  hibernation. An actor busy enough never to hibernate meets this at
  most once per rest time, where before it met it only at a drain or a
  failure.
- **No acknowledged write is lost.** The old node flushes before it
  releases (plain writes of a batched class included), and one node
  holds the actor at a time (ADR 0020). A `peer-held` class moves as it
  does in a drain.
- **A request or a call that arrives during the move** waits behind the
  hand-over, is forwarded to the target once, and waits there for the
  acquisition and the restore: a flush, a release, an acquisition and
  the restore's reads, so about four to six waits on the bucket, 0.3 to
  0.5 s when each is at its p50 *(derived from the durable-write figures
  of [benchmarks](../about/benchmarks.md#three-nodes-against-a-real-bucket),
  not measured)*. That is for a small database: the restore reads the
  actor's snapshot and its segments, so the wait grows with its size,
  and cell L1 measures it. It can be answered `503` with `Retry-After`, as during
  an operator's move, when the hand-over or the take does not finish.
  A forward whose answer is lost answers `x-wasmkeep-outcome: unknown`,
  as any forward ([what "saved" means](../build/what-saved-means.md)).
- **An event that is running is never cut.** The pass skips an actor
  with an event running or waiting; one that arrives after the look runs
  first, since the move's job waits its turn in the mailbox. If it runs
  past the move's 30 s wait, the move is given up and the actor stays;
  its sockets were closed already (section 3).
- **A WebSocket** on the actor is closed with `1012`. Its client
  reconnects and is relayed to the target; an upgrade that arrives while
  the old node still closes is answered `503` with `Retry-After: 1`.
  Each client of a moved actor is closed once per move.
- **An alarm** due during the move is handed to the target and fires
  there, on time.
- **After the move**, a request that a load balancer still sends to the
  old node costs one forward, for as long as the actor stays resident on
  the target. With a balancer that hashes the actor's path this is the
  price of every moved actor, as it is of every placed one (ADR 0041,
  section 10), and it lasts longer here: these are the actors that do
  not hibernate.
- **A database behind a pool total.** The actor arrives on a node that
  has a share (section 3). The parts are an equal split and do not
  follow the actors (ADR 0055, section 3), so a move changes no claim.

### 6. Pauses

No move by load starts on a node while, for the app:

| Reason | When |
|---|---|
| `off` | the setting, placement or rebalancing is off on this node |
| `draining` | this node or any node of the app is asked to drain |
| `not_serving` | a live node shows another state than `serving`, or a node listed under `nodes/` stopped or went silent less than ten minutes ago (ADR 0040, section 14, amendment of 2026-11-28) |
| `versions` | a live node runs another minor version |
| `lease` | this node's lease is not valid, or it cannot open the app's secrets |
| `unknown` | a node that counts has no load usable for the trigger (section 1) |
| `homing` | this node's pass has a move home to start, or one in flight |

The first five are the rebalance's own, read from the same view at the
same moment, and each **starts the 300 s again** (section 2): the set of
nodes is changing, or this node cannot act. `unknown` starts it again
only after 60 s. `homing` does not: it only puts the moves home first.

**What is not a pause.** A suspected or backed-off peer: nodes suspect
each other from many paths (a forward that failed, a take refused, an
upgrade relayed to a node that went away), and in a busy cluster some
peer is often suspected for a few seconds. Such a peer is no target for
that time (section 3) and still counts in `m`. If it is really gone, its
heartbeat goes stale and `not_serving` follows.

**`homing` is this node's alone, and cannot stall.** It holds only while
the rebalance's pass, on this node, has a move home it would start now
or has one in flight. A spread actor away from home that the pass skips
(its home has no room, is backed off or settling, the actor is busy or
within its stay) does not hold it: otherwise one edge whose home is full
would keep every other class on a full node for good. A peer's
`misplaced` is not read for this at all, so a peer that publishes none
(before its first pass, or with rebalancing off) changes nothing.

**A node that joins** pauses nothing by itself and receives nothing for
its first three periods (section 3). In practice it receives nothing for
five minutes: its first heartbeat is what puts the others above.

A move already started is not called off by a pause, except as ADR 0040,
section 14 calls a move off (the node drains, the target can no longer
take actors, the lease lapses).

### 7. With the rebalance after a rejoin

The two rules never want the same actor: the rebalance moves spread
classes to their home, and this rule never moves a spread class. They
share the pass, the two moves in flight and the socket budget, in this
order:

1. Moves home first. While this node's pass has a move home to start or
   in flight, no move by load starts here (`homing`, section 6). A
   misplaced actor the pass cannot move now does not count.
2. Spread actors count in the fill, like any resident: they are load.
   They are never chosen.

After a rolling restart this gives: edges go home within minutes of the
last node serving, as today; five quiet minutes later the nodes that
kept the other classes' actors start giving them to the restarted ones,
20 a minute each.

### 8. With placement at wake-up

Both rules read the same fill and only send from fuller to emptier.

- Placement sends a wake-up when the waking node is more than 25 % above
  a peer, and the receiver checks its own count on arrival. This rule
  moves a resident across the same band, and only from above the
  cluster's fill to at or under it. Where both apply they push the same
  way, and both stop at the same gap.
- A moved actor is not pinned. Once it hibernates, its next wake-up is
  placed like any other, from wherever the event lands. Placement would
  send it back toward the old node only if that node were by then the
  lighter one by more than the band.
- An actor that placement just put on a node is not moved by load for
  its first 300 s there (section 3), and one that a move just brought is
  not placed again until it hibernates.
- Placement's credit and this rule's `k` are counted apart. Both are
  reset by the target's next heartbeat, which shows what either sent.
- With `--no-placement` nothing moves by load: the room fields this rule
  reads are placement's.

### 9. With drains, moves by hand and pool claims

- **A drain** (ADR 0014) pauses every node's moves by load for its whole
  length, as it pauses the rebalance: the set of nodes is changing, and
  the drain itself is moving actors. The draining node hands its actors
  over by the drain's own choice of peer, which does not read load. When
  the drain is withdrawn and the node serves again, the 300 s start.
- **To keep actors off a node, drain it.** Nothing here pins or
  excludes; a node that should stay light for longer than a drain is not
  a case this record covers.
- **An operator's move** (`wasmkeep actor move`) is never touched while
  its request stands, and what it moved rests 600 s on its target like
  anything taken. After that, an actor moved by hand onto a node that is
  above can be moved off again. Turn the setting off on that node to
  place actors by hand.
- **Pool claims (ADR 0055).** A node's claim does not count its actors,
  and its part is an equal split, so moves by load change neither. The
  one rule here is the target's: no move to a node whose lease shows no
  claim, or a claim of 0, for a binding with a total that the actor's
  class uses. Placement does not read claims (ADR 0055, section 8); this
  rule can, because a move is never urgent. A connection lent to a
  transaction is given back when the event that opened it ends, and an
  actor in an event is not chosen (section 3), so no move runs under a
  lent connection.

### 10. The word, the setting and mixed versions

- **The setting.** `serve --rebalance-by-load`, or `rebalance-by-load =
  true` under `[process]` in the node file; **off by default**; for every
  app of the process. It needs placement and rebalancing on.
- **The word.** A node with the setting on announces `load-moves` on
  heartbeat line 11. Only such a node starts moves by load, and only
  such a node is a target. A node without it still counts in the
  cluster's fill: its residents are load whether or not it takes part.
  One node with the setting on among others without it finds no target
  and moves nothing.
- **The load line** gains `above=<seconds|->`: for how long this node
  has been above, `-` when it is not or cannot tell. Older readers skip
  unknown load keys (ADR 0041, section 2). It is for `cluster status`;
  no node decides anything from it.
- **Mixed versions.** Nothing is written to the bucket, and the take
  call is the frozen one. The pass is paused while two minor versions
  run, so an older node is never asked for anything new. No upgrade
  floor, no gate, nothing to finalize.
- **Whether it becomes the default** is decided from the cells of
  section 12, in a later release.

### 11. What an operator sees

`wasmkeep cluster status`, per app, one word beside the rebalance's:
`even` (no node above), `above <node> <seconds>` (counting toward the
300 s, or past them with nothing it may send: no target, or a share of
0), `moving` (a node is past them and starting moves), or `paused` with
the reason of section 6; and nothing when no live node announces the word.

Metrics, by tenant and app:

- `wasmkeep_load_moves_total{outcome}`: moves by load that ended:
  `moved`, `taken_elsewhere`, `busy`, `failed`, the rebalance's four.
- `wasmkeep_load_moves_kept_total{reason}`: passes above in which an
  actor or the node was held back: `rate`, `in_flight`, `sockets`,
  `no_target`, `share`, `rest`, `young`, `event`, `held`, `pool`.
- `wasmkeep_load_moves_paused{reason}`: 1 for the reason of section 6.
- `wasmkeep_load_moves_above_seconds`: the load line's `above`.
- `wasmkeep_load_moves_sockets_closed_total`.

A move by load also counts where every move counts (forwards, takes,
admission's `moving`). The log line of each move names the fills it was
decided on.

### 12. Cells

Written before any run. Three nodes next to their bucket, one generator
per machine through each node's front, a strict class, `max-resident`
set so that 3,000 residents on one node is a fill of 600.

| Cell | What runs | Passes when |
|---|---|---|
| L1 | 3,000 actors under steady calls, each often enough never to hibernate. The two other nodes are restarted together, so one node holds all 3,000. The setting is on | Within **120 minutes** of the last node serving, no node's fill is more than 25 % above another's (plus one resident per node for the shares' rounding), and it stays so for 30 minutes more. Never more than 20 moves by load started in a minute on a node. No actor taken twice within 600 s. 0 acknowledged writes lost. The callers' p99 over the moving period at most twice the p99 of the 30 steady minutes after it. No move starts in the first 300 s. Reported: the wait of a call that meets a move, against the actor's database size (two sizes of actor, 100 KiB and 10 MiB), and the takes that failed |
| L2 | L1 with the setting off | 0 moves by load. Reported: how uneven the nodes are after the same time, by placement alone |
| L3 | L1, and during the moves one node is asked to drain, then the drain withdrawn; then one node is killed | No move by load starts from the drain request until 300 s after the node serves again, nor within ten minutes of the kill plus 300 s; the invariants of L1 |
| L4 | L1 with 20 sockets on each of 500 of the actors | Each client closed at most once per move of its actor; every client connected again; the sockets closed per period within the budget |

L1 and L4 passing on two releases is the condition for proposing the
setting on by default.

## Why it cannot run away

The rebalance's moves cannot cycle by construction: every move raises a
weight that depends only on the actor and the node. A rule on load has
no fixed order, since load changes. The argument here is this: **every
move goes from a node to a peer whose fill, counting the actor, is at
most 80 % of the sender's, in the sender's view.** While the nodes'
views of each other's fills are less than 25 % apart, that is a move
from a higher fill to a lower one in fact, and a chain of such moves
cannot return to where it started without the fills having changed for
another reason (actors waking, hibernating, a node joining). Views
further apart than that are what the limits below are for:

1. **Direction** (section 3): from above the cluster's fill to at or
   under it, across a gap of more than 25 %, on the sender's estimate. A
   node that received stands at or under the mean; it gives nothing
   until it is above the mean and 25 % above a peer.
2. **Time.** A node gives only after 300 s above, so a node that
   received cannot give back sooner, whatever the views say.
3. **Rest.** An actor is taken at most once per 600 s. Without it,
   nodes whose views lag can hand one actor on along a chain (A to B,
   then B to C once B is above, and so on), each hop an instance
   restarted; the simulation must show an actor taken twice within the
   rest time when the rest time is removed.
4. **Pace.** 20 a minute per node bounds what any mistake costs: a wrong
   five minutes is 100 moves per node.
5. **Stale means stay.** No fresh load from every node, no move.

A wrong load line (a node that publishes wrong room figures) can attract
or repel moves, as it can wake-ups. It cannot break ownership: a move is
a release and a conditional acquisition under the node leases, as today.

## Consequences

- A cluster evens out the residents of ordinary classes after a join, a
  rolling restart or a failure, without an operator, over tens of
  minutes.
- Actors that never hibernated now restart their instance when moved: at
  most once per ten minutes each, and only from a node that stayed
  above.
- Each move costs its callers one wait of a few bucket round trips, and
  then one forward per request wherever the balancer still sends them to
  the old node.
- Each move costs the bucket what an operator's move costs: a release,
  an acquisition, a restore's reads. At rest it costs nothing: the rule
  reads heartbeats the node already reads.
- Evenness is by count and to the band: nodes can stay up to 25 % apart
  for good. A node with few, very busy actors is not relieved.
- Rooms with more than 100 sockets, spread classes and pairs kept apart
  are never moved by load.
- One more automatic actor of change in a cluster. It is off unless
  asked for, paused by anything unusual, and says why.

## Alternatives

- **An arrival check on the take**, as placement has: the take would
  carry the sender's fill under its signature and the target would
  refuse when it is not the lighter one. It closes the overshoot of
  section 4 exactly. It also changes the take call, frozen since 0.9
  (ADR 0043, section 2): a new signed header, so a word the sender must
  wait for and a row in the gate table. The pace bounds the overshoot to
  a few actors without it. If the simulation shows more, this is the
  first thing to add, and this record is amended before the build.
- **A rate as the measure** (events per minute, or CPU). Section 1. It
  needs a rate per actor to choose what to move, a rule that a move must
  not just carry the hot spot along, and a second measure beside
  placement's.
- **A coordinator** that reads every node and orders moves. One place to
  reason about, and one more actor that must be alive, elected and
  fenced. Each node deciding on the same heartbeats, with shares, needs
  none.
- **The receiver pulls** (a light node asks loaded ones for actors). The
  take call is already the receiver acquiring; but the receiver does not
  know which actors a peer holds, or which are in an event.
- **Move keys in the bucket**, as an operator's move writes. They would
  make each move visible and resumable, at one PUT, one LIST change and
  one DELETE each. A move by load that fails is simply not done; the
  next pass decides again.
- **Faster, with no time above.** A burst of wake-ups on one node, or a
  restart, would start moves that the next minute makes pointless, each
  one an instance restarted.
- **On by default.** Not before the cells have passed twice.

## Failure cases

| What fails | What happens |
|---|---|
| The target dies between its heartbeat and the take | The take fails. The actor is held by nobody until its next event, which acquires it where it lands, as after any failed move. The target is suspected and backed off: no target for that time, and nothing else changes until its heartbeat goes stale (`not_serving`) |
| The old node dies during the hand-over | Before the release: its lease lapses and the actor is taken over, as after any death. After it: the actor is free, and the take or the next event acquires it |
| The take is answered `503`, or refused at the handshake | Sent again for 2 s, then the target is backed off (ADR 0040, section 14). The actor's next event acquires it |
| Another node acquires the actor in the gap | `taken_elsewhere`: one holder, not where intended. It rests there only if a take brought it; otherwise it may move after 300 s |
| Views differ | The node with the older view moves on an old fill: section 4's overshoot, bounded by the pace |
| The bucket stops answering | Heartbeats go stale within three periods: `unknown`, nothing moves |
| A node's clock jumps | The time above and the rest time are on monotonic clocks; the ten minutes of `not_serving` are judged as ADR 0040 judges them |
| The process restarts | The time above starts again. The rest times it remembered are lost: an actor it took may move again once it has been resident 300 s and the node has been above 300 s |
| An actor is deleted while chosen | It is in the busy set from the delete's start (section 3). One that slips through has its take refused as "no such actor": the build must not count that against the target |

## Tests

- **Unit**, the pure rule in `wasmkeep-cluster` beside `rebalance::decide`:
  the floor, the mean and the margin at their integer edges; `m` over
  unequal
  capacities; unknown with one stale peer; the 300 s broken by one
  period; each condition of section 3 on the actor and on the target;
  the share rounded down and a share of 0; the estimate with `k`; each
  pause, and which of them restart the count; a suspected peer and a
  late heartbeat restarting nothing; `homing` held only by a move home
  that can start; the order (no socket first); the pool claim; the
  limiter on the clock, with the loop run many times in 3 s.
- **Simulation** (`sim/`, with the node-lease model): nodes that join,
  drain, die and restart, heartbeats late, lost and read at different
  times, actors that wake, hibernate and are placed meanwhile. For every
  seed:
  1. one holder at a time, with the moves among the events;
  2. direction: every move started leaves a node above `m` and names a
     target that stays at or under `m` and at 80 % of the sender's fill
     or less, on the sender's view;
  3. no actor is taken by a move by load twice within the rest time;
  4. no move starts under a pause, nor before 300 s above;
  5. pace: never more than 20 a minute per node, the shared two in
     flight;
  6. overshoot: a target passes `m` by at most `(3 + 2)(N - 1)`
     residents through moves by load alone (arrivals by placement and
     direct wake-ups are counted apart and not held to this);
  7. once quiet with fills fixed, no node above `m` is more than 25 %
     above a node under it (plus `N - 2` residents for the shares'
     rounding), or no eligible
     actor or target is left, within section 4's time; then no move
     starts; with one node joining `N - 1` equal ones, for `N` from 2 to
     8, the joiner is filled to the band;
  8. spread classes and pairs kept apart are never chosen; an actor in
     an event is never chosen;
  9. with a steady rate of failed takes and suspected peers (1 % of
     takes), the cell L1's shape still reaches the band within its time:
     the count is not restarted by them;
  10. an edge whose home has no room never stops ordinary actors leaving
      a full node.

  A case of its own: **two apps sharing one process's resident pool**,
  one filling it while the other is balanced, so that the second app's
  fill moves with no actor of its own moving; no move of the second app
  may start on a fill that only the first app changed and that a move of
  the second cannot improve.

  Each with a mutation that fails it. Named ones: **the rest time
  removed** fails 3 (an actor handed on along a chain of nodes within
  600 s); **the share removed** fails 6; **freshness ignored** fails 2;
  **the time above removed** fails 4; **suspicion as a pause** fails 9;
  **`homing` on every misplaced actor** fails 10.
- **Cluster tests** (plain and over TLS): three nodes, one fuller, the
  setting on with the times shortened: it evens out and stops; the
  setting off, or the word missing on the targets: nothing moves; a
  drain request pauses it; an actor in a long event stays, and one whose
  event starts after the look ends the move `busy`; a deleted actor's
  refused take does not suspect its target; a take's record is still
  there after 60 s and gone after the rest time; a socket on a
  moved actor closes with `1012` and reconnects to the target; a target
  with no pool share is not chosen; an operator's move is not undone
  within the rest time.

## What the build adds

The protocol is unchanged, but the record leans on four things the node
does not have yet. Read in the code on 2026-12-18:

- **When an actor was acquired here.** No field holds it; the 300 s
  resident rule needs one, in memory.
- **Whether an event runs or waits.** The mailbox knows and does not
  say; the pass needs a read of it, and that read is advisory
  (section 3).
- **The take's record kept for the rest time.** The pass prunes it at
  the rebalance's stay (60 s). It is kept for the longer of the stay and
  the rest time; each rule checks its own.
- **The attempt's key.** `move_resident` treats a `rebalance/` key as
  still wanted without a request; a move by load uses that prefix or
  gets its own, checked the same way.

Also: deletes in the busy set, a take refused as "no such actor" not
counted against its target, the limiter on the clock, and the count of
time above read from the clock.

**If the simulation shows more overshoot than section 4's bound**, the
first thing to add is the arrival check on the take
([Alternatives](#alternatives)), and this record is amended before the
build goes on.

## Docs to change when built

`failover-and-scaling.md`, `cluster-operations.md` (`cluster status`),
`monitoring.md` and `reference/metrics.md`, `reference/node-file.md` and
the CLI reference (the setting), `designing-for-hot-actors.md` (an
instance can restart without a drain), `deploy/front-door.md` (the
forward after a move), the glossary, the upgrading page of the release
that ships it.

## Not decided here

1. **Load that is not a count.** A measure of how busy a node is (its
   events, its CPU, its mailbox waits), with a rate per actor, for nodes
   whose few actors are each very busy.
2. **An arrival check on the take** ([Alternatives](#alternatives)).
3. **The numbers** as settings. They are constants until the cells have
   run.
4. **Sockets.** Whether socket fill should start moves of its own, and
   the cap of 100.
5. **Pairs kept apart.** Moving one of a pair needs the companion's
   node, one bucket read per move, as a drain does.
6. **A node kept light on purpose**, other than by a drain or by turning
   the setting off there.
7. **Which actors first.** Address order is simple and repeats itself.
   The longest resident, or the smallest database (the shortest wait for
   its callers, section 5), may be better; L1's report says.
8. **Rest after a drain's hand-over**, which no take marks.

## Not verified by this record

- The owner's move was read (`move_resident`, `move_home`, `take_here`)
  and reads neither class nor home; it was not run for a class that does
  not spread, and the rest of `actor/moving.rs` was not read line by
  line.
- The pieces of [What the build adds](#what-the-build-adds) were read as
  missing, not designed in detail.
- That a `peer-held` class's move by this path is the drain's.
- The wait of section 5 and the time of section 4: derived, not
  measured.
- That the band is reached at small capacities without the shares
  stopping short of it (ADR 0041's `N - 2` effect).
- The trigger's arithmetic for unequal capacities and for several nodes
  above at once: worked by hand for the cases of section 4 only.

## As built

The numbers are the record's. Where the code or the simulation forced a
difference, it is said here.

- **Where it lives.** The pure rule is
  `wasmkeep_cluster::rebalance::by_load::decide`, beside
  `rebalance::decide`, whose pause computation it shares
  (`rebalance::pause`). The node calls it from the rebalance pass
  (`actor/rebalancing.rs`), after the moves home, under the same lock; a
  move by load is the owner's move (`move_resident`) keyed
  `rebalance/load/<address>`, kept wanted by the `rebalance/` prefix.
- **The setting.** `serve --rebalance-by-load` and `[process]
  rebalance-by-load = true`. It is on only with placement and
  rebalancing on; the word `load-moves` is announced only then, and the
  load key `above=` written only then (`-` while unknown).
- **What the build adds**, as the record listed: the mailbox now says
  when an actor became resident (`Mailboxes::resident_for`, from its
  mailbox's registration) and whether a job runs or waits
  (`Mailboxes::busy`, advisory); the take's record is pruned at the
  longer of the stay and the rest time; a take answered "no such actor"
  ends a move as `Gone`, which neither suspects nor backs off the target
  (moves home included); the busy set reads moves, restores, takes,
  move requests, delete intents, the app's tombstone, parked holds and
  the move's own backoff; `k` is counted per peer heartbeat with
  placement's `Budget`.
- **Metrics.** Section 11's five, and one more:
  `wasmkeep_load_moves_started_total`, the moves started, so that starts
  can be read against ends. `wasmkeep_load_moves_kept_total` counts each
  reason at most once per pass, not once per actor. `outcome="failed"`
  also counts a take refused as "no such actor".
- **Not built in this change:** `cluster status`'s word (section 11);
  the node publishes `above=`, and the status line reading it follows.
- **The share's rounding at rest.** With `t` floored as well as the
  share, a node can stay above `m` with every other node within `N - 1`
  residents of `t` and a share of 0 everywhere: at a capacity of 100 and
  `N = 5` the simulation saw up to 15 residents above `m` at rest
  (about `(N - 1)^2`). Property 7 is checked with that exception (every
  node under `m` within `N - 1` of `t`), besides the `N - 2` slack. The
  record's "Not verified" item on small capacities is so confirmed;
  L1's band at 3,000 residents is unaffected.
- **A sender does not count what it is giving away** (amended
  2026-12-22, 0.18.0). An actor stays among a node's residents until its
  move ends, and the pass counted it as the node's own. With two moves in
  flight a node could so start a move from the fill or under it, against
  section 3's "a node at or under the mean never gives", and end under it:
  five, four and no actors of twelve ended two, one and six. The pass now
  leaves the actors under way (and those released whose state is still
  closing) out of the node's fill when it asks what it may still give, and
  says `in_flight` when that takes it out of "above". They stay in `m` and
  in the time above, so a move that fails restarts no count. It takes moves
  that outlast a heartbeat, or a target that stalls: one start per 3 s
  leaves one in flight otherwise. In the simulation, with moves of 10 to
  20 s, the old count fails property 2 on 64 of 200 seeds and the new one
  on none.
- **How far from even a cluster can rest.** Every share is 0 once each
  lighter node is within `N - 2` residents of `t`, so one node can stay up
  to `(N - 1)(N - 2)` residents above `m`, a little more by rounding, for
  as long as nothing else changes: five for a mean of three with `N = 3`,
  37 for a mean of 25 with `N = 5`. That is twice the mean or more where
  the mean is `(N - 1)(N - 2)` residents or less (`N = 4`: six), and
  negligible at the hundreds this rule is meant for.
- **What bounds the overshoot.** One start per pass, one per 3 s, and
  two in flight bound it before `k` and the share do: the simulation's
  largest overshoot with the real rule was 1 resident, far under
  `(3 + 2)(N - 1)`, so no arrival check was added. The mutation "the
  share removed" alone does not fail property 6 for that reason; the
  named mutant also removes the pace and the in-flight count, runs a
  pass every second and makes moves last 10 to 20 s, and then fails it
  (overshoot up to 31).
- **Simulation** (`sim/tests/madsim_load_moves.rs`, 200 seeds by
  default): properties 2 to 8 and the joiner for `N` from 2 to 8.
  Property 1 is the node-lease model's (`madsim_node_lease`); property
  10 (`homing`) and the case of two apps sharing a resident pool are not
  simulated, nor is the mutation "`homing` on every misplaced actor".
  At 200 seeds the real rule fails none, with no actor moved again
  within the rest time; the rest time removed fails property 3 on 125
  seeds (1,330 actors moved again within 600 s, 640 of them straight
  back to the node they left); freshness ignored fails 2 on 189; the
  time above removed fails 4 on 200; suspicion as a pause fails 7 (the
  band, the record's 9) on 186.
- **Cluster tests** (`tests/cluster/load_moves.rs`): a hot node evens
  out and stops; a rejoining node is filled and nothing moves back; a
  drain asked during a move holds every actor once with no write lost
  and starts no more moves; off, or toward a node without the word,
  nothing moves. Since then (issue #799, needed before the setting can be
  on by default): the long event, the deleted actor's take, the take's
  record over time, the pool share, an operator's move within the rest
  time, and sockets closed with `1012` that reconnect to the target, the
  moves of one period sharing one budget: past it no move starts, and what
  the last one took over it is missing from the next.
- **Off is inert.** With the setting off the pass returns before the
  rule: no count, no `above=` key, no metrics, and take records pruned at
  the stay as before. On, the actors are read only once the node has
  been above for the time, as of the previous pass, so the first move
  starts one pass after the 300 s are reached.
