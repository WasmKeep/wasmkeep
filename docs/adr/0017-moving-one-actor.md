# 0017. Moving one actor to a named node

- Status: accepted and implemented (2026-11-05). Revised the same day after a review of
  the first draft. That draft let the owner claim the actor back during
  the move, and sent a take call to nodes that
  would have run it as a guest request. A move is now a drain of one
  actor, plus a take call sent only to nodes that advertise it.
- Amended by [ADR 0020](0020-one-lease-per-node.md) (2026-11-07): ownership is a node lease plus an
  ownership record per actor; where this record says lease, read the
  actor's hold (`LeaseView`: the hold exists and the node lease is valid).
  `sim/tests/madsim_drain.rs` models the node leases of
  [ADR 0020](0020-one-lease-per-node.md).
- Amended by [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md) (planned, 0.4.0): move keys move under the app's root, and `actor move` gains `--app`.
- Amended 2026-11-14 (0.4.2): move keys are listed when `control/changed`
  changes, or every 60 s, not every period ([ADR 0014](0014-draining-a-node-and-moving-an-actor.md),
  amendment of 2026-11-14); see "Amendment of 2026-11-14" at the end.
- Amended by [ADR 0034](0034-batched-plain-writes.md) (proposed 2026-11-15, accepted and shipped in 0.5.0): a move of a batched actor flushes before it records the move and releases, so the 30 s deadline starts after the flush.
- Amended 2026-11-28 (0.10.0): `actor move` deletes the actor's requests
  to other targets before writing its own, so the later of two requests
  within one second counts; see "Amendment of 2026-11-28" at the end.
- Amended 2026-12-10 (0.14.0): a move request carries an id of its own in
  its key once the app's floor is at 0.14, so asking again after exit
  code 3 is safe; see "Amendment of 2026-12-10" at the end.
- Amended 2026-12-23: a target is live by its heartbeat's own horizon,
  not only in the owner's view ([below](#moving-a-resident-actor-the-owner-acts)).
- Amended 2026-12-24: a node reads a move request again before it acts on
  it; see "Amendment of 2026-12-24" at the end.
- Amended 2026-12-24: a take answers `held` only under a lease still valid
  once it read the alarm; a parked actor has one move at a time; and a
  node told to stop starts no release for a move; see "Second amendment of
  2026-12-24" at the end.
- Date: 2026-11-05
- Milestone: [M4](../../ROADMAP.md#m4-operating-a-cluster) (the part [ADR 0014](0014-draining-a-node-and-moving-an-actor.md) left open)

## Context

`wasmkeep actor move TENANT/CLASS/NAME --to NODE` writes
`control/move/<tenant>/<class>/<name hex>/<target>` (ADR 0014). Every node
lists those keys once per heartbeat period (3 s by default), ignores
those older than 5 minutes (deleting them), and does nothing else with
them. An owner can release an actor, but the next event claims it on
whichever node it lands, often the old owner itself: a node that is not
draining takes back a free lease on its next event for the actor.

What the code offers:

- **The drain** (ADR 0014). While a node drains, `ensure_owner` returns
  `Elsewhere { peer }` for any actor it does not hold in memory, so
  requests are forwarded, calls go to the peer, upgrades are relayed,
  and alarms are handed off (`hand_off_alarm`). Its hand-over job runs in
  the actor's mailbox after the queued events (each already uploaded):
  - it keeps the lease while a socket is open or closing;
  - it reads the committed alarm;
  - it closes the instance and database;
  - it releases the lease, retrying for up to one lease TTL
    (`LeaseReturn::Failed` past that, when the lease expires on its own).
- **A forwarded request makes the receiver claim.** A node that is not
  draining acquires a free lease on the first event it gets.
- **Signed node calls with a marker header.** The alarm hand-off is one:
  the signature covers the marker. A node from before a marker existed
  computes another signature, refuses the call as signed, and treats it
  as an outside request: it runs the guest's handler.
- **Heartbeats.** Line 9 is the drain state and line 10 says the node
  reads secrets (ADR 0016). Readers ignore lines past those they know.
- **Hints.** A node keeps an actor's owner for at most 1 s, in the
  service and in the actor's own state.

## Decision

### A move is a drain of one actor

Each node keeps a map of moves under way (actor to target and a deadline
30 s ahead), shared by the service and every actor's state. While an
actor has an entry, `ensure_owner` behaves as if the node were draining,
for that actor only, with the move's target as the peer: it returns
`Elsewhere { peer: target }` instead of claiming, including after the
lease was released. The entry lives outside the actor's state on purpose:
the paths that forward an `Elsewhere` event hibernate the state, and an
evicted or rebuilt state must still forward rather than claim the actor
back. Every path that already handles
`Elsewhere` then does the right thing with no new code:

- requests queued behind the hand-over, and new ones, are forwarded to
  the target, which claims on the first one;
- `actors.call` goes to the target;
- upgrades are relayed there;
- an alarm firing during the move is handed off there.

The entry is removed when the move ends: after a successful take (the
lease then names the target, so this node forwards to it), or after a
failed one (the next event then claims the actor as usual).

### The take call

Nothing above makes the target the owner if no event arrives: an idle
actor would be claimed again by the next event wherever it lands. So the
old owner asks the target to take it:

- **Who receives it.** Only nodes that advertise it. Heartbeat line 11
  holds capability words; a node that implements this ADR writes `take`.
  Older nodes, which would run a take as a guest request (see Context),
  are never sent one and are not valid move targets.
- **Shape.** A signed node call to the actor's path, with the marker
  header `x-wasmkeep-take`, covered by the signature. Its signed body holds
  `wasmkeep-take 1` and the tenant. The marker is stripped from guests'
  calls, and honoured only on a verified, single-use call; any other
  request carrying it is refused with 503 on every port (amended
  2026-12-18, issue #484: before, it was stripped and the request served
  as a client's, whose 200 the sender read as "held"). The sender
  believes the node's own word only (amended 2026-12-24): a `200` whose
  body is `held`, as every version writes it, and no answer that carries
  `x-wasmkeep-node`, which the host sets on each answer an actor gave.
  Anything else is a failed take. The answer to an alarm hand-off (`armed`,
  [ADR 0014](0014-draining-a-node-and-moving-an-actor.md)) is read the same
  way. Time limit: 10 s (a restore can take a few).
- **At the target, a job in the actor's mailbox:**
  1. Refuse, without acquiring, while it is draining or cannot open the
     app's secrets (503), for another tenant (403), or for a class it
     does not serve (404).
  2. Forget any owner it had learned for the actor, in the service and in
     the actor's state: a hint left from forwarding to the old owner must
     not answer for the bucket.
  3. Check that the actor exists (in the bucket, or locally), the way
     `existing` access rules do; if not, 404. A mistyped name never
     creates an actor.
  4. `ensure_owner`: acquire and restore, no guest code.
  5. Open the restored database (without instantiating the component),
     read the committed alarm, and arm it unless an earlier time is
     registered. If it cannot be read, answer 503: the old owner keeps its
     registration and asks again.
  6. Answer 200. If the acquire lost, answer 409 with header
     `x-wasmkeep-holder: <node id>`; if the bucket did not answer, 503.

### Moving a resident actor (the owner acts)

Once per heartbeat period, a node that is not draining looks at the move
keys for actors it holds (resident, with a valid lease). A draining node
does not act on move keys: its drain already moves every actor. If
several keys name the same actor, the newest (by last-modified time)
counts and the others are deleted. For one key, to target T:

1. **Check T.** It must be another node, and an eligible peer (live, same
   app, `serving`, not asked to drain, not suspect, reachable), and it
   must advertise `take`. Otherwise the key stays and is tried again on
   later passes until it expires: a target may be starting, or briefly
   suspect.
   Live is judged by the target's heartbeat, within its horizon now
   (amendment of 2026-12-23): the owner's view keeps a silent node for as
   long as no read of the heartbeats lands, and the owner used to close
   the actor's sockets and release it to such a node, perhaps dead.
2. **Close the actor's sockets** with 1012 and wait (5 s), as a drain
   does. From before the sockets close until the release, the actor is
   marked closing on this node: an upgrade for it here, relayed back by a
   node that still names this one, is answered `503` with
   `Retry-After: 1` ([ADR 0040, section
   14](0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)).
   Once the move is recorded, upgrades for the actor are relayed to T, so
   clients that reconnect do not land back here.
3. **Queue the move job** in the actor's mailbox. It runs after the
   queued events:
   - it does nothing if this attempt was abandoned meanwhile (each
     attempt carries a token; a job whose token is no longer current
     returns at once);
   - otherwise it runs the drain's hand-over steps: keep the lease if a
     socket is open or the alarm cannot be read (`Busy`), read the alarm,
     record the move, close, release.
4. **By outcome:**
   - **Released.** Send the take call to T:
     - **200, or 409 naming T:** the move is done. Forget the alarm here
       (only that registration, `clear_if`), delete the key, hibernate
       the stub.
     - **409 naming another node:** another node claimed first, which is
       correct. Delete the key, log it, hibernate the stub.
     - **Anything else** (refused, 503, no answer): clear `moving_to`,
       keep the key, and try again on a later pass. The actor is free
       meanwhile; the next event claims it, possibly here.
   - **`Busy`** (a socket), or the queued events not done within 30 s:
     clear `moving_to`, keep the key, try again later.
   - **The release failed** (`Failed`): the lease expires on its own
     (ttl + grace). Clear `moving_to`, keep the alarm and the key, and try
     again after that.
5. **The deadline.** If 30 s pass with `moving_to` set and no outcome,
   it is cleared and the stub hibernated.

At most 16 moves run at a time per node, each in its own task, so a slow
move never holds up the drain loop. A key is tried on every pass until it
is done, dropped, or expires (5 minutes). A node that does not serve the
actor's class leaves the key to the nodes that do.

### Moving an actor nobody holds (the target acts)

A node that lists a move key naming itself, for an actor no node holds
(the lease missing, released or expired), runs the take job locally.
On 200 (or "already holds it") it deletes the key. On 404 (no such
actor) it logs and deletes the key. Otherwise it keeps the key for a
later pass. If another node holds the actor, the target does nothing;
that owner acts.

### What a move does not promise

- **It does not stick.** A moved actor that goes idle hibernates on the
  target after the idle timeout, and its next event claims it wherever
  that event lands. A move puts an actor somewhere now; it does not pin
  it (ADR 0014 rejects pinning). A move of a spread actor (a big room's
  edge) off its home is undone by the rebalance a minute after its take
  (ADR 0040, section 14, amendment of 2026-11-26): to keep actors off a
  node, drain it; to place spread actors by hand, turn rebalancing off
  (`serve --no-rebalance`).
- **It can evict.** A take on a full target hibernates another idle actor
  there, as any new actor would.

## Alternatives

- **The first draft:** a service-level routing pin and a take call to any
  eligible node. Rejected: events queued in the actor's mailbox never
  consulted the pin, so the owner claimed the actor back. And nodes of
  today's release, which publish `serving`, would have run the take as a
  guest request.
- **A dedicated `/_wasmkeep/node/take` route** instead of a marker on the
  actor's path. Older nodes would answer 404 rather than run a guest.
  With the capability gate they are never sent a take, so the marker,
  which reuses the call's signing and port rule, is kept.
- **Pinning an actor to a node.** Rejected in ADR 0014.
- **Relying on the next request** (no take). An idle actor would not move.

## Consequences

- No lease rule changes. The take is an ordinary conditional acquire,
  and two nodes racing to claim end with one owner.
- **New surface:**
  - `moving_to` in an actor's state, honoured by `ensure_owner`;
  - a second signed marker (`x-wasmkeep-take`);
  - heartbeat line 11 (capabilities, `take`);
  - the take job;
  - move keys acted on by owners and targets.
- **During a move:** the actor's events at the old owner are forwarded to
  the target (one hop); those queued behind the hand-over wait for it
  (milliseconds, or up to the 30 s wait for a busy actor).

## Tests

- **Cluster tests** (`crates/wasmkeep-server/tests/cluster/`, plain and
  TLS):
  - a resident actor moves under concurrent requests: the target ends up
    holding it, with its data, no request fails beyond 503 with
    `Retry-After`, and requests sent to the old owner reach the target;
  - an alarm due during the move fires on the target on time, and one due
    after the move fires there once the old owner is stopped (sweep
    slowed);
  - an actor nobody holds is taken by the target; a mistyped name is not
    created;
  - a target without `take` (no line 11), draining, of another app, or
    down: the key is dropped or retried, and the actor stays reachable;
  - a target with a fresh owner hint for the old owner still takes;
  - a socket on the moving actor closes with 1012 and its close event runs
    first; clients that reconnect reach the target;
  - a release that fails keeps the key and the alarm;
  - moving to the current owner deletes the key;
  - a take marker from a client, or in a guest's call, is an ordinary
    request.
- **Unit:** the take body; the marker covered by the signature; line 11
  read by older and newer readers.
- **`sim/` case** (ordering and leases need one, see
  [CONTRIBUTING.md](../../CONTRIBUTING.md)): extend
  `sim/tests/madsim_drain.rs` with a move under concurrent events and an
  alarm due during it:
  - invariants: one owner, no alarm lost, the target holding the actor
    when the move reports done;
  - a variant that hibernates the stub right after the release (so the
    owner claims back) must be caught.

## Plan

| Slice | Size |
| --- | --- |
| Heartbeat line 11 (`take`); `moving_to` in `ensure_owner` | S |
| The take call and job (refusals, hints, existence, acquire, alarm) | M |
| Owners act on move keys (check, sockets, move job, outcomes, deadline) | M |
| Targets take actors nobody holds | S |
| Sim case, adversarial review of the code | M |
| Docs: `docs/cluster.md`, ADR 0014's note | S |

## Amendment of 2026-11-14: move keys are listed when they change

Nodes no longer list the app's `moves/` every heartbeat period
([ADR 0014](0014-draining-a-node-and-moving-an-actor.md), amendment of
2026-11-14): they read `control/changed` every period and list when it
changed, or every 60 s. `actor move` writes the marker after the move
key, and the node that deletes a request it acted on (done, an actor
that does not exist, a newer request for the same actor) writes it after
the delete and forgets the request at once.

- **What still holds:** a move is a drain of one actor; the take call,
  the owner's hand-over and the 5-minute expiry by the bucket's clock
  are unchanged. Nothing about ownership depends on when a node reads a
  move.
- **What got slower:** a move requested by `actor move` of 0.4.2 starts
  within a period (3 s), as before. One requested by a CLI of 0.4.1 or
  before starts within 60 s instead of 3 s. A request deleted by the node
  that completed it reaches the others within a period, as before; if
  that node's marker write fails, the others act on their copy until
  their next listing (at most 60 s), as a node acted on a request between
  its deletion and its next listing before (then up to 3 s): the target
  finds the actor held by itself (`Taken::Held`) and deletes the key
  again, a node that does not hold it does nothing; one that has come to
  hold it since moves it to the target once more, a move the operator
  asked for. The node that deleted the request keeps it out of its own
  copy until it expires, so a listing in flight during the delete does
  not bring it back there.
- **Cost:** see ADR 0014's amendment (the prefixes are listed
  together).
- **Tests:** the move tests in `tests/cluster/draining.rs` write the
  marker as the CLI does (`request_move_of`).

## Amendment of 2026-11-28: the later of two requests in one second

Nodes keep one move request per actor, the newest by last-modified time
(section "Moving a resident actor"). That time is the bucket's, in whole
seconds on S3, so two requests for one actor written within one second
tie, and a tie keeps the request listed first: the one whose target
sorts first. Of two `actor move` commands run one after the other within
a second, the later could be deleted unread.

- **The writer replaces the earlier request.** `actor move`
  (`control::write_move`) lists the actor's requests, deletes those to
  other targets, writes its own, and lists them again. A node's listing
  sees the earlier request, the later one, or neither for a moment, but
  never both, so the later command counts whatever the seconds say. A
  node that read the earlier request may still act on it until its next
  listing, as before. The later request is usually carried out after it,
  but not always: a node with that stale copy can take the actor once it
  is released, and the later request's owner then finds it held
  elsewhere (`MoveEnd::Elsewhere`) and deletes the request. That window
  is small and was there before this change.
- **"Never both" assumes one listing page read at one moment**, as S3
  and the stores it was checked on list a prefix. If the moves are split
  across listing pages (over 1,000 move keys) or the store's listings
  are only eventually consistent, the guarantee falls back to the 0.9
  tie rule plus the node's warning, and is never worse than that.
- **Two writers at the same time** may still leave two requests side by
  side. A writer whose second listing finds the other one deletes neither
  (two writers each deleting the other's would leave none). It then lists
  the actor's requests every half second for up to 15 s, a few heartbeat
  periods, until one is left. It reports which target stands, or, if the
  nodes have not decided by then, which one their rule keeps. It exits
  with code 3: "written, the outcome decided by the nodes". The writer
  whose key landed last always finds the other one, unless a node
  already deleted it. The other writer may succeed and see its request
  replaced, as if it had run first. Of two requests, one written after
  the other in the bucket's order is never deleted for the earlier while
  its writer is told it stands alone.
- **Wait and check; do not rerun at once.** A node deletes the loser of a
  tie by its key, from its own copy of a listing, on its next pass
  (`moves_pass`, once a heartbeat period). The delete is unconditional.
  A rerun written meanwhile to the loser's target can be deleted by that
  pass, after the rerun has itself deleted the winner, and the actor then
  moves to neither. Within the same second, the node that deleted the
  loser suppresses an identical request from a listing already in flight.
  It records when the delete completed and stops suppressing the request
  once a listing begun after that delete shows it again, even with the
  same last-modified second. So after exit code 3, wait a
  few seconds and check where the actor is held before asking again.
  Unique request ids in the key would remove this hazard, but they are a
  layout change under ADR 0043 and are left for later.
- **What a failure says.** An error before the write (the first listing
  or a delete failed) means nothing was written, though an earlier
  request may already be gone. A failed listing after the write
  (`MoveWrite::Unverified`) means the request was written but not checked
  against others. That is exit code 3 too. The second listing must contain
  the writer's own key as its sole request to report success: an empty
  listing, or one containing only another target, also exits with code 3.
  Absence does not prove the move was carried out; a node may have deleted
  a tie loser or another writer may have replaced it.
- **The nodes' rule is unchanged** (`control::newest_moves`, used by
  `moves_pass`): newest first, and on a tie the request met first. Nodes
  of 0.9 and 0.10 keep the same request, so a mixed cluster never deletes
  both ([ADR 0043](0043-rolling-upgrades.md)). A node logs a warning when it
  successfully deletes a request tied with the one it kept. Failed deletes
  retry without repeating that warning. Since empty move bodies carry no
  writer version, the warning names concurrent writers and an older CLI
  as possible causes; it does not claim which produced the pair.
- **Compatibility.** The key, its empty body and the layout are those of
  0.9: a node of 0.9 reads a request written by `actor move` of 0.10 as
  before, and a node of 0.10 reads one of 0.9. A CLI of 0.9 still writes
  its key beside an earlier one, so two of its commands within one second
  can still lose the later; the CLI of 0.10 has the fix.
- **Tests:**
  - `control::tests`: two writes within one second keep the later; a tie
    keeps the request met first; a concurrent write is reported with
    both requests; a failed listing before or after the write.
  - In `wasmkeep-cli`: `actor_move_replaces_the_actors_earlier_request`,
    and `a_concurrent_move_says_which_request_stands`.
  - `sim/tests/madsim_move_order.rs` checks that exactly one request is
    left, the writers' predictions, and no silent drop. It catches the
    writer of 0.9 and a writer that writes its key before deleting the
    others.

## Amendment of 2026-12-10: an id in each move request

The amendment of 2026-11-28 left one hazard: a node deletes the loser of
a tie by its key, from its own copy of a listing, and a rerun to the
loser's target written meanwhile has the same key. The rerun is deleted
after it has itself deleted the winner, and the actor moves to neither.
That is why `actor move` waited and exited with code 3.

- **The key.** A request gains an id of its own:
  `state/<tenant>/<app>/moves/<class>/<name hex>/<target>.<id>`, the id
  16 lowercase hex digits from `control::new_request_id`, as a delete
  request's. Its body stays empty. Nodes read both shapes; a request is
  the same request only if its key is the same.
- **The gate.** `actor move` writes the id only when the app's floor is
  at 0.14 and no live node of the app is older
  (`upgrade::MOVE_REQUEST_IDS`, `Rule::Gate` with no word, ADR 0043).
  A node of 0.13 or before takes the key's last segment for a node id,
  and a `.` is no node id's character, so it skips the key and never
  expires it; the floor keeps such a node from running beside the
  writer. Before the finalize, the CLI writes the key without an id and
  behaves as the amendment of 2026-11-28 says. From 0.20 there is no gate:
  every app it writes to is at 0.19 at least (ADR 0043, amendment of 2026-12-25).
- **Upgrade and rollback.** A key without an id written before the
  finalize is read, ordered and deleted beside keys with one until it
  expires (5 minutes). The floor is not lowered, so no node of 0.13 reads
  the app again after the finalize; a CLI of 0.13 is refused by the
  floor before it writes.
- **The nodes' rule is unchanged** (`control::newest_moves`): the newest
  by last-modified time, and on a tie the request met first, the key
  that sorts first, whatever its shape. A node deletes the others by
  their exact keys. A rerun has a new key, so a delete from an older
  listing never removes it.
- **A move under way** is matched by actor and target
  (`MoveIntent::slot`), not by key: a request asked again to the same
  target keeps that move wanted, and joins it rather than starting a
  second one.
- **What `actor move` says.** The writer still deletes the actor's other
  requests, writes its own and lists again, and exits with code 3 in the
  same cases as before: another request listed beside its own, its own
  no longer listed, or the listing failed. Those stay undecided.
  Dropping code 3 here was considered, since the second listing looks
  like the outcome; it is not. With three writers at once and nodes acting on
  copies of different listings, two nodes can each delete the request
  the other kept, and none is left, while the second listing named one
  that counts. What changes is the advice: asking again is safe, since
  a new request has a key no listing taken before it holds. A command
  run after another always counts, as `madsim_move_order` checks.
  Two writers never delete each other's request: neither deletes after
  its write.
- **Tests:** `control::tests` (the key reads back, older readers skip it,
  two writers are reported and both left to the nodes, a rerun survives
  a node's stale delete with ids and is lost without),
  `upgrade::tests::move_request_ids_are_gated_on_the_floor_at_0_14`,
  `cluster::tests::a_node_deletes_only_the_move_request_with_its_id`, a
  CLI test of the advice, and
  `sim/tests/madsim_move_order.rs`: a writer asking again at once after
  a concurrent write is always alone and stands with ids, and is lost on
  some seed without them. `scripts/mixed-version.sh` checks the key
  shape on each side of the finalize when the new side is 0.14 or later.

## Amendment of 2026-12-24: a request is read again before it is acted on

A node acts on its copy of the requests, as old as its last listing: up to
a heartbeat period after a request ended, or a minute if the announcement
of that end was lost. The amendment of 2026-11-14 accepted that a node that
came to hold the actor meanwhile moves it to an ended request's target once
more, "a move the operator asked for". After two moves in a row it is not:
an operator moves an actor to b, then on to a; a, which listed the first
request and not yet its end, receives the actor and moves it back to b.
The later request is done and deleted, so the actor stays on b.

So a node reads the request's key before it acts:

- **Before it starts**: before it closes a socket, or takes an actor nobody
  holds. A request that is gone is forgotten and not acted on. A read that
  fails starts nothing, and the next pass asks again; once it has failed for
  three periods, the node says so in its log, once per request.
- **Right before the release**, for an operator's move of a resident actor.
  Its sockets' closes, the events queued before the job and a batched
  actor's flush lie between, tens of seconds at worst, time enough for an
  operator to ask for something else. A request gone by then ends the move,
  the actor kept; clients closed for it reconnect. A read that fails here
  does not end the move, whose request stood when it began.

The key names one request once requests carry ids; before that, a new
request to the same target has the same key, and is acted on as the request
it is.

**Cost:** one GET to start, only once the target can take actors, and one
before the release. A target that takes an actor nobody holds reads its
ownership record first, on every pass as before, then the request once that
record names nobody. A move the rebalance decides has no request and reads
none.

**What is left.** The time between the last read and the release: one write
of the record. And the versions: it is the node that receives the actor
that must read again. A node of 0.18 or before, in a rolling upgrade, still
sends it back to an ended request's target.

**Tests:** `tests/cluster/spread.rs`,
`a_request_that_ended_does_not_take_the_actor_back`; the job's last read in
`actor/moving/withdrawn_tests.rs`; the reads that fail in
`cluster::tests::a_move_request_that_cannot_be_read_waits_and_is_said_once`.

## Second amendment of 2026-12-24: what changed while a step waited

- **The target's lease can run out during the take**, while it reads the
  actor's alarm. The hold ended with it, so the take answers `503`, not
  `held`: the sender asks again and, if that fails, keeps the alarm and the
  request. Told `held`, it dropped both. The alarm was never lost, since its
  entry stays in the bucket's index ([ADR 0009](0009-alarms-in-a-cluster.md))
  and the target registered it too; but if the target did not come back, the
  alarm waited for a sweep. A lease that runs out after the answer is the
  loss of an owner like any other.
- **A parked actor has one move at a time.** Two requests, or a request and
  a rebalance, could find the same parked record. The second replaced where
  the actor's events go, then found nothing to release and removed the
  entry, while the first still waited for its target: an event arriving then
  could take the actor back. The second now leaves it and is tried again.
- **A node told to stop releases nothing for a move**: the process may be
  gone before the target answered. The stop releases the actor.

**Tests:** `actor/moving/lapse_tests.rs`.
