# 0020. One lease per node, not one per actor

- Status: accepted; implemented; measured by the soak after
  (Verification, item 4). Proposed 2026-11-07. Revised after several
  rounds of adversarial review, each narrower than the last; the final
  check of the changed parts, for safety and liveness, found a race
  between two acquisitions and the resolver (fixed by a lock per actor)
  and four ways a record could stay held. The simulation tested the
  protocol mechanically before any code. It lands before the first
  public release, since changing leases requires stopping every node at
  once (section 6).
- Amended by [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md) (planned, 0.4.0): ownership records and lease markers move under the app's root; `nodes/` stays shared.
- Amended by [ADR 0024](0024-socket-home.md) (planned, 0.4.0): a hibernation with sockets open keeps the record (parked) instead of releasing it; every wake still acquires at a new generation.
- Amended 2026-11-14, from the socket home simulation (ADR 0024,
  Verification): the resolver of an unresolved acquire keeps the entry
  while the record is still the one the write was conditioned on, for a
  bounded wait (section 3). It ended the entry on its first read of an
  unchanged record, so a write landing after that read left the record
  naming this node with nothing here to release it: harmless while the
  node served the actor (its next event took it back), but a drain or a
  move of that actor waited until the node stopped.
- Amended 2026-11-14, from a revocation test that failed now and then:
  a hold its actor drops after the node's lease ran out, before
  the lease task saw the lapse, is released at once, and that release can
  land while the lease writes do not (section 1, "A release before the
  lapse is seen"). This was the behaviour since the first release; the
  text said every such hold went into the pending releases. It is safe
  by ordering, not by clocks, and is now counted
  (`wasmkeep_releases_after_lapse_total`: every release that landed
  while the node's lease was not valid, logged once per lapse).
- Amended 2026-11-14 (0.4.2): a node lists `nodes/` every ten heartbeat
  periods (30 s) and, in between, reads the object of each node it
  already knows, one GET each: the same bodies, so the fence watch and the
  failover timings are unchanged for known nodes. A node that starts says
  hello to its peers so they list at once ([ADR 0011](0011-node-to-node-mtls.md),
  amendment of the same day). See "Amendment of 2026-11-14: fewer
  listings of nodes/" at the end.
- Amended 2026-11-20: a slow bucket. A round reads the heartbeats at
  once, each within a read attempt; a read that fails leaves its node as
  last read, trusted until its own horizon; a peer whose trust would end
  before the next round lands is read early; the intents are read on a
  task of their own; a heartbeat dated ahead counts from its first read.
  The horizon (10 s) is unchanged. Listing `nodes/` moved to a task of its
  own, for discovery only; rounds no longer read stopped (released or
  fenced) nodes; a hello reads its sender by key; `cluster forget` may
  delete a released lease no record names. See "Amendment of 2026-11-20:
  a slow bucket" at the end.
- Amended 2026-11-23: the running twin check does not take a copy of the
  node lease a new process's first write replaced, read back after that
  write (by a sibling app of the process, or from a replica behind), for a
  twin; a hello goes to the peers of its own app only. See "Amendment of 2026-11-23: a predecessor's body read
  back" at the end.
- Amended 2026-11-24: lease reads. A node lease read to judge an
  ownership record free is never older than a body of that lease the
  process has already read; an older one is read again, and never frees
  the record. A fence an operator created over a deleted object is newer
  than every named body dated less than twice the skew after it, and a
  start over one writes no earlier than that; a read finding a lease
  absent restarts the unpin window. Also defines the app's
  upgrade floor record, read at start. See "Amendment of 2026-11-24: lease
  reads, and the upgrade floor" at the end.
- Amended 2026-11-24 (0.8.1): availability. The failover wait ignores a
  body kept after a failed read or older than one the process read; a
  round has at most 32 reads in flight; a node found gone leaves the live
  senders at once and is forgotten once no earlier read can land; a
  runtime joining a process that holds heartbeats reads them by key
  first; over TLS, the name on an unknown certificate is read by key; the
  hellos wait for a live peer of this app. No lease rule changes. See
  "Amendment of 2026-11-24: availability" at the end.
- Amended 2026-11-27: released leases removed by the live nodes. The
  lowest-id live node of an app removes its app's `released` node leases
  a day after their release, through the mark of `cluster forget`, once
  the app is finalized at 0.9; a mark a removal left behind is ended; the
  newest-reads table keeps a node whose lease is gone (it dropped it after
  ttl plus grace until the amendment of 2026-11-30). And the
  renewal's budget: renewals are spaced from the last acknowledged write,
  a quarter of `ttl - safety` apart and as long, so one that times out
  leaves room for another whole one. See "Amendment of 2026-11-27:
  released leases removed by the live nodes" at the end.
- Amended 2026-11-28: a fence created over a missing object is dated
  ahead. The create of `operator_fence` is given up after its bound, and
  the fence it creates is dated that bound plus the time a write given up on may still
  take to land after the operator's clock (40 s at the defaults), so a
  create that lands over a later absence frees nothing early (#303). No
  reader changes. A fence deleted before its date is a new, narrower
  limit under stale reads. See "Amendment of 2026-11-28: a created fence dated
  ahead" at the end.
- Amended 2026-11-29 (0.10.1): a start never writes `live` after a fence
  of its own instance. A first write that landed without an answer and
  was fenced before the process confirmed it sent the start check back
  over that fence under the same instance, and the process wrote `live`
  over it, which every reader assumes never happens (#354). A first write
  whose condition fails after a try that got no answer now stops the
  start, and so does a start check that reads a fence of its own
  instance; `wasmkeep serve` exits, and the next process has a new
  instance. No reader changes. One case stays open, outside supported
  operation: the fence deleted out of band, then the unanswered create
  landing over the absence. See "Amendment of 2026-11-29: an instance is
  never live after its own end" at the end.
- Amended 2026-11-30: gone leases kept in the newest reads. A node whose
  lease every answer said gone for ttl plus grace is no longer dropped
  from a process's newest-reads table, the rule of 0.9.2: dropping it let
  a stale body of a deleted lease free a record its node's restarted
  process held (two owners, seed 10077). The same last body served stale
  after a removal and a restart is a known limit, left for 0.10.1. See
  "Amendment of 2026-11-30: gone leases kept in the newest reads" at the
  end.
- Amended 2026-11-30 (3) (0.10.1): reader follow-ups of the unpin window.
  An instance (or a created fence) replaced by another, once that one is
  read writing again, is superseded: its bodies are behind whatever their
  dates and never count toward the unpin window. Until then, and after an
  unpin, the running instance recovers by date as in 0.10.0. Of two bodies
  of one instance, a `live` body dated after its end is newer, so a stale
  read of that end is not judged at once by a reader that read the later
  body. The run of behind reads is timed on a monotonic clock. No writer
  change: the start keeps the stop of 2026-11-29 and takes no new instance
  in place. See "Amendment of
  2026-11-30 (3): superseded bodies, the same instance's end, a monotonic
  run" at the end.
- Amended 2026-11-30 (4) (after 0.10.1): follow-ups to the created fence
  dated ahead (#344). Once the unpin window has run, the newest held is
  replaced by the newest older body any read returned since its last
  confirmation, not by the body read then, and after such an unpin a
  created fence dated before the named body held is refused. `cluster
  fence` and `app delete` give a create up by the wall clock too, and
  `cluster fence` warns about an operator clock behind the bucket's. No
  format change. See "Amendment of 2026-11-30 (4): the reader narrowed, a
  suspend, an operator's clock behind" at the end.
- Amended 2026-12-15: a runtime whose lease task has ended (its clean
  stop's `released` write, or a lost lease) runs no twin check: a
  heartbeat under its id is then its successor's. See "Amendment of
  2026-12-15: a stopped runtime judges no successor" at the end.
- Amended 2026-12-18: the runtimes of one process share one read of each
  node's heartbeat a round, instead of each reading every node (apps² ×
  nodes reads a round become apps × nodes). Each runtime still applies
  every read as it lands and keeps its own verdicts; a runtime that
  stops does not stop the reads. See "Amendment of 2026-12-18: peer
  bodies read once per process" at the end.
- Amended 2026-12-23: the read that routes a request waits a lease attempt
  (2.67 s with the defaults) for its answer, not 250 ms. Given up at 250 ms
  on a slow bucket, it was followed by an acquisition that read the record
  again from the start, then the owner's lease: three requests and twice
  the wait for a forwarded request, and a wake-up that was never placed
  (section 3). That read comes before every limit on what waits here, so the
  waits past 250 ms have one of their own: 512 for the process, all its apps
  together, and 64 for one actor. Over it a wait ends there, as before. It
  bounds those waits, not the reads of the first 250 ms, and their number,
  not their memory. The owner this read names is remembered for a second from
  when the read began, not from its answer: a slow read makes no name be used
  longer after it was true, and what one of over a second finds is not
  remembered. An owner an acquisition finds counts from its end, as before.
- Amended 2026-12-23 (2): an owner's answer to a forwarded request or call
  keeps its name for a second from the start of that hop, as a read of the
  record does, so an actor asked for more than once a second through a node
  costs it no more reads. This also when the read took over a second: its
  name is then no route, but the answer of the request it routed keeps it.
  Not longer: an owner that evicts the actor right after answering would wake
  it again for a request sent on that name, past placement. And not for more
  than about ten seconds after the record was last read, however many answers
  come: an owner that lets go after each of them would keep the actor away
  from where it belongs. Not for upgrades or alarms, nor for a node suspected
  or not seen live. And a request with no body, or a call, that a former owner
  refuses because the record names another (`x-wasmkeep-owner-seen`: it did
  not run) is sent once more, by a new read of the record past everything
  remembered of it, instead of answering 503; not one that was kept for a
  takeover, which has had its wait. A name that proves wrong so costs one hop
  as a rule. At most, an event goes to the former owner, to a peer it is kept
  apart on, then to an owner that appeared meanwhile: each step needs a change
  of owner of its own, and each resend happens once. If nobody holds
  the actor by then, it wakes as any call or request wakes it, spread and
  apart-from included (section 3), but is not placed by load. A placed event is routed by the same read
  on both sides: by its sender once it was refused, and by its receiver
  before it refuses it for another owner.
- Amended by [ADR 0034](0034-batched-plain-writes.md) (proposed 2026-11-15, accepted and shipped in 0.5.0): a hold of a batched actor ends only through a barrier, dropped at once (lapse, lost lease, failure) or flushed first (hibernation, park, drain, move, clean stop); a clean stop flushes within its limit and counts what it drops (this record's sections 3 and 4; that record's sections 6 and 10).
- Date: 2026-11-07
- Milestone: [M3](../../ROADMAP.md#m3-first-public-release)
- Amends: [ADR 0007](0007-replication-protocol.md),
  [0009](0009-alarms-in-a-cluster.md),
  [0012](0012-bucket-garbage-collection.md),
  [0014](0014-draining-a-node-and-moving-an-actor.md) and
  [0017](0017-moving-one-actor.md): ownership is a node lease plus an
  ownership record per actor.
- Amended by [ADR 0035](0035-a-recorded-head-on-hand-over.md) (2026-11-17): acknowledgement and ending share the hold cell's lock; ended holds register their frozen head locally before release, and a same-process re-acquire carries it; ownership records have a version 2 (`wasmkeep-owner 2`), gated per app by `formats/<tenant>/<app>/recorded-head` and the capability word `recorded-head`, read by every reader beside version 1.

## Context

Every actor in memory holds a lease, `leases/<tenant>/<class>/<name>`, and
renews it with a conditional PUT a third of the ttl (3.3 s) after its
previous renewal returned (`renew_loop`, `lease_hold.rs`, before this
record). In the
30-minute soak against R2
([benchmarks](../benchmarks.md#three-nodes-against-a-real-bucket)),
Cloudflare counted 47,083 PUTs for the bucket
([`…-0f2986f-soak-r2-requests.csv`](../../bench/results/2026-11-07-0f2986f-soak-r2-requests.csv)),
of which about 23,000 were renewals of 60 busy actors, more than the
21,260 writes those actors made
([`…-0f2986f-soak-r2.csv`](../../bench/results/2026-11-07-0f2986f-soak-r2.csv)).
The renewal count is derived (PUTs minus writes, snapshots, alarm entries
and heartbeats); a counter added for this record measures it
(Verification, item 1).

On R2 and S3 every PUT is billed, so a cluster's bill grows with how long
actors stay in memory, not with what they do. On any store, 1,000 busy
actors make about 300 renewals a second, which a provider may throttle,
and each renewal is one more chance of a stalled request on the path that
keeps an actor owned.

What the per-actor lease guarantees, and any replacement must keep:

- **One owner at a time** under clock skew up to `max_skew`
  (`wasmkeep_cluster::lease`, proven in `sim/tests/madsim_lease.rs`): an
  owner acts until `sent + ttl - safety` on its clock, another node takes
  over only after `sent + ttl + grace` on its own
  (`grace + safety >= 2 * max_skew`), validity comes only from writes the
  bucket acknowledged, and a delayed write cannot extend anything because
  every write is conditional.
- **A generation of its own for every hold**: every acquisition, including
  a node taking back its own lease, writes generation + 1
  (`Leases::acquire`, `lease/legacy.rs`). Segment keys (ADR 0007),
  alarm-index tags and the owner fence (ADR 0009) and garbage
  collection's "a segment this hold wrote" (ADR 0012) all rely on it.

Every node already writes a heartbeat, `nodes/<id>`, every 3 s, with the
time it was written on its own clock (`NodeInfo::written_at_ms`) and a
token random per process (`instance`). Today it is an unconditional
PUT, written after the node lists every heartbeat (`heartbeat_loop`,
`cluster/view.rs`, before this record).

## Decision

Validity moves from the actor to the node: a node acts as owner only while
its **node lease** is valid, and an actor's object becomes an **ownership
record** written only when the actor changes hands. Everything else about
holding an actor stays as it is today: a hold starts with an acquisition
(and a restore), ends with a release (hibernation, a clean stop, a drain or
a move, a failed upload), and every hold has a generation of its own.
Only renewals disappear.

### 1. The node lease

The node lease is the heartbeat object `nodes/<id>`, now written
conditionally, in a new format: header `wasmkeep-node 3`, with a fixed line
giving its **state** and the process's `instance`. The state is `live`,
`released` (a clean stop) or `fenced` (taken by another node). A
`released` or `fenced` object keeps the `written_at` of the last `live`
write it replaced, and every reader (membership, alarm shards, routing,
`cluster status`, the start check) treats it as not live, whatever its
age. Old decoders cannot read the new format, which is intended (section
6).

After the three lease lines comes the payload: id, address, version, app,
cluster address, pins, drain state, `secrets`, capability words, one per
line and always written (empty if need be). Payload line 10, added in
0.4.0, is the node's load, written once known:
`load actors=<n> sockets=<n> events_per_min=<n|-> front_per_min=<n|->`
(`-` until a minute of samples exists; unknown keys and words are
skipped, and `front_per_min`, front requests per minute, added after
0.4.0's first form of the line, reads as unknown when absent). Readers from before
it read 9 payload lines and stop, so they never see it; a missing or
malformed line 10 reads as no load. Unlike the other payload lines it
drives nothing (it is shown by `cluster status`), and the lease logic
reads only the three lease lines.

- **One cadence, its own task.** The lease write runs on a task of its
  own, every `min(heartbeat period, ttl / 3)` measured from the previous
  *send*, never waiting for the heartbeat listing, the cluster secret or
  `control/` (those move to a separate task at the heartbeat period). A
  configured heartbeat period above `ttl / 3` is refused. Each attempt has
  a timeout of a third of `ttl - safety` at most (2 s with the defaults)
  and is retried within the period.
- **Validity** is `written_at + ttl - safety` on the node's own clock,
  where `written_at` is the send time stored in the last write the bucket
  acknowledged. Readiness follows it: a node is ready only while its node
  lease is valid (with the existing margin), not while its last heartbeat
  is younger than three periods.
- **The first write** after the start check is `If-None-Match: *` if the
  check found no object, and otherwise `If-Match` on the version the
  check read last. If that write fails, the node goes back to the start
  check; it does not take a new instance, so a check that reads a fence
  or a release of that instance stops the start (amendment of
  2026-11-29). The start check waits ttl
  plus grace in every case, including when no object exists (today it
  returns at once then), so a process whose object was deleted while it
  still ran is always given time to show itself. A peer's `fenced` or
  `released` write naming the instance the check first read is not a twin:
  it proves that process lapsed once the object's kept `written_at + ttl +
  grace` has passed on this node's clock (the same bound as section 2,
  since a fence may be forced), and the check goes on then, without the
  rest of its wait. A first write whose reply was lost follows the re-read
  rule below before going back to the check.
- **Every later write** is `If-Match` on the version of the last
  acknowledged write.
- **A failed condition is not proof of a fence.** A write whose reply was
  lost may have landed, and its retry then fails the condition. On a
  conflict the node reads `nodes/<id>` once: if the object is `live` and
  names this process's instance, it is this node's own write; the node
  adopts its version (the read's token: R2's differs from the write's) and
  its stored `written_at`, and goes on. Otherwise (fenced, released,
  another instance, or absent) the node lease is lost: the node drops
  every hold at once, without releasing anything, as for a twin,
  and `wasmkeep serve` exits at once with a non-zero status: no connection
  drain, no releases, no `released` write (the fence, or the other
  instance, already frees the records). A release under way when it finds
  out sends no further request; one already on the wire may still land,
  which is safe by the ordering given for a release after a lapse below. A supervisor restarts it (systemd
  `Restart=on-failure`, as the deployment guides set); the new process
  goes through the start check.
- **A lease that only ran out** (the bucket unreachable for longer than
  `ttl - safety`, no conflict seen) is not lost: the node drops every hold
  locally at once, putting each into the set of pending releases (section
  3) with its generation and acquire version, reports not ready, and keeps
  sending its lease write,
  `If-Match` on the last acknowledged version. Success proves `nodes/<id>`
  did not change, so no record naming this instance was freed meanwhile
  (section 2 frees only on a change of that object): the lease is valid
  again and the node acquires afresh, at new generations. A conflict then
  is handled as above. A bucket blip therefore never restarts a cluster.
- **A release before the lapse is seen** (amended 2026-11-14). The node
  learns that its lease ran out when a lease attempt ends after the
  validity it last published: the first attempt to end past it, whether
  it failed, timed out or landed, ends every hold into the pending
  releases above. Until then each hold is still in its actor's hands,
  invalid (it may not act: its lease ran out on its own clock). An event
  that reaches the actor then (a request, a call, an alarm, a drain's or
  a move's hand-over, a WebSocket closing) finds the hold no longer valid
  and drops it, and a dropped hold sends its release at once, as it does
  while the lease is valid; so does an idle actor's eviction. The lapse
  itself closes every WebSocket when the validity ends, without waiting
  for a lease attempt, and each close is such an event: every actor with
  sockets open is given up then. A parked record (ADR 0024) is released
  in the window only by a drain, or by a last socket's release whose
  check passed before the lapse: the sweeps and the last-socket release
  skip while the lease is invalid. If the bucket takes that write while
  it refuses or times out the lease's own (a slow or throttled bucket,
  an error on that one key; a whole outage refuses both, and the release
  waits as a pending one), the record names nobody and any node acquires
  it at once, without a fence.

  That is safe by ordering, with no clock compared between nodes.
  Dropping the hold empties its cell before the release is sent, and
  everything the owner does (acknowledging a write once its upload
  landed, alarm delivery, the alarm index rules, garbage collection,
  `exec-durable`) asks `LeaseView::is_valid`, which needs the cell; the
  node's own clock has passed the validity by then anyway, and either
  alone stops it. The next owner acquires only once the release landed,
  so after this node stopped acting, and restores what it lists then,
  which holds every acknowledged write. An unacknowledged upload of this
  node still in flight can land after that restore and before the new
  owner's first write, a late commit ADR 0007 allows: as likely as after
  any release while the lease is valid (a hibernation, an abandoned
  upload), and likelier than after a fence, which leaves at least the
  grace between the lapse and the takeover.

  With the defaults the window lasts from `ttl - safety` (8 s) after the
  send of the last acknowledged lease write until the next attempt ends
  past it: up to about 3.7 s (a write failing at once at 6 s, the next
  hanging for its 2.67 s from 9 s), less when the writes hang. Such an
  actor therefore moves 8 to about 11.7 s after that send (at 8 s for
  one with sockets open), where a fence frees it only after ttl plus
  grace (15 s) and the watch. The node that takes it sees a released
  record and counts no failover. The node that released it counts, in
  `wasmkeep_releases_after_lapse_total`, every release it sent while its
  lease was not valid, with a hold in hand, that landed: in the window
  above, and also once the lease task published the lapse and before it
  ended the holds (the lapse hook closing the WebSockets runs in
  between), and for a hold registered after that (an acquisition asked
  before the lapse whose write landed after: invalid from the start, its
  actor drops it, and its release is sent at once). It logs the first
  since its lease was last valid (`released an actor after this node's
  lease ran out`), and how many there were once the lease is valid
  again, not a line per actor. A release counts when it was answered:
  one that landed with its reply lost ends later as superseded,
  uncounted, so the count is a lower bound. Gating the first send on a
  valid lease, as the retries are, was weighed and not taken: it would
  slow these hand-overs to the fence's time and buy no safety. The
  cluster test
  `a_node_whose_lease_writes_fail_hands_its_actor_over_once_its_lease_ran_out`
  (the release's answer held for 250 ms, writes to the node refused
  meanwhile) and the simulations pin it: `madsim_early_release` (lease
  writes refused for a while, other writes landing, replies lost after
  their write landed, each release after a lapse answered late) and
  `madsim_replication` with lease cuts (real uploads, late ones
  included, checked by the final restore). They catch a hold that keeps
  acting until its release is answered on many seeds (about a fifth to a
  third of them in the first, a tenth in the second): on a hibernation's
  release, and on a release after a lapse with holds also acting on
  their cell alone, since the node's own clock already stops them there.
- **Twins** (two processes with one id) are caught by the condition
  itself: the second writer's condition fails and its re-read shows the
  other instance.

### 2. Fencing a node and taking its actors

Node B may fence node A only while B's own node lease is valid, and only
after B has seen A's object unchanged (the same instance and the same
`written_at`, which A changes on every write; never by comparing version
tokens) for a full lease period plus one attempt timeout, counted from B's
first acknowledged lease write after any lapse of its own (so after a
bucket outage every node first renews, and only then may judge the
others). B watches with the heartbeat listing's bodies, which carry no
version; only the final decision needs one. Then B makes one versioned GET of
`nodes/A`, and decides on that read alone (never on the listing, the
membership view or an earlier read): if it is `live`, and its
`written_at + ttl + grace` has passed on B's clock, B writes a fence over
it, `If-Match` on that same GET's version, state `fenced`, naming A's
instance, keeping A's `written_at`. If the GET shows a version other than
the instance and `written_at` B watched, A wrote: B starts watching
again. If A's next write landed in between, the fence
fails and B reads again (A is alive). If the fence lands, every write A
still has in flight fails its condition, so A's validity ends at the last
`written_at` B saw, plus `ttl - safety`: the same bound as today's
per-actor takeover. One fence covers every actor of that process. Two
nodes fencing A at once both condition on A's version; one lands, the
other re-reads a fence and goes on.

A record naming node A and instance *i* is **free** only on the evidence
of a read of `nodes/A` issued **after** the read of the record (never the
membership view, never an earlier read) that finds a `wasmkeep-node 3`
object in any state other than `live` naming *i*: `live` naming another
instance (free at once), or `fenced` or `released` naming any instance,
free once that object's kept `written_at + ttl + grace` has passed on the
reader's clock. The time bound makes freeing by fence as safe as today's
per-actor takeover whoever wrote the fence and whenever: the fenced
process's validity ended at that `written_at + ttl - safety` on its own
clock. Instances on `nodes/A` only
change through conditional writes, and a new instance writes only after
its start check waited ttl plus grace, so once *i*'s object was replaced
*i* can no longer write. Two cases free nothing, and the record stays held
until A's object shows one of those states: an absent `nodes/A`, and an
object in an old format (headers 1 and 2), since an old binary writes its
heartbeat unconditionally and may have overwritten *i*'s object while *i*
was still valid; new nodes log an old-format heartbeat as an old version
running (section 6).

`nodes/<id>` objects are lease state: nothing deletes one while a record
names that id (ADR 0012 never collects them). Revoking a node, which today
means deleting its heartbeat ([security](../security.md)), becomes
fencing it: `wasmkeep cluster fence <node>` writes a fence over the node's
current object (`If-Match` on the version it read, keeping its
`written_at`), without the watch a peer needs, since the time bound above
alone keeps it safe; the node exits at its next write, and its actors are
free ttl plus grace after its last write. When `nodes/<id>` is absent
(deleted by mistake, the machine gone), the command creates the fence with
`If-None-Match: *`, no instance, and (since the amendment of 2026-11-28)
its `written_at` set to the operator's clock plus as long as the create
may take to land, the command giving it up past that: records naming that
id are free ttl plus grace after that date, and a process still running
under it fails its next write and exits (its last acknowledged write came
before the fence landed, so before the fence's `written_at`, within the
skew bound, whatever absence the create landed over). `wasmkeep cluster forget <node>`
deletes a retired old-format heartbeat once it is stale by the start
guard's test; no record can name it, since a new node using that id would
have replaced it. After an object was deleted
anyway, a process started with that `--node-id` frees its actors: it
passes the start check and its new instance frees the old one's records. Takeover stays lazy, as
today: the next request or alarm for one of the actors acquires it.

### 3. The ownership record

`owners/<tenant>/<class>/<name>` (a new prefix, never confused with old
`leases/` objects) holds a node id, an instance and a generation, or
names nobody (released), keeping the generation.

- **Acquire**, only while this node's lease is valid (its first `live`
  write acknowledged or adopted, and not run out), checked right before
  the record write. Read the record (version *r*), then, if it names nobody, is
  free (section 2, with `nodes/A` read after *r*), or names this node's own
  current instance (a hold of this process that ended, for example one
  whose release is still being retried), write it with `If-Match` *r* at
  **generation + 1**, naming this node and instance. With no record, see
  section 6 for the first generation; `If-None-Match: *`. No acquisition
  ever reuses or lowers a generation, so every hold keeps a generation of
  its own and ADR 0007, 0009 and 0012 hold unchanged. The new owner then
  restores, as today (it lists after acquiring).
- **Own.** A node owns the actor while it holds the hold it acquired (in
  memory) and its node lease is valid. `LeaseView::is_valid` becomes "this
  hold exists and the node lease is valid"; the acknowledgement rule of
  `Replica::put`, alarm delivery, the alarm index rules, garbage
  collection, `exec-durable` and the event cut on a lost lease all ask it,
  as today.
- **Release.** Hibernation, a clean stop, a drain, a move and an abandoned
  hold (a failed or interrupted upload) write the record naming nobody,
  `If-Match` on its version, generation kept. The node stops acting as
  owner before sending it, whatever the reply. If the release fails or its
  outcome is unknown, the node keeps it in a set of **pending releases**,
  each keyed by the actor, this instance, the hold's generation *g* and
  the version *v* of the hold's acquire (holds are not renewed, so that is
  the record's version while the hold lasts). Every retry is the same
  write, `If-Match` *v*, and never adopts a version read later (the
  re-read-and-adopt rule of section 1 is for `nodes/<id>` only). A pending
  release ends when it lands, or when a read shows the record no longer
  names this instance at generation *g* (nobody, another owner, a higher
  generation, or no record at all). A new acquisition of the same actor on this node
  does not cancel it: if the acquisition lands, its write moved the
  version past *v*, so the release can never apply, and the next read
  shows generation *g* + 1, which ends it. Retries back off, and pause
  while the node lease is invalid. (The first send of a dropped hold's
  release does not wait for a valid lease: section 1, "A release before
  the lapse is seen".)
- **An acquire that did not succeed** (no reply, a timeout, a cancelled
  write, and a conflict too, since the client retries internally and a
  first attempt may have landed) first reads the record back once, still
  under the actor's lock. Naming this instance at the generation tried,
  it is this write (only this node writes this instance, one acquisition
  of an actor at a time, and the generation is the attempt's): the
  acquisition holds it, at that read's version. Replaced since the read
  the write was conditioned on, by another holder whose node lease does
  not free it, the race is lost: that node owns the actor, and the
  request goes there. Otherwise (the record unchanged above all: the
  write may still be in flight, and land), or when a read fails, it is
  kept in the same set as an unresolved
  acquire (actor, this instance, the generation tried, the record the
  write was conditioned on, and a deadline). The background
  task reads the record until it can decide: if it names this instance at
  that generation and no hold for the actor exists here, it releases it
  (`If-Match` on that read's version: only this node could have written
  this instance at that generation); if that release fails or its outcome
  is unknown, it becomes an ordinary pending release keyed on that read's
  version. If a hold for it exists here, or the record names anything
  else, the entry ends, except a record still the one the write was
  conditioned on (or still absent, for a create): that write may still
  land, so the entry stays, read again, until the deadline. Past it, a
  read sent after the deadline that finds the record unchanged ends the
  entry. The record is compared by its content (holder and generation),
  never by version token: a record's content never comes back once it
  changed (every acquisition raises the generation, a release keeps it
  and names nobody). The deadline is set when the entry is made: 30 s
  later, `object_store`'s own request timeout (its default, which the
  server does not change), so a write the client gave up on has as long
  again to land. The deadline is on the node's wall clock, like every
  time in this record: a clock step moves it, which changes only how
  long a drain may wait. It bounds liveness only: a write
  landing later still is the case this rule narrows, harmless while the
  node serves the actor (its next event takes the record back as its
  own) and freed when the node stops or is fenced. Nothing in it rests on
  the node lease's validity: the entry acts only by releasing a record
  naming this instance with no hold here, and retries pause while the
  lease is invalid as for every entry; a deadline passed meanwhile ends
  the entry only on a fresh read. Two acquisitions of one actor that
  read the same record and both went unanswered keep one entry. A drain
  reports drained only once such an entry ends, so it may wait up to the
  deadline (plus a second: a pass whose entries only wait runs again a
  second later, and a waiting entry is not counted as a refusal by the
  pass's throttle); a clean stop does not
  wait for one, since its `released` write frees a record such a write
  left, landed or still to land.
  The drain and move outcomes that today say "the lease expires on its
  own" (`HandOver::Expiring`, `MoveOut::Expiring`, ADR 0014 and 0017)
  become "the release is pending": the actor is freed when it lands, or
  when the node stops or is fenced.
- **One lock per actor on each node** orders acquisitions and the
  resolution of unresolved acquires: an acquisition holds it from its read
  until its hold is registered (or its failure recorded), and the resolver
  holds it from its read until its release's reply. Without it, a resolver
  reading a record that a second, in-flight acquisition of the same actor
  just wrote at the same generation would release that new hold: two
  owners with no clock skew involved.
- **Who is the owner** (for routing): one GET of the record, within a
  lease attempt (250 ms until the amendment of 2026-12-23), and the named
  node's liveness from the membership view the node already keeps (a
  `fenced` or `released` object, or a node missing from the view, is not
  live). Routing never reads `nodes/<id>` per request; only an acquisition
  reads it fresh (section 2). A request reaching another node is forwarded
  to the named node, as today with leases; a record naming nobody, or a
  free one, is acquired where the request lands.

### 4. A clean stop and a drain

A clean stop, in this order: release every hold as today and wait for
the releases (bounded, as today); then make the node lease **locally
invalid** on the whole node, so every `LeaseView::is_valid` says no,
uploads still in flight return `Late`, and the lost-lease cut ends any
event still running (a straggler past the stop limit is cut, not left
acting); stop the lease task for good, without aborting an attempt in
flight (it finishes or times out, and an acknowledged one gives the
version to condition on; it extends nothing, since the node is already
invalid); and only then write the node lease `released`, `If-Match` on
that version, naming its instance, keeping its last `written_at`. On a
conflict, the section 1 re-read applies once: its own `live` object, adopt
and retry; a fence, done (it frees the records too). A write that
fails is tried again, for one attempt timeout and a second more, within
the stop's limit; past it, the node lease stays live:
peers free its actors only by fencing it, and a restart under its id
waits ttl plus grace. That write frees every record whose release had
not landed. A drain releases
each resident actor as today and reports drained only when its set of
pending releases is empty, so no record is left naming a live node that
no longer serves it.

### 5. Timing, unchanged

ttl 10 s, grace 5 s, safety 2 s, max skew 1 s, a lease write every third
of the ttl, and another node may take over 15 s after the last
acknowledged write, as today, plus whatever part of a lease period and an
attempt timeout the fencer had not yet watched.

The renewal arithmetic, as built: a write goes every
heartbeat period, at most a third of the ttl (3 s by default), from the
previous send; each is bounded by a third of `ttl - safety` (2.67 s); the
lease is valid `ttl - safety` (8 s) after the send of the last acknowledged
write. After a write acknowledged at `t`, the next go at `t + 3` and
`t + 6`: the first has its whole attempt, the second must be answered
within 2 s. So a node has two retries in practice before its lease runs
out; a third would need writes every `(ttl - safety) / 3`. (Since the
amendment of 2026-11-27: a renewal every 2 s from the last acknowledged
write, each bounded by 2 s, and a failed one followed at once, so after
a timeout another whole attempt still lands before the lease runs out.) A node whose lease writes keep failing loses
every actor at once instead of one by one;
`wasmkeep_node_lease_failures_total` replaced
`wasmkeep_lease_renew_failures_total` (removed with per-actor leases) as that node
signal, to alert on at its first increment.

### 6. Upgrading from per-actor leases

Old and new nodes must never run together, and an old binary must never
take an actor the new version owns, whether the new version found the
actor or created it.

- **Start order.** The bucket check first; then the start guard
  and the start check run together, so a new node serves about 15 s after
  it starts when the old nodes stopped at least 10 s before.
- **Start guard.** A new node waits (it does not exit) while any heartbeat
  in an old format (headers 1 and 2) was written less than its horizon
  plus ttl plus grace ago, re-reading every half period and logging how
  long is left. A heartbeat whose `written_at` is in the future lapses at
  the latest horizon plus ttl plus grace plus max skew after this node
  first read that same body (measured on this node's monotonic clock),
  with a warning naming the object, so a retired node's clock cannot hold
  the cluster forever (heartbeats and per-actor renewals are separate tasks: a
  stalled listing stops an old node's heartbeat while its renewals go
  on). An old heartbeat that keeps being rewritten means an old node is
  running: the new node exits with why, as the start check does for a
  twin. An old binary started after the switch cannot read new
  heartbeats; its own start check then reports its id as taken if a new
  node uses it, and every actor it reaches carries a marker (next item).
  After the switch, an old-format heartbeat that is fresh by the same test,
  or changes between listings, is an old version running: new nodes log it
  as an error and `cluster status` shows it. A stale one is a retired
  node's: `cluster status` shows it as retired, old format, without an
  error. Either way it frees no record (section 2).
- **First acquisition of an actor** reads `leases/<tenant>/<class>/<name>`.
  If it is still live by the old rules (`expires_at + grace` not passed),
  whatever node it names, this node's own id included (an old record has
  no instance to tell a predecessor from a past hold of this process): the
  actor is held, refuse as for a held lease today. If it is absent, create
  a `wasmkeep-lease 2` marker with `If-None-Match: *`; if it is present and
  not live, replace it with the marker, `If-Match` on its version. Old code
  reads the marker as corrupt and never takes it over (`LeaseRecord::decode`
  accepts only `wasmkeep-lease 1`). The
  marker carries the generation to seed: `max(the old generation, the
  highest generation in the actor's wal/ and snapshot/ keys)`. Then create
  `owners/` at that generation + 1. A crash between the two writes leaves
  the marker, from which the next acquisition seeds the same way.
- **The procedure** in [Upgrading WasmKeep](../cluster.md#upgrading-wasmkeep)
  changes with this version: start the new nodes once `cluster status`
  shows no live node, and expect them to serve about 15 s after they
  start. Its "going back is the same procedure" no longer holds after
  this upgrade: a per-actor-lease binary refuses every marked actor (by
  design). Reverting needs a tool that rewrites `leases/` from `owners/`,
  built only if asked.

## Cost, after

Per actor, once and for good: its first hold under the new version also
reads `leases/`, lists its keys to seed the generation and writes the
marker (a GET, a LIST and a PUT), and `leases/` markers and `owners/`
records are two small objects per actor that are never collected (an old
binary must keep being refused; ADR 0012 is amended to say so).

Per node, unchanged in count: a lease write every third of the ttl (the
heartbeat, now conditional) and the heartbeat listing, now on its own
task. Per hold: a record read and write to acquire, a write to release,
and the restore's listing, as today. Renewals disappear: in the soak,
about 23,000 of 47,083 PUTs, so a busy actor costs what it writes and what
its holds cost, not how long it stays in memory.

The listing (unchanged by this record, which made it
also what peers fence by): each node lists `nodes/` every heartbeat period
(3 s by default) and reads each node's object, one LIST and then one GET
per node, one after another. A cluster of N nodes makes N x (1 + N)
requests a period: 12 per 3 s at three nodes (about 260,000 GETs and
86,000 LISTs a day, about $0.50 a day at AWS S3 Standard list prices), 420
at twenty (about 12 million GETs and 580,000 LISTs a day, about $8). One
listing's duration grows with N too (`wasmkeep_listing_seconds`). A planned improvement reads a body only
when its listed ETag changed.

Bounds added after the first implementation, each to keep
one slow bucket from holding everything up:

| Bound | Value | Why |
| --- | --- | --- |
| Fences at once (`FENCE_CONCURRENCY`) | 8 | fences run on a task of their own, beside the listing, so a hung fence never delays the listing and the pins it refreshes |
| Pending entries at once (`PENDING_CONCURRENCY`) | 32 | after a lapse with thousands of holds, a pass one at a time took minutes; a drain and a shutdown wait on it |
| Refusals in a row before a pass stops | 32 | a refusing or throttling bucket gets no burst of thousands of writes beside the node lease's renewals |
| A foreground release (`RELEASE_TRIES`) | 1 s of tries, then parked; before them, up to one lease attempt for a rewrite under way and, for a hold that keeps a pointer, two lease-attempt reads of the witness gate (ADR 0046): up to three lease attempts plus 1 s in all | hibernation and hand-overs do not wait on a slow bucket; the background retries keep the full attempt |
| A handed alarm looked at again (`handed_recheck_ms`) | 30 s, or twice ttl plus grace | the sender's release may be pending; its record frees on the release or a fence |

## Consequences

- One node lease covers every actor of a node: losing it (the bucket
  unreachable from that node for longer than `ttl - safety`) drops them
  all together. Today the same outage drops them one renewal at a time.
- A node restarted under its id takes its predecessor's actors back as
  they are next used, at new generations, after its start check.
- `wasmkeep cluster status` shows each node lease's state; the metrics gain
  successful lease writes and fences.
- The upgrade is one-way (section 6).

## Verification

1. **Measure first.** A counter of successful renewals
   (`wasmkeep_lease_renewals_total`) and the soak's request counts, so the
   before and after are measured, not derived.
2. **Simulation** (`sim/`): a node-lease model in the style of
   `madsim_lease.rs`, with lease writes delayed and applied late, lost
   replies and their retries, fences racing heartbeats, skew at the bound,
   restarts under the same id and releases with unknown outcomes. The
   invariant is the one checked today: never two owners acting for one
   actor, and never one generation for two holds. It must fail against a
   deliberately broken model (a fence that is not conditional; a wake that
   reuses a generation) before it passes against the design.
3. **`tests/cluster/`**: a fenced node drops its actors; a heartbeat that
   lands after a fence is refused; a lost reply is adopted, not taken for
   a fence; a restarted node takes its predecessor's actors back; a
   deleted heartbeat object frees nothing; after a bucket outage no node
   fences another before renewing; a clean stop cuts a straggler before
   writing `released`; a drain ends only when no release is pending; a
   fence decided on a stale read is refused by its condition; a pending
   release never applies to a later hold of the same node; an acquire with
   an unknown outcome is released if it landed; an old-format heartbeat
   frees nothing; `wasmkeep cluster fence` makes the fenced node exit; a
   lost acquire followed by a second one landing at the same generation is
   never released by the resolver while its hold lives (also a `sim/`
   case); an unresolved acquire whose write lands after the resolver's
   first read, the record unchanged then, is released (also a `sim/`
   case, `madsim_socket_home`'s `ResolverEndsUnchanged` variant: the
   resolver ending the entry on that first read is caught as a leak); the
   upgrade seeds generations above every existing segment, marks
   `leases/` for found and new actors, and refuses a live old record that
   names the starting node's own id.
4. **The soak, before and after** (`bench/soak.sh`, same bucket and
   machines): renewals gone from the PUT count, nothing lost or
   duplicated, failover no slower.
5. An adversarial review of this record, then of the code.

Recorded runs:

1. The renewal counter (`wasmkeep_lease_renewals_total`) measured the
   before: the per-actor soaks in
   [benchmarks](../benchmarks.md#three-nodes-against-a-real-bucket)
   (three 30-minute runs on R2 and OVHcloud, and the 12-hour run on three
   VPS: 5,024,032 writes, none lost). The after is item 4.
2. `madsim_node_lease`, 200 seeds: 2,776 acquisitions, never two owners,
   never one generation for two holds; the three broken models caught at
   seeds 62, 0 and 33. Since then the replication, alarm-index, drain and
   move simulations drive node leases too (each also run at 2,000 seeds),
   and all run at 200 seeds in `./scripts/check.sh --full`. The first
   `check.sh --deep` run (20,000 seeds each): `madsim_node_lease` 317,342
   acquisitions with
   a twin process, every broken model caught; every other simulation
   passed after one checker fix in `madsim_drain` (its deadline ignored a
   third node's bucket outage).
3. These cases run in `tests/cluster/` and `cluster/tests.rs` on every
   `check.sh --full`; the S3-gated suites pass against moto on the
   node-lease code, and the S3 tests against Cloudflare R2 and OVHcloud
   Object Storage. AWS S3 has not been run.
4. The 12-hour soak on the same three VPS, bucket and cadence as the
   per-actor run (build `82dab61`, the label the result file names carry
   for the build measured, before the bounded segment uploads; see
   [benchmarks](../benchmarks.md#three-nodes-against-a-real-bucket)):
   nothing lost or duplicated over 3,659,687 writes and 35 kills; every
   alarm fired. Renewals are gone from the request counts (PUTs other
   than segments 0.80 per node and second, against 3.1 to 7.4). Failover
   is not quite "no slower": writable again 18.2 s at the median against
   17.0 s, 24.4 s at p99; the worst, 89.6 s, was mostly one slow
   restore (56 s, 55 reads in turn, none cut), a restore cost both designs share (the
   per-actor run's worst was one too), not the lease. Durable writes ran
   slower during that run; the runs do not tell the bucket's speed from
   the design. Alternating 30-minute blocks run the same night
   ([benchmarks](../benchmarks.md#three-nodes-against-a-real-bucket)) do:
   node leases made 27 % fewer writes than per-actor leases (the tail:
   durable p99 about 1.7 times), with actors writable again 1 to 2 s later
   at the median. A cost of the design in the measured build `82dab61`,
   not of the bucket's speed; where in the durable write it lies is open.
5. Several adversarial review rounds of this record, then a review of
   each code change.

## Alternatives

- **Longer per-actor leases** (ttl 60 s): six times fewer renewals, and
  failovers six times slower. Rejected: failover time is a promise.
- **Keeping ownership across hibernation** (this record's first draft):
  saves a write on each hibernation and wake, but a woken hold then shares
  a generation with the previous one, which defeats the ADR 0009 owner
  fence and garbage collection's rule, and drains, moves and clean stops
  would also have to hand over actors that are not in memory. Rejected:
  renewals are the cost that matters.
- **One object listing every actor a node holds**, renewed as one PUT:
  one renewal per node, but a large object rewritten every 3 s, and
  acquisitions on one node contend on it.
- **Renewing only actors that ran recently**: fewer renewals for idle
  actors, but busy ones, the expensive case, still renew every 3.3 s.

## Implementation

- **Heartbeat format 3** (the node lease's lines, then the heartbeat's
  fields) is read by `wasmkeep_cluster::membership`; fences and releases
  keep those fields. The fence watch is `node_lease::FenceWatch`, and the
  routing read of a record `Owners::other_owner`. Ownership records stay
  in `node_lease::Owners` rather than behind the `Leases` API: the server
  calls them directly.
- **The node lease** is the heartbeat, written conditionally on a task of
  its own every heartbeat period (a period above `ttl / 3` is refused),
  each attempt bounded by `(ttl - safety) / 3`; a failed condition is
  re-read once, and a lost lease stops the node as a twin does; readiness
  follows the lease's validity; the start check reads with versions and
  waits ttl plus grace in every case; a clean stop writes `released` last.
- **Fencing.** Peers fence stale nodes (`FenceWatch` over the listing's
  bodies, the fence decided on one fresh read, only while this node's
  lease is valid); metrics count lease writes, their failures and fences;
  `cluster status` shows lease states. `cluster_tls` drops a fenced or
  released node's pins at the next listing, since it trusts only live
  nodes; a test says so.
- **Holds on ownership records** (`cluster/lease_hold.rs`): a hold is
  valid while it exists and the node lease is valid with no lapse since
  it was acquired; a lapse ends every hold at once into the pending
  releases, a lost lease or a twin drops them; pending releases and
  unresolved acquires are retried in the background while the lease is
  valid, under a lock per actor, an unresolved acquire kept while its
  record is unchanged until its deadline (`holds::retry`,
  `Owners::resolve`, 2026-11-14); drains report drained only with nothing
  pending; a clean stop releases, then makes the lease locally invalid,
  then writes `released`; routing reads the record and trusts a holder
  only if the view shows its named process live. The per-actor renewal
  metrics are gone (`wasmkeep_node_lease_failures_total` replaces their
  alert).
- **The upgrade path**: the marker (`mark_old_lease`: created or replacing
  an expired old lease, seeding the first record above its old lease's
  generation and every generation the actor's keys carry; a live old
  lease refuses, whatever node it names), the start guard (run with the
  start check; a rewritten old-format heartbeat refuses the start; one
  dated ahead lapses on this node's count), old versions logged while
  running and shown by `cluster status`, and the start check's shortcut
  on a fence or release of the process it first read (node leases need no
  age rule; old formats keep it). [Upgrading
  WasmKeep](../cluster.md#upgrading-wasmkeep) describes the procedure.
- **Operator commands**: `cluster fence` (`operator_fence`: over the
  current object, or created when absent; nothing over a fence or an old
  format) and `cluster forget` (a stale old-format heartbeat only). ADR
  0012 is amended (heartbeats, markers and records are never collected),
  and the revocation in [security](../security.md) is rewritten.

## Amendment of 2026-11-14: fewer listings of nodes/

Each node listed `nodes/` every heartbeat period and then read every
object the listing gave ("Cost, after"): 0.33 LIST/s per node at 3 s,
priced on R2 and S3 like a PUT. The listing is needed only to find nodes
this node does not know yet; the bodies of the nodes it knows are what
the fence watch, the failover wait, the pins and the peer list use, and a
GET of each gives the same body.

### The rule

`heartbeat_loop` (`cluster/view.rs`):

- A listing of `nodes/` at the node's first period, every
  `FULL_LISTING_EVERY` (10) periods (30 s), and when one was asked for:
  a hello from a peer that just started, an ownership record naming a
  node this node has never seen (`Cluster::address_of`), or with TLS an
  unknown pin knocking ([ADR 0011](0011-node-to-node-mtls.md), amendment
  of the same day). An asked-for listing is made at once, at most one
  early listing a period and none in a period that listed already; one
  asked for after that is made at the next period. A scheduled listing
  that fails is tried again the next period, and the nodes this node
  knows are read one by one in that period all the same (fix of
  2026-11-15: a failed scheduled listing was retried every period in
  place of those reads, so a store refusing LIST while answering GET
  froze the view, and the trust in every pin lapsed one horizon later).
  How fresh a peer's heartbeat is, and how long its pin is trusted,
  comes from the latest read of its object, by a listing or not: never
  from when this node last listed.
- In the other periods, one GET of each node the last refresh found,
  live or not, this node's own included (`membership::heartbeats_of`). An
  object that is gone (`cluster forget`) drops out; a read that fails
  fails the refresh, which keeps the last view, as a failed listing did.
- Everything after the read is the same code for both: the twin check,
  the notes about old versions and leases dated ahead, the peer list, the
  pins, `failover.observe` and the fence watch.

### What still holds

- **Fencing (section 2).** The watch sees the same bodies, every period,
  for every node it knows; the decision is still made on its own fresh
  versioned GET, conditional on it. A node is fenced exactly when it was
  before.
- **The free rule (section 3)** reads `nodes/A` after the record, as
  before; it never used the listing.
- **Failover timings for a node that was known:** a dead node's lease is
  watched from the same reads, so the time to fence it, and the time
  until its actors can be taken, are unchanged. A node fenced, released,
  restarted with a new instance, or forgotten is seen within a period, as
  before.
- **The twin check** still reads this node's own object every period.

### What got slower, worst cases at the defaults

| Event | Before | After |
| --- | --- | --- |
| A node of 0.4.2 starts: its peers see it | 3 s | 3 s (its hello makes them list at once; one that already listed early in that period lists at the next) |
| A node that says no hello starts (0.4.1 in a rolling upgrade, or every hello lost) | 3 s | 30 s, or within a period of its first handshake with an unknown pin over TLS |
| A node that starts, takes actors and dies before any peer saw it | fenced a lease period plus an attempt after the peers' first sight (3 s after its start) | the same, after the peers' first sight: within a period with its hello, up to 30 s without |

Until a peer sees a new node, it sends nothing to it, counts it in no
alarm shard and drains nothing to it; a request reaching that peer for an
actor the new node already holds gets a 503 to retry (the record names a
node the peer cannot reach), and makes the peer list at once, so for
about a period. Placement and availability only, never ownership.

### Cost after

Per node and period, at N nodes: N GETs, as before, and one LIST every
ten periods instead of every period. Three nodes at 3 s: 0.033 LIST/s
and 1.0 GET/s per node, from 0.33 LIST/s and 1.0 GET/s. Measured in
`tests/cluster/listings.rs`
(`an_idle_node_lists_and_reads_what_its_cadences_say`: 11 listings and
360 heartbeat reads in 120 periods, per node).

The planned improvement above (read a body only when its listed ETag
changed) saves nothing at idle: a live node rewrites `written_at` on
every renewal, so every live node's body changes every period. It would
save the reads of objects of nodes that stopped and were not forgotten.

### Rolling upgrades

A node of 0.4.1 lists every period, as before, and sees nodes of 0.4.2 at
once; it answers their hello 404 (a reserved path, never reaching a
component), which changes nothing on either side. A node of 0.4.2 finds
a node of 0.4.1 that starts within 30 s (above), or sooner over TLS.
Nothing in the bucket changes format.

### Simulation

`sim/tests/madsim_node_lease.rs` already watched peers by reading each
peer's object in turn (its fixed peer set; discovery is not modelled):
the model of the new periods. It passes at 200 seeds, its broken
variants caught as before.

### Tests

`tests/cluster/listings.rs`: `an_idle_node_lists_and_reads_what_its_cadences_say`
(the counted cadences of three idle nodes),
`a_node_that_joins_is_listed_by_its_peers_within_a_period` (fails without
the hello), `a_node_without_hellos_is_found_by_the_scheduled_listing`
(a node of 0.4.1, its heartbeat written by the test at an address that
answers 404, as 0.4.1 answers a hello).
`tests/revocation.rs`: the old process that "does not list the
heartbeats" (`Revoke::NewKey`, and the node cut off from listings) now
also cannot read them one by one; the guarantee checked is the same.

## Amendment of 2026-11-20: a slow bucket

A node trusts a peer (its pins, [ADR 0011](0011-node-to-node-mtls.md);
the sender of its hops; its place in the view) until that peer's
heartbeat's `written_at` plus the horizon, three heartbeat periods plus
the allowed skew: 10 s at the defaults. That rule stays. What changes is
how the node reads, so that its own late reads are not what makes the
trust run out. Before, the reads of a round went out one after the other,
none had a time limit, and the read of `control/changed` ran after them in
the same loop: with N nodes each read's latency counted N times, one read
that never answered stopped every later round, and forwarding to a
healthy peer was refused with "the heartbeat naming it expired". A
listing's reads after its LIST were sequential too.

### The rule

- **At once, each within an attempt.** A round reads the objects of every
  node it knows at once, each within one read attempt
  (`heartbeat_read_attempt`: the lease attempt, 2.67 s at the defaults, at
  most a heartbeat period but never under 1 s), up to 32 in flight
  (amendment of 2026-11-24, availability). A listing reads what it
  lists at once too (up to 16 reads in flight), the listing and its reads
  within two attempts. One slow read costs one read's time, not one more
  per node.
- **Per peer.** A read that answers is applied; one that finds no object
  drops that node, as a listing that leaves it out does; one that fails
  or times out leaves that node as last read. Such a node keeps the trust
  its last heartbeat gave, until that heartbeat's own horizon and never
  past it, and nothing about it changes: its pins stay, no connection
  pool is dropped, the failover wait keeps what it knew of it (since the
  amendment of 2026-11-24, availability: before, it judged the same body
  again and could take a node that still writes for a stale one), and the
  fence watch neither counts it as seen again nor forgets it (only
  heartbeats just read are watched). The round reports a failure (the hellos and the
  scheduled listing go on as before) and the next round reads it again.
- **Early reads.** After a round, a peer whose trust would end before the
  next round could land (before `next + lead`, `lead` twice the slowest
  read of the last round plus 50 ms, at most one attempt) is read again
  `lead` before its trust ends, once per heartbeat of that peer
  (`membership::early_reads`). On a healthy bucket no peer is ever due
  (its trust ends about 7 s after the next round starts), so the counted
  cadences of the 2026-11-14 amendment are unchanged. The early read is
  not cancelled by the end of the period; the round waits for it.
- **The intents apart.** `control/changed` and `control/` are read on a
  task of their own (`control_loop`), each bucket operation of a refresh
  within one read attempt (the marker's read, the four listings of the
  intents, the deletes of expired ones), not the refresh as a whole: a
  slow bucket that answers still has the intents applied, late, and one
  operation that does not answer fails the refresh, which keeps the last
  intents (ADR 0014). Loading the cluster secret at the top of a round is
  bounded by two attempts.
- **Order.** The heartbeats as last read are the process's, shared by
  its apps as the trust table is (ADR 0038), and each app applies its view
  while holding them, so two apps never publish their views out of order.
  A node's entry is replaced only by a read issued later than the one it
  holds, whichever lands last, and a listing issued before a read does not
  drop the node that read found. Issue order is not the bucket's order: a
  read issued later may have been served before a write another read
  already saw. So a `live` body never replaces a held `fenced` or
  `released` body of the same instance (that process can never write
  again, so any live body of it is older). Other stale bodies served that
  way are possible, for example an older `live` body of a node read after
  a newer one: the next read replaces it, and the trust it gives still
  ends at that older heartbeat's own horizon, so it is never extended.

### Freshness, and the clocks

A heartbeat is judged by when it was written, never by when this node's
read of it finished: the trust in it ends at `written_at + horizon` on
this node's clock, and no read result moves that end later except a newer
heartbeat. One exception makes it shorter, never longer: a heartbeat dated
ahead of this clock counts as written when the process first read that
heartbeat (`membership::FirstSeen`, kept with the heartbeats as last read
and shared by the process's apps), and reading it again does not move
that, nor does an app joining the process or a runtime restarted in place.
A restart of the whole process starts it again: a dead peer whose clock
is ahead is then trusted for one more horizon from the restarted
process's first read. Before, a peer whose clock ran an hour fast was trusted for an hour
after it died.

A peer's clock behind this one makes its trust end early by that much:
the horizon's skew allowance (1 s) covers the tolerated skew, as before.

### How long a dead or partitioned peer stays trusted

Let `T` be the true time of a peer's last heartbeat write that reached the
bucket, `d` how far its clock is ahead of this node's (negative if
behind), and `F` when this node first read that heartbeat. This node
stops trusting it at `min(T + d, F) + horizon`, whatever its own reads do
after: at most `T + 11 s` at the defaults while the clocks keep within the
allowed skew, and at most `F + 10 s` whatever the peer's clock says.
Without a read of that last heartbeat, the trust ends earlier, at the
previous one's horizon. So:

- a peer that dies, or is cut off from the bucket (it can no longer
  write), is distrusted within those bounds; its own lease ran out
  before, `ttl - safety` (8 s) after its last acknowledged write was sent,
  and its actors are free `ttl + grace` (15 s) after its last write, as
  before;
- a peer fenced, released, forgotten or with a new key is distrusted at
  the first read that shows it, within a period, as before;
- a peer cut off from this node only, still writing, stays trusted: its
  membership is confirmed; the connections to it fail and are handled as
  before (the suspect list, the failover marks).

### The horizon: unchanged

The trust in a peer that keeps writing must outlast the time until a
newer heartbeat of it is read. That heartbeat can be one write period
plus its write's latency old when read, plus the skew, and the read takes
its own latency. With rounds alone the next round's read lands up to a
period after the last, so the horizon must cover two periods, the write
latency, the read latency and the skew: at 10 s, the write and the read
together get 3 s. With early reads the second period is gone: a read
issued one attempt before the trust ends renews it if one period, the
write's latency, the read's attempt and the skew fit in the horizon:
3 s + 2.67 s (a write slower than the lease attempt fails anyway, and the
writer's lease is then at risk too) + 2.67 s + 1 s = 9.33 s, within 10 s.
So no widening: it would lengthen what it costs to revoke a node that
stops writing (ADR 0011), the time a dead peer is still chosen to place
or drain to, and the start guard's wait for an old-format heartbeat
(horizon plus 15 s), for no gain. The horizon must also stay under ttl
plus grace (15 s): past that, a dead node's actors may be taken over
while it is still in the view.

Past those latencies the node still fails closed: reads that keep taking
longer than the margin let the trust end at the newest heartbeat's
horizon, as before, and a request to a peer whose trust ended still waits
up to 3 s for a read that renews it (ADR 0011, step 6). A read slower than
the attempt is now given up rather than waited for: a bucket whose reads
all take a little longer than 2.67 s renews nothing, where the reads
before this amendment renewed late. That too fails closed, and the
horizon would not have covered such reads anyway (a period, the write and
the skew leave 6 s for one read, and with rounds alone 3 s for the write
and the read together). An early read planned on the last round's latency
can also land a little late if the bucket just got slower; the next one
is planned on the new latency.

### Metrics

`wasmkeep_heartbeat_read_milliseconds` (each read of a peer's heartbeat,
timed-out ones at the attempt), `wasmkeep_node_lease_write_milliseconds`
(each write of this node's own, from its send to its answer),
`wasmkeep_heartbeat_age_milliseconds` (how old each peer's heartbeat was
when applied: that peer's period and write latency, this node's read
latency and the clocks' difference), `wasmkeep_heartbeat_read_failures_total`
and `wasmkeep_heartbeat_early_reads_total`. Read lag against write lag:
compare a node's reads with its peers' writes; an age's 99th percentile
nearing the horizon (10 s), or early reads rising, says the margin is
thin ([monitoring](../monitoring.md)).

### Rolling upgrades

Nothing in the bucket changes, nor what a node writes or how often it
lists. A node of an older version still reads one object after another.

### Simulation and tests

The protocol under test is the reader's timing, which the simulations do
not model (they read each peer's object in turn with no latency); the
safety properties they check (fences, the free rule, ownership) do not
depend on it, and they pass unchanged. The cases are in the cluster
suite, plain and over TLS, with a bucket slow for one node:

- `tests/cluster/slow_bucket.rs`:
  `forwarding_stays_up_on_a_slow_bucket_while_a_dead_peer_expires` (every
  heartbeat read of one node 100 ms late; its trust in a peer that keeps
  writing never lapses over 2 s of samples every 10 ms, and every
  request it forwards there is answered, while a peer that dies is
  distrusted within the horizon of its last write; before, the trust
  lapsed in about one sample in seven) and
  `a_hung_control_read_does_not_hold_up_the_view` (a read of
  `control/changed` that never answers; before, the trust in the peer
  lapsed for good a horizon later).
- `cluster::tests`: `one_hung_heartbeat_read_neither_holds_up_the_view_nor_drops_the_pools`,
  `heartbeat_reads_go_out_at_once` (a listing and a round of five peers
  whose every read takes 300 ms end within a second; they took 1.5 s and 1.8 s),
  `a_heartbeat_dated_ahead_is_trusted_one_horizon_from_its_first_read`,
  `a_failed_read_carries_a_heartbeat_only_to_its_own_horizon` (the rule
  kept), `an_older_read_landing_late_never_undoes_a_newer_one`,
  `a_live_body_read_late_never_undoes_a_fence_of_its_instance`,
  `a_runtime_that_joins_late_does_not_trust_a_dead_fast_clock_peer_again`
  and `a_slow_bucket_still_applies_the_intents` (every intents operation
  200 ms, under the attempt, five of them past two attempts together).
- `membership::tests`: `a_trust_about_to_end_before_the_next_round_lands_is_read_early`
  and `a_heartbeat_dated_ahead_counts_from_its_first_read`.

### Second part (same amendment): listing off the read path

The first part left two costs on a slow bucket: every
tenth round still listed `nodes/` inline and waited for the LIST and its
reads (up to two attempts) before reading by key, and a listing that
failed left the next one due, so with a steadily slow LIST every round
listed again, back to back. And a prefix that holds many `released`
node leases left by earlier clusters had every round read them all by
key, beside the few live nodes.

- **Listing is discovery only, on a task of its own** (`listing_loop`):
  new node ids, nodes whose object is gone, and the objects of stopped
  nodes. The first period's round still lists (within two attempts), to
  find the peers before saying hello, unless the process already holds
  heartbeats (amendment of 2026-11-24, availability); from then on every
  round reads the known nodes by key. The listing task lists every ten periods and when
  asked (a hello, a record naming an unknown node, an unknown pin, a first
  listing that failed), at once but at most once a period; an ask that
  arrives while it lists is kept for its next listing (an ask is no
  longer lost when the period ends). Each listing gets the longest of two
  attempts, the scheduled interval and 30 s, since nothing waits for it;
  one that fails or runs out is tried again after one period, then two,
  four, at most the interval. Its results are applied like any read's,
  ordered by when they were issued, so a listing landing late changes
  nothing a later read saw.
- **Stopped nodes are not read every round.** A node whose heartbeat as
  last read is `released` or `fenced` for an instance cannot come back
  as that instance (instances change only through conditional writes, and
  a new process has a new one), so rounds leave it out; the listings
  still read it, so a new process under that id is found by the next
  listing, or sooner by its hello. Its object stays as last read for the
  free rule (section 3) and the failover wait, as before. With 90
  released leases and three live nodes a round makes four reads, not 94.
- **A join is not held up by a slow LIST.** A hello, a hop from a signed
  sender, or this node looking for a node (`address_of`, a record naming
  it) makes this node read that node's object by key at once, on a task of
  its own, at most once a period per node (`join_read_loop`), unless that
  node is in its view and not stopped. So a node restarted under its id
  after a clean stop (`released`, which the rounds no longer read) is
  found within about a period, whatever the listing does; the process's
  table of live senders, which keeps the stopped instance's last live
  heartbeat until its horizon, does not decide it. Over TLS the first hello of a
  new process is refused at the handshake (its pin is not known yet),
  which asks for a listing as before: such a join waits for that listing,
  which now lands however slow the LIST, where a listing given two
  attempts never did. Reading the certificate's name at the handshake
  would avoid that wait; done in the amendment of 2026-11-24,
  availability.
- **The dead-peer bound is unchanged**: rounds by key renew a peer's
  trust, so a slow LIST changes nothing about when a dead one lapses.

#### Long-released node leases: `cluster forget`

A `released` node lease can now be deleted by `wasmkeep cluster forget`,
by the operator, under three conditions: it is older than its horizon
plus a lease's ttl and grace (25 s at the defaults, the window already
used for old-format heartbeats); no ownership record of any app under the
prefix names that node, any instance (one listing per tenant and app of
`state/`, one read per record; a record that cannot be read counts as
naming it); and the object is unchanged when read again right before the
delete. Why that is safe: the released object is what frees a record
still naming the node (section 3; an absent object frees nothing), so it
must stay while any does; no new record can name it, since only its own
process writes records naming itself and that process released; and a
new process under the id replaces the object first, which the second
read sees. What remains: a store's DELETE takes no condition (the bucket adapter
has no conditional delete), so a process starting under that id whose
first write lands between the second read and the delete loses its lease
(its next write finds no object, `LostCause::Deleted`) and exits, to be
started again. That costs availability only: nothing was held under the
new instance yet, and no other node's state is touched. From `0.9`, once
the app's upgrade is finalized, the command closes that gap with a mark
written over the lease by a conditional write before the delete
([ADR 0043](0043-rolling-upgrades.md#built-the-removals-and-the-mark-of-cluster-forget)).
A `fenced` lease stays: its process did not stop cleanly, so
records likely still name it, and the fence is the evidence that frees
them and that ends that instance. A `live` one stays (fence it to revoke
the node).

The other option, nodes removing long-released leases on their own, was
not taken: every node would delete lease state, racing a process starting
under that id (its start check reads that object) and each other, to save
what is now nothing per period (rounds no longer read stopped nodes). An
operator command, run when wanted, with the record check, is the
conservative choice. (Superseded by the amendment of 2026-11-27: with the
mark of 0.9 and one remover per app, the nodes remove them.)

#### Tests (second part)

- `tests/cluster/slow_bucket.rs`:
  `a_slow_listing_holds_up_no_read_and_a_dead_peer_still_expires` (every
  LIST from one node 1.5 s late, three times what an inline listing had:
  its trust in a writing peer never lapses over 3 s of samples, every
  forwarded request is answered, and a peer that dies is distrusted
  within the horizon of its last write; before, the trust lapsed in 81 of
  271 samples) and
  `a_node_that_joins_while_listing_is_slow_is_trusted_from_its_hello`
  (LIST 3 s late: plain, the joining node is trusted within 2 s through
  its hello's read by key; over TLS within 10 s, through the listing its
  refused handshake asks for; before, never) and
  `a_node_restarted_under_its_id_is_read_by_key_whatever_the_listing` (a
  clean stop, then the same id again: trusted within 1 s with listings 3 s
  late or refused; before, only a listing found it).
- `cluster::tests::a_round_reads_only_the_nodes_that_may_still_write`
  (90 released leases and three live nodes: four reads a round, 94
  before).
- `status::tests::a_released_lease_no_record_names_may_be_forgotten`
  (wasmkeep-cli: removed when no record names it; kept when one does,
  when recent, and when fenced or live).
- `tests/cluster/listings.rs`: a listing's read of a node's own object is
  no longer one of its rounds, and a listing's reads are left out of the
  heartbeats read a period (three, as before).

## Amendment of 2026-11-23: a predecessor's body read back

A node restarted as a new process (same id, a new instance) stopped itself
once in 15 restarts of a three-node cluster during a rolling restart. Its
start check passed over its predecessor's `released` lease, its first write
replaced that lease, and it served; half a second later its view showed
the predecessor's `released` body again, and the running check took it for
another process ("this node's lease was released by another process").

Within one runtime, every read of `nodes/` waits for that first write. Within
one process it does not: the apps of a process share the heartbeats as last
read ([ADR 0038](0038-several-apps-per-process.md)), and those nodes ran two
apps each. A sibling app that became unique first listed `nodes/` before
this app's first write, which kept the predecessor's body for this node's
id; a read by key of a peer alone (a join read) then applied every node as
last read to this app's view, before this app read its own object again. A
bucket replica behind an acknowledged write would deliver the same body
the same way. The rule below judges the body by its writer, so it covers
both.

### The rule

- The start check returns, with the version the first write is conditioned
  on, the instance and `written_at` of the node lease (format 3) under that
  version, if it names one: the predecessor that write replaces.
- After the first write landed, a body of this node's own object that names
  that instance and is dated no later than that `written_at` is not a twin:
  it is a copy of the body replaced, or an earlier body of the same writer.
  The running check ignores it, and the next read shows this process's own
  write.
- Everything else is judged as before: another instance (live, `released`
  or `fenced`, whatever its date), a body of the predecessor's instance
  dated later than the one replaced, a body in the old format, or one with
  no instance. A first write that created the object (none existed) replaces
  no predecessor, and every other body is judged as before. A first write
  that fails its condition goes back to the start check, and the
  predecessor is the one that check reads.

### Why this hides no twin

- The predecessor can write nothing more under this id: every write of a
  node lease (renewal, release, a lost reply's retry) is conditional on that
  process's own last version, which this process's first write replaced. A
  write it made since would be dated later on its own clock, which is the
  same clock that dated the body replaced, so no clock skew between nodes
  enters the comparison.
- A twin is another instance: a process started at the same moment, whose
  body names its own instance, or one that writes `released` over this
  node's lease, is judged as before. Its writes also make this node's next
  renewal fail its condition, whose re-read stops the node, as before.
- A process of an older version writes without conditions: its body is never
  exempt.
- The rule relies on the conditional writes the bucket check proves at
  start, as every other part of this record does.

### A hello goes to the peers of its own app

The same restarts left one to three warnings on the peers, "bad, expired or
misaddressed signature". A node said hello to every node of its view,
whatever its app; a process serving several apps routes a hop by the app it
names, the sender's, to a runtime that checks the signature against its own
node id, not the one the hello was signed for. A node now says hello to the
peers of its own app only: the other app's runtime says hello to its own.
Such refusals are now counted, `wasmkeep_signatures_bad_total`.

### Tests

- `tests/cluster/node_leases.rs`:
  `a_predecessors_body_read_after_a_restart_is_not_a_twin` (a clean stop,
  a new process with the same id, then reads of its own object answer with
  the predecessor's `released` body for several rounds; again with its last
  `live` one, from a new process: the node keeps serving; before, it
  stopped on the first),
  `a_twin_is_found_after_a_restart_whatever_its_body` (the same reads
  answering with a `live` body of another instance dated before the
  restart, a `released` body of another instance, or a later body of the
  predecessor's instance: each still stops the node) and
  `after_a_failed_first_write_the_predecessor_is_the_one_read_again`
  (another stopped process's body lands between the check and the first
  write: a copy of it is not a twin, one of the first predecessor's is).
- `cluster::tests::a_siblings_read_of_this_nodes_predecessor_is_not_a_twin`
  (two apps in one process: the sibling's listing holds the predecessor's
  body, a read of a peer alone applies it; not a twin, while another
  instance applied the same way is) and
  `cluster::tests::only_the_replaced_writers_past_is_not_a_twin` (its
  `released` or `fenced` body, or an earlier one: not a twin; a later body
  of it, another instance, no instance or the old format: a twin).
- `tests/cluster/two_apps.rs`:
  `a_restart_says_hello_to_its_own_apps_peers_only` (two processes serving
  two apps each, one restarted: no call refused for its signature; before,
  18).

## Amendment of 2026-11-24: lease reads, and the upgrade floor

A record naming node A and instance *i* is free on a read of A's lease
made after the read of the record: `live` naming another instance, or
`fenced` or `released` once its `written_at` is ttl plus grace old. The
rule trusts that read. A read that returns an earlier body of A's lease (a
replica or a cache behind the bucket's latest write) can free a record the
current instance holds: A ran as *h*, stopped, and now runs as *i* and
holds the actor; a stale read of *h*'s `released` body, long past its ttl
and grace, or of *h*'s last `live` body (another instance than *i*), frees
the record while *i* acts as its owner.

Matching the body's instance against the record's is no remedy. A body
of another instance is the normal proof that a holder is gone: its
process exited, the node id started again, and that newer process may
itself have stopped since. The same body names another instance when it
is an earlier process's, read late. Neither the record nor the lease
carries anything that tells the two apart, and refusing every mismatch
would leave the actors of a restarted node unfreeable.

### The rule

- Every process keeps the newest body of each node's lease it has read,
  from any read: its heartbeat rounds and listings (every app of the
  process, as their heartbeats as last read), and the reads made to judge
  a record. It only moves forward. Of two bodies of the same instance, a
  `fenced` or `released` one is newer than any `live` one, whatever their
  dates: that instance never writes `live` after its end (the start
  guarantees it from 0.10.1 while the end stays under the key, amendment
  of 2026-11-29; nodes of 0.10.0 and before can break it, and so can a
  fenced lease deleted out of band before the instance's unanswered
  create lands), and its clock
  may have stepped back before it (a fence or a release keeps the
  `written_at` of the last `live` write). From 0.10.1 an end is newer only
  than a `live` body dated the same or earlier: one dated after it was
  written after it (amendment of 2026-11-30 (3)). A fence an operator created
  over a deleted object (`fenced`, no instance) is newer than a body of a
  named instance dated less than twice the skew after it, and older than
  one dated that much after it or more (see "A fence created over a
  deleted object" below). Otherwise the body dated earlier is older; two
  bodies of different instances dated the same are not ordered.
- A read made to judge a record (the acquisition's, and the read back after
  an acquisition's failed write) that returns a body older than the newest
  held for that node is read again, up to three reads in all. If every read
  is older, nothing is judged: the acquisition is refused for now as a
  stale read (nothing written; the request is answered as unavailable),
  and the read back stays unresolved, as for a failed read.
- The newest held is never kept on its date alone. Once judging reads
  have returned older bodies for ttl plus grace, with no read returning the
  held one (or a body not older) in that time, the next older body read
  replaces it, counted and logged. The window starts at the first such
  read, not at the last confirming one, so an outage with no reads at all
  does not open it early: the first read after an outage is still judged
  against the newest held. A read that finds the lease absent (a judging
  read, or a heartbeat round that finds the node gone or a body it cannot
  read) is a current answer too: the window starts again, so the old
  bodies a replica serves of a deleted lease never replace the newest
  while the bucket answers that it is gone. A clock that ran ahead, or one
  that stepped back across instances, so holds a node's records back for
  about that long on a process, and the rule is then the one before this
  amendment, never weaker.
- Counted: `wasmkeep_lease_reads_behind_total` (reads behind, read again),
  `wasmkeep_lease_reads_stale_total` (judgements refused because every read
  was behind) and `wasmkeep_lease_reads_unpinned_total` (entries replaced
  after the window), each logged at most every 10 s with the node and both
  dates.
- Nothing changes in the stored records or leases, so nodes of the
  previous patch run beside this one: each judges by its own reads.

### A fence created over a deleted object

`cluster fence` over an absent `nodes/<id>` creates a fence dated by the
operator's clock, naming no instance, then moves its date to the bucket's
time plus a second and the skew if that is later (`raise_created_fence`).
It is written after every body of the processes before it, yet until it is
raised (or if the raise fails, or with `operator_fence` alone) it may be
dated before the last of them: that process's clock may run ahead and the
operator's behind, each within the skew allowed, so by less than twice the
skew. Ordered by date alone, a process that read the predecessor's last
`live` body and then the fence takes the current fence for a stale read
(refused, not judged) and keeps the predecessor's body as its newest. When
the node id runs again as another instance and takes the actor, a stale
read of that predecessor's body is not behind, names another instance than
the record's, and frees it at once: two owners. The simulation found it
(`stale_lease_reads_never_free_a_held_record`, seed 5367 of 20,000).

- Ordering: a created fence is newer than every body of a named instance
  (`live`, `fenced` or `released`) dated less than twice the skew allowed
  after it, and older than one dated at least that much after it. A body
  written before the fence is dated less than twice the skew after it
  (its writer's clock at most the skew ahead, the operator's at most the
  skew behind), so every predecessor's body is older. Two created fences
  (one raised to a later date) are ordered by date.
- Starting over one: the start check writes the first `live` body no
  earlier than the created fence's `written_at` plus twice the skew on its
  own clock, whether the fence was there at its first read or appeared
  over no object during the check. The check compares the fence's date
  with the clock that dates the first write, right before that write, so
  the body is at least twice the skew after the fence whatever the skew,
  and a successor's bodies are always newer than the fence. With a fence
  read first, the check's own wait (ttl plus grace from that read) already
  goes past that when ttl plus grace is at least four times the skew (the
  defaults: 15 s and 4 s), unless the fence is dated ahead of this clock;
  a fence created late in the check is where it adds up to twice the skew.
  The node logs the longer wait, and `cluster fence` warns when this
  machine's clock is ahead of the bucket's, since that dates the fence
  ahead.
- `cluster fence` dates by the bucket's time every created fence it leaves
  behind: one it created, and one it found already there (`NotLive`), as
  after a create whose reply was lost and whose retry found its own fence.
  Since the amendment of 2026-11-28 the created fence is dated ahead of
  the operator's clock, and the bucket's time only ever moves a date
  forward, never back.
- Why not ttl plus grace (this amendment's first form): every body written
  after a fence but dated less than the window after it makes a reader keep
  the fence as its newest, and the fence served again frees the record
  that body's process holds. Nodes of 0.8.0 do not wait for a fence's
  date, so with ttl plus grace a node of 0.8.0 starting anywhere in the
  fence's first ttl plus grace was exposed. Twice the skew is the
  smallest window that still orders every predecessor's body.

### Nodes of 0.8.0 beside this version

Under a bucket that never serves stale reads, none of this matters. Under
stale reads, in a cluster that mixes 0.8.0 and this version:

- A node of 0.8.0 starting over a created fence does not wait for the
  fence's date. Over a fence it read first, its own wait still dates its
  first body past the window at the defaults (a fence not dated ahead);
  over a fence created during its check, it starts once its own wait
  ends, and its first body may be dated inside the window when the fence
  landed within about twice the skew of that end. A reader of this
  version that then reads that first body, and no later one, takes it for
  a stale read and keeps the fence; served the fence again once its ttl
  plus grace has passed, it frees the record that node holds
  (`node_lease::tests::a_start_inside_the_fence_window_is_not_closed`).
  A read of a body dated past the window ends it: the node's next renewal
  (every third of the ttl), or, over a fence `cluster fence` dated by the
  bucket's time plus a second and the skew, the one after, since the
  node's second body can still fall inside the window then.
- Compared with the rule before this window (dates alone), that is a
  narrower exposure: dates alone also freed records through a
  predecessor's body dated after a created fence, in a cluster of any
  version, and made a reader refuse the current fence. Compared with
  0.8.0's own rule (every read judged as read), it is narrower still:
  there, any stale read of an earlier body frees a record.

### What it does not close

- Deleting a live node's lease out of band (a manual `s3 rm`, a lifecycle
  rule, a sync tool) is outside the guarantee. A created fence that lands
  late showed why: dated before its create was sent, it could land over a
  later absence and free a running process's records. The amendment of
  2026-11-28 closes that for fences created by this version's
  `operator_fence` (dated ahead); see there for what stays open.
- Since the amendment of 2026-11-27 an in-band component can delete a
  lease too: the live nodes' removal of released leases, within its limit
  for a delete held by the network (a remover's delete of a mark, sent and
  then held past the mark's age). Composed with one more late write, that
  can give two owners: a held remover delete that removes a running
  process's live lease, then a held create landing over the absence,
  dated before that process's last write, and a taker that reads it
  inside the victim's validity, before its next renewal finds the lease
  gone. Each part needs a request held for tens of seconds. Since the
  amendment of 2026-11-28 a fence `operator_fence` created is dated past
  its landing, so that create frees nothing early; the first create of an
  earlier process of the same id, landing late, is still open (it names
  another instance, which can free the victim's records at once).
- The window tolerates exactly the configured skew. A predecessor whose
  clock ran ahead by more than the skew allowed can date a body past the
  window, and the rule is then the one before it (dates alone) for that
  body; as everywhere in this protocol, a clock beyond the skew allowed
  voids the time bound.

- A first read that is stale: a process that has never read a body of
  A's lease newer than the stale one cannot tell. Closing it needs the
  ownership record to carry the date (or version) of its holder's lease
  when it acquired, so a reader can refuse a body dated before it. That is
  a format change, gated as every format change is.
- Order across instances rests on their writers' clocks. A successor
  writes its first `live` body only after its start check has watched the
  object for ttl plus grace and, over a `fenced` or `released` body, until
  that body's `written_at` is ttl plus grace old on its own clock (section
  1), which is more than twice the skew allowed. So a successor's
  bodies are dated after its predecessor's. A fence created over a deleted
  object has no start check: it is ordered by the rule above, not by date
  alone. Twins (two processes started
  with one id by mistake) write in turn and may be dated within the skew
  of each other: their bodies can be ordered wrongly, and the rule then
  gives no more than the rule before. A body dated ahead holds the newest
  until older bodies have been read for ttl plus grace with none
  confirming it: a record may stay unfreed on that process that long,
  never freed wrongly.
- Reads that are all behind for ttl plus grace, with no current answer at
  all (no body, and no absent answer) in that time, replace the newest
  held: the rule before this amendment, as said above.

### The upgrade floor record

The app's upgrade floor is `formats/<tenant>/<app>/floor` under the bucket
prefix, beside the recorded-head setting
([ADR 0035](0035-a-recorded-head-on-hand-over.md), section 5), and outside
`state/` and `apps/`. Its body is exactly:

```
wasmkeep-floor 1
<major>.<minor>
```

each line ending in a newline, the version in decimal without leading
zeros (`0.9`). It names the lowest minor version allowed to serve the app.
(An app whose state is encrypted has one more line there, which no node or
writer of a version that does not read it ever meets:
[ADR 0051](0051-actor-state-encrypted-in-the-bucket.md), section 9.)

- Read by every node at start since 0.8.1, after the bucket check and
  before its first lease write. A floor above the binary's own minor
  version stops the start; the message names both versions. A missing
  record starts as before. A body in any other form (another header, a
  third number, a trailing space, CRLF) refuses to start, as an unreadable
  format setting refuses service. A read with no answer is retried and
  neither starts nor refuses.
- Read a second time once the first lease write has landed, before the
  node serves. Until that write the node has no live lease, so whoever
  writes the floor after checking the live nodes cannot know a node is
  starting; the second read catches a floor written in between. Only an
  answer stops the node there (a floor above its version, or an
  unreadable body), and its lease is then written `released`: it held
  nothing, since acquisitions wait for the start's verdict. Without an
  answer the node stays checking, renews its lease every period as usual
  and reads the floor again after each renewal; a clean stop meanwhile
  releases the lease.
- The second read does not close every race with the writer. A writer
  that lists the live nodes before this node's first write lands, and
  writes the floor after this node's second read, finds no such node and
  is not seen by it. Only the writer can close that: once the floor is
  written, it lists the live nodes again and reports any below the floor.
  0.9.0's `finalize` must keep that second listing.
- Not read after that: a node already serving when a floor above it is
  written keeps serving until it stops.
- No command removes it: app deletion, `--recreate` and restores work
  under `state/` and `apps/`, never `formats/`, as for the format setting.
- Written from 0.9.0, by `wasmkeep cluster upgrade finalize`, once every
  live node runs the new minor version. Nothing in 0.8.1 writes it. A node
  of the previous minor version that was offline when the upgrade was
  finalized then cannot start into the cluster.
- Written also, from 0.9.0, for an app that never ran (no floor, no
  registered node, no deploy, no state): its first deploy,
  or its first node when it is served without a deploy, creates the floor
  at its own minor version
  ([ADR 0043](0043-rolling-upgrades.md), section 3). Both writers only
  create or raise it, by conditional writes.

### Tests

- `node_lease::tests`:
  - `which_body_of_a_lease_is_older`: an instance's end is newer than any of its `live` bodies, whatever the dates; a created fence is newer than every named body dated less than twice the skew after it, and older than one dated that much after it or more.
  - `a_created_fence_is_newer_than_the_bodies_before_it`: a predecessor's `live` body dated after an operator's created fence, served again once the node runs as another instance that holds the actor, is read again and frees nothing (judged by date alone it took the record).
  - `a_successor_soon_after_a_created_fence_keeps_its_record`: a successor starting 1 s (a node of 0.8.0) or 2 s after the fence, renewed, keeps its record against the current read and the fence served again (a window of ttl plus grace refused the first and freed on the second).
  - `a_start_inside_the_fence_window_is_not_closed`: the limit above, and the same reads leaving the record to a successor dated past the window.
  - `a_created_fence_landing_late_is_not_closed`: the out-of-band limit above, and the same fence moved to the bucket's time freeing nothing.
- `wasmkeep-cli` `cluster_cmd::fence_tests::a_created_fence_found_is_dated_by_the_bucket`: a created fence the command finds already there is dated by the bucket's time as one it created; a peer's fence keeps its date.
  - `an_absent_lease_keeps_the_newest_pinned`: absent answers between stale reads keep the window from opening; without them, it opens.
  - `the_newest_reads_only_move_forward`.
  - `a_body_dated_ahead_holds_the_newest_for_a_window_only`: an older body replaces the held one once older bodies have been read for ttl plus grace with no confirming read. A gap with no reads does not shorten the window, a confirming read ends it, and a clock stepping back counts it from the step.
  - `a_stale_read_of_a_predecessor_frees_nothing`: the bucket serves a predecessor's `released` body after the process read its successor's `live` one. The acquisition is refused as a stale read while every read is stale, and the record is held by the successor once a read is current. Judging the exhausted read anyway, or switching the table off, frees the record.
  - `a_fence_after_a_clock_step_back_frees_after_ttl_and_grace`.
  - `the_read_back_never_judges_a_stale_body`.
- `cluster::tests::heartbeat_reads_raise_the_newest_lease_bodies`: the server's heartbeat reads feed the table that its ownership records use, and a later-issued stale read does not lower it.
- `cluster::tests::a_start_over_a_created_fence_dates_its_body_after_it`: over a created fence dated ahead at the first read, or created over no object late in the check, the first `live` body is dated at least twice the skew after the fence (both fail on the start check before).
- `sim/tests/madsim_node_lease.rs`:
  - `stale_lease_reads_never_free_a_held_record`: the record clients' reads of node leases return the body served before the newest one served, one read in three. There are never two owners and never one generation for two holds, and reads behind the newest are met and read again.
  - In `each_broken_variant_is_caught`, `StaleReadsTrusted` (the same reads judged as read) and `StaleExhaustedJudged` (an exhausted read judged anyway) both give two owners.
  - `a_read_back_judging_as_read_is_caught`: the read back judging its rival's lease as read gives two owners, rarely, so the search runs to 1,000 seeds.
  - `a_first_stale_read_is_not_closed`: a stale read older than what the bucket held when the process last read, though never given to it, does give two owners. This is the limit above.
  - `a_killed_holder_is_taken_over_under_stale_reads_and_a_clock_step`: every clock steps back 2 s, and then the holder is killed. A survivor holds the actor within the bound the waiters' test uses, on every seed.
  - `stale_lease_reads_with_a_hot_operator_never_free_a_held_record`: an operator that fences four times as often, deletes the lease before every fence and runs the full skew behind, so its created fences are dated before the bodies they follow; never two owners. Its runs have no twin: the simulation's start check reads twice where the server's polls, and a twin's whole run can fall between those reads when leases are deleted that often.
  - `a_created_fence_judged_by_date_is_caught` and `an_absent_read_keeping_the_window_is_caught`: the same runs with dates alone for created fences, or with absent answers leaving the window running, give two owners (about once in 5,000 and in 1,000 seeds; a seed that showed each is checked first, and the correct rules pass it).
  - The start bound has no broken variant here: the simulation's start check waits ttl plus grace after reading a created fence, which at its timings (1.5 s, four times the skew 1.4 s) already dates past the window, and it starts its check again over a fence written during it. The server's test above covers the bound.
- `app_format::tests`: the floor's exact body, refused forms and key.
- `cluster::tests::a_floor_above_this_version_stops_the_start`:
  - a floor above the binary's minor version, or an unreadable one: refused, and no lease written;
  - a floor written during the start check: refused after the first write, with the lease left `released`;
  - the binary's own minor version, or no record: the node starts.
- `cluster::tests::the_floor_read_after_the_first_write_waits_for_an_answer`:
  - a 7 s blip of the floor's reads: the node stays checking with its lease renewed, then starts;
  - a first write whose answer was lost: still read, still refused;
  - a stop during the read: the lease is released.

## Amendment of 2026-11-24: availability

Follow-ups of the slow-bucket amendment (2026-11-20). Each changes what
a node reads or when, or what it does with a body it already has. None
changes a lease rule: what frees an ownership record, the fence, the
start check, the trust horizon and the newest-reads table stay as they
are.

### The rule

- **The failover wait judges only what was read just now.** The heartbeat
  rounds pass every node as last read to the failover wait
  (`failover::OwnerWatch`). A node that a round kept as last read (its read
  failed) or whose body is older than one this process already read
  (`node_lease::older_than` against the newest-reads table, without
  touching that table) is not news: its entry stays as the last real read
  left it, and this node's own fence of it still holds. A kept body that
  differs from the one the watch holds was read since by another app of
  the process (the heartbeats as last read are shared) and is taken as
  read, so a fence another app found reaches this app's wait at its next
  view, although its own rounds no longer read a stopped node. A nudge
  (this node's own fence) of a node the rounds no longer read lasts until
  a read shows that node again, at worst the next listing: it only allows
  tries the acquisition then decides, and only while the watch holds the
  node `live` (or does not know it): a `fenced` or `released` entry is
  judged by its date. A `live` body the watch never saw and nothing read
  just now (an app that joins the process while that node's reads fail)
  counts as in view: nothing this app read shows that node stopped
  writing. A `fenced` or `released` one takes its date. Before, a kept
  body was judged again with a later clock. A node that still wrote but
  could not be read for a horizon looked stale, and a request for its
  actors was kept until the deadline waiting for a fence that no read
  could bring. An earlier instance's body read late looked like a restart
  to a kept request. An earlier `live` body of a fenced node undid the
  fence. Now the request is answered as it would be without the wait.
  A peer whose clock stepped back writes bodies older than the newest held:
  the watch keeps its last entry, in view, until a body not older is read
  or a fence lands (the fence watch is unchanged, and sees every fresh read).
- **At most 32 reads in flight in a round** (`HEARTBEAT_READ_CONCURRENCY`),
  landing in any order: a new read is sent as soon as any read in flight
  lands, so reads that hang do not queue behind one another, and a round
  ends in about its slowest read (at most one attempt) unless more than
  32 reads hang at once. What answered is applied as it lands, in batches
  of whatever landed together, each stamped with its earliest read's send
  time (the order rule above compares that stamp, which is never later
  than the read's own). So a read that hangs delays no other node's
  renewal: the trust in the nodes that answered is renewed while the hung
  ones are still out, and a hung node keeps the trust its last heartbeat
  gave, to that heartbeat's horizon, as before. Only rounds and early
  reads set the latency the early reads are planned on; join reads (a
  hello, a hop, a certificate's name) do not, since anyone reaching the
  cluster port can cause one.
- **A node found gone leaves the live senders at once.** The process's
  table of live senders (the sender check of hops) drops a node that no
  heartbeat as last read names any more (its object is gone), as the pins
  already did, rather than at its last heartbeat's horizon. A stopped
  (`released` or `fenced`) node is left as before, until its horizon.
- **A node found gone is forgotten** once no read issued before could
  still land: twice the longest listing limit of the process's apps (60 s
  at the defaults). Before, the heartbeats as last read kept an entry for
  every node id the prefix ever had. A listing that leaves out a node
  already found gone no longer renews that mark. A read issued before the
  mark and landing after it was dropped would show the body it read until
  the next read: its trust still ends at that heartbeat's own horizon.
- **A runtime joining a process that already holds heartbeats** (a second
  app, or a runtime restarted in place) makes its first round by key: one
  read of each node held that may still write, and of its own object. The
  listing task lists at once. Before, that round listed inline, within two
  attempts, and a slow LIST held up its view and its early reads. A process
  that holds no heartbeat yet still lists first, to find its peers before
  saying hello.
- **Over TLS, the name on an unknown certificate is read by key.** When a
  client presents a certificate whose pin is not live here, the node reads
  the common name on it (the node id, or the process's name when it has
  one, [ADR 0038](0038-several-apps-per-process.md)) and, if it is a valid
  node id, reads `nodes/<name>` by key on the join-read task, as for a
  hello. That name was not verified: it only chooses what to read, and
  trust still comes from the heartbeat read. At most four such names are
  kept a period (taking them does not renew that budget, and past it a
  certificate is not even parsed), and the join-read task reads each name
  at most once a period, counted apart from the reads signed calls ask
  for, so that a certificate naming a real node never takes the read that
  node's own hello would make. A stranger reaching the cluster port thus
  makes the node read the bucket at most four times a period. A
  process with a name serving several apps finds nothing under its name
  and waits for the listing, as before.
- **The hellos wait for a live peer of this app.** The first round of
  hellos is sent once a round finds a live node of this app in the view,
  the nodes a hello goes to. Before, any other node id as last read
  counted, `released` and other apps' nodes included: the round was then
  spent on nobody, and no hello was sent when a peer showed up later.

### Tests

- `failover::tests`:
  `a_body_kept_as_last_read_neither_starts_nor_ends_a_wait`,
  `an_older_body_read_late_neither_restarts_nor_stales_a_node`,
  `a_writer_whose_clock_stepped_back_stays_in_view_until_its_fence`,
  `a_live_body_first_shown_kept_is_in_view_and_a_stopped_one_takes_its_date`
  and `this_nodes_own_fence_counts_only_while_the_node_looks_live`.
- `cluster::tests`:
  `a_peer_kept_as_last_read_is_not_stale_to_the_failover_wait` and
  `an_older_lease_body_read_later_misleads_no_kept_request` (before: `Stale`
  and `Restarted`), `a_fence_another_app_read_reaches_this_apps_failover_wait`
  (two apps in one process), `a_round_caps_its_reads_in_flight` (before: 80 at
  once), `a_gone_node_leaves_the_live_senders_at_once`,
  `gone_nodes_are_forgotten_once_no_earlier_read_can_land`,
  `a_runtime_joining_a_process_does_not_wait_for_a_slow_listing` (LIST 3 s
  late; before, the first round waited two attempts),
  `only_live_peers_of_this_app_count_as_found_for_the_hellos`,
  `hung_reads_past_the_cap_hold_up_neither_the_round_nor_the_answers`
  (three hung reads over 70 peers: answers applied within 300 ms, the round
  in about one attempt; before, nothing applied until the round ended,
  one attempt per hung read), `join_reads_do_not_plan_the_early_reads`,
  `an_app_joining_while_a_peers_reads_fail_keeps_no_request_for_it`,
  `another_apps_older_read_misleads_no_kept_request` and
  `a_late_read_does_not_bring_a_gone_node_back`.
- `cluster_tls::tests::the_name_on_an_unknown_certificate_is_kept_to_read_by_key`.
- `tests/cluster/slow_bucket.rs`:
  `a_joining_node_is_seen_from_its_first_call_while_listing_is_slow` (LIST
  3 s late, the joining node never looked for: in the view within 2 s,
  plain and over TLS; before, over TLS, only the listing showed it).
- `sim/tests/madsim_node_lease.rs`: the waiters' reads are per node, and a
  node whose read fails is passed to the watch as kept, as the server's
  rounds do. Before, any failed read left the whole round unlearnt.

## Amendment of 2026-11-27: released leases removed by the live nodes

A node id whose process stops cleanly leaves its lease `released`, and
nothing removed it but `wasmkeep cluster forget`, run by an operator. A
cluster whose nodes start under new ids (a scheduler that names each
start, a test harness) piles them up, and every reader of `nodes/` reads
them all: the heartbeat listing, `cluster status`, `cluster upgrade
status` and `finalize`. A node id that is started again under the same id
writes over its own released lease, so it leaves nothing behind.

The second part of the amendment of 2026-11-20 rejected nodes removing
those leases themselves: they would race a process starting under that id
and each other. Two things changed. The removal is now safe against a
start under that id: since 0.9 `cluster forget` replaces the lease with a
mark by a write conditioned on the version it checked, then deletes the
mark, and a starting node that reads the mark waits until the key is
absent ([ADR 0043](0043-rolling-upgrades.md#the-mark-of-cluster-forget)).
And two removers at once are safe through that same condition: the second
one's write fails on the version the first one replaced. What is left to
choose is who removes, and when.

### The rule

- **Who.** The lowest-id live node of each app that serves (not
  draining, not suspected, its lease valid), as idle expiry chooses its
  collector, among the nodes that run the removal: this node's minor
  version or a later one, so an older node beside it is passed over. The
  choice is each node's own view; two nodes that each take themselves for
  the remover for a heartbeat period are safe, as said.
- **When.** A round every ttl plus grace (15 s at the defaults). A round
  lists the keys of `nodes/` (one LIST, keys and last-modified times, no
  bodies) and reads only the keys it has not read at that time yet and
  that were not written in the last ttl plus grace plus the skew (a live
  lease is rewritten every few seconds), the most recently written first
  (so a mark is not left behind the old leases of a first round), at most
  64 per round. A key read stays judged until a listing shows it written
  again. A round with nothing to do is that one listing.
- **What.** A `released` lease of the remover's app whose `written_at`
  is older than the removal period (a day by default, and never less than
  the window `cluster forget` waits, the heartbeat horizon plus ttl and
  grace), oldest first. Each goes with the steps `cluster forget` takes
  after the finalize: the lease read with its version; the gate of the
  mark (`upgrade::forget_gate`: the app's floor at 0.9 or later, and no
  live node of the app older than 0.9), once a round; no ownership record
  of any app under the prefix naming the node, any instance (one listing
  per tenant and app, one read per record, one scan for every due lease
  not cleared at its version yet; a record that cannot be read keeps every
  lease); then the mark, `If-Match` on the version read, and its delete.
  Two differences from the command: the gate is read before the records
  (the command reads the records first, then the gate), and a migration
  tombstone under `owners/` names nobody (the command counts any object
  it cannot decode as a record as naming the node). The gate is the
  lease's app's only, while `nodes/` is the whole prefix's: a node of
  another app under the same id is not covered, as for the command
  (ADR 0043, "Nodes of 0.8.1 of another app on the same prefix"). When the
  gate blocks, nothing is written: a node never falls back to the
  read-twice-and-delete the command uses before the finalize.
- **Bounds.** At most 16 removals and ends of marks together per round,
  within one round period, and only while the node is still the remover
  (its lease task running, its lease valid, not draining), asked before
  each. A lease the scan cleared stays cleared until its version changes
  (a record written since names a process that rewrote the lease first,
  which the conditional write then refuses), so a later round removes it
  without a new scan. A lease a record names, and the leases of a round
  the gate blocked, wait ten minutes from the end of that read. A failed
  request stops the round, and the due leases of the next rounds wait a
  round, two, then four at most (a minute); the listing and the end of
  marks go on every round, since a mark left behind keeps a node from
  starting under that id and a starting node gives up on it after a
  minute.
- **A mark that stayed.** A mark dated more than ttl plus grace plus the
  skew ago (16 s at the defaults), on the remover's clock, was left by a
  removal that did not finish: a remover or a `cluster forget` that
  stopped between its two requests, or whose delete was given up. The
  remover deletes it, read right before the delete and only if it is
  still the very mark the round read (its version), as the command's
  second run does. That age is past the bound after which the removal
  that wrote it no longer sends its delete (10 s), and the skew covers a
  writer whose clock was behind. The delete's deadline (10 s) is taken
  before that read, and before the mark's write of a removal: no delete
  leaves the process past it, however long the steps before took or the
  process was held. A starting node gives up on a mark after
  four times ttl plus grace (60 s): a remover that dies right after its
  mark is replaced within a horizon, and the mark ended within a round
  and the age, about 40 s at worst.
- **The switch.** On by default. `serve --no-lease-removal`, or
  `[process] lease-removal = false` in a node file, turns it off for every
  app of the process; `cluster forget` then stays the way to remove them.
  A node with it off still counts in the choice of the remover: set it the
  same on every node.
- **What a process reads.** As first written, this amendment had the
  newest-reads table (amendment of 2026-11-24) drop a node's entry once
  every answer for ttl plus grace said its lease is gone (absent to a
  read, or left out of a listing), with no body read in between. The
  argument was that the node is then one the process never read, a first
  read of a stale body is judged as read (the limit the table already had
  for a first read), and a process starting again under the id writes its
  records after a body the listings show. That argument is wrong: a stale
  replica can serve a body of the deleted lease after the restarted
  process holds a record, and judged as a first read it frees that record
  (seed 10077). Since the amendment of 2026-11-30 the entry is kept, as
  before this amendment: an entry stays for each node id the process has
  ever read, and stale bodies older than the one held stay behind, as
  for any entry held (the unpin rule of the amendment of 2026-11-24
  still applies). What that leaves open is said there.
- Counted: `wasmkeep_node_lease_removals_total{outcome}` (`removed`,
  `ended`, `changed`, `unfinished`, `named`, `blocked`, `failed`), and
  logged.

### Why it is safe

The same argument as `cluster forget` after the finalize, made by a node:

- No lease a node wrote is deleted. The mark is written only over the
  version read; a process that wrote its lease first fails the condition.
  One that reads the mark waits for the key to be absent, then runs its
  whole check again and creates its lease over no object, the client's
  request budget plus ttl and grace after the first absent read: past the
  last delete any remover sends, and past one the network held for that
  long.
- No actor is stranded. The released lease is what frees a record still
  naming its node (section 3: an absent object frees nothing), so it stays
  while any record names the node. No new record can name it after the
  records were read: only its own process writes records naming it, and
  that process released; a new process under the id replaces the lease
  first, which fails the condition.
- No node of 0.8.1 is exposed. It does not know the mark; the gate keeps
  the removal until the app's floor is at 0.9 and no older node of the app
  is live.

### Limits, kept as documented

- **A mark's delete sent twice** (narrowed by the longer wait of a start
  after a removal: the second delete must now be held past that wait
  too). A remover whose delete got no answer
  in time ends its own mark a round later, once the mark is 16 s old; and
  a mark names no app, so the removers of two apps on one prefix may both
  end one that stayed. A remover held between its read and its delete
  sends nothing past its deadline. What is left is a delete already sent:
  if the network holds the first one until after the second was read and
  sent, it lands, a node starts under that id, and the second then lands
  after that node's create, the new lease is deleted: the node stops at
  its next write and is started again. The first delete must be held past
  the mark's age (16 s) and the second one past the node's create (15 s
  after the key was found absent), the limit `cluster forget` already has
  for a delete that lands late. A delete conditioned on the mark's
  version would close it; `object_store` 0.14.2 has no conditional
  delete. The
  simulation runs with requests held at most 2.5 s, below those bounds
  in its scaled timings; at timings where they were above it (a 1 s ttl),
  the correct rule lost a node's lease on one seed in a few thousand.
- **Only where a node runs.** An app with no live node, or whose upgrade
  to 0.9 is not finalized, has no remover: its released leases stay until
  it has one, or until `cluster forget`.
- **The gate is one app's.** The gate covers only the app the released
  lease names, while `nodes/` spans the whole prefix: a node of `0.8.1` of
  another, unfinalized app started under the very id being removed would
  write over the mark (ADR 0043, the same limit for the command).
- **A start after a removal waits longer.** A start that read a mark
  under its id, or saw the released lease it watched go, watches the
  absent key for the bucket client's request budget plus ttl and grace
  (45 s at the defaults) before it creates its lease, so a delete of that
  removal held by the network lands first. The 60 s bound on a mark that
  stays is unchanged and counts from the first read of the mark; the
  longer wait starts once the key is absent.
- **The cost of the record check.** A scan reads every ownership record
  under the prefix once, for every due lease not cleared at its version
  yet, and a round with a lease to remove lists the heartbeats for the
  gate. A lease a record names waits ten minutes, so a record that keeps
  naming a stopped node costs one scan every ten minutes, not every round.
  On a large app with frequent new ids, a scan for each new due lease is
  the worst case. Turn the removal
  off and run `cluster forget` at a quieter time if that matters.
- **A mark dated ahead** of the remover's clock waits until that clock
  passes its date plus the age.

### Tests

- `lease_removal::tests`: a released lease removed only after the
  finalize and only past the period (`an_old_released_lease_is_removed_after_the_finalize`),
  a live older node blocking it (`a_live_older_node_blocks_the_removal`),
  records naming the node, an unreadable one, a tombstone
  (`a_record_naming_the_node_keeps_its_lease`), a mark that stayed ended
  and a young one left (`a_mark_that_stayed_is_ended_and_a_young_one_is_left`),
  the bounds per round (`a_round_is_bounded`,
  `keys_are_read_once_and_a_bounded_number_per_round`) and the command's
  window (`never_younger_than_the_window_of_cluster_forget`).
- `node_lease::tests::a_lease_gone_for_the_window_is_kept` (named
  `a_lease_gone_for_the_window_is_dropped` before the amendment of
  2026-11-30) and
  `absent_answers_between_stale_bodies_never_drop_the_newest`;
  `node_lease::tests::forget::a_held_remover_never_deletes_a_lease_written_after_the_mark`
  (a remover held between its read of a mark and its delete, past its
  deadline, while another ends the mark and a node writes its lease: it
  sends nothing); `lease_removal::tests::one_scan_of_the_records_covers_every_due_lease`,
  `a_failed_round_pauses_the_next_ones`,
  `a_round_stops_when_told_and_marks_share_the_bound` and
  `a_mark_is_read_before_old_released_leases`.
- `tests/cluster/upgrade.rs`:
  `released_leases_are_removed_by_the_live_nodes_after_the_finalize`
  (a node stopped cleanly, its lease removed by the other, a mark left
  behind ended, the node started again under its id over no object).
- `sim/tests/madsim_lease_removal.rs`: one node id stopping and starting
  again over and over beside removers, one of which now and then dies
  right after its mark landed, now and then two at once, slow requests
  and late replies. No lease a node wrote is deleted, a lease whose node
  a record names stays, and no mark is left once a remover runs alone. The
  start check of the simulations' node now follows the server's rule for
  a mark. Broken, each is caught: the delete without the mark, a start
  check that takes the mark for an object, no read of the records, marks
  never ended. Two fixed scenarios: a remover held 12 s between its read
  of a mark and its delete (caught without the deadline), and a reader
  served absent answers and a stale body in turn for three windows
  (caught with only newer bodies ending the absence, and with no table).
  Not modelled there: peers that could own the node's actors, a gate that
  blocks, a second app on the prefix.

### Second part (same amendment): the renewal's budget

The renewal's budget left a gap in which a single slow renewal runs a
lease out, one way to the "this node's lease ran out" warning (seen now
and then on a node that had just started; that this was its cause there
is not established). The arithmetic of section 5, as built:
renewals a heartbeat period apart from the previous send (3 s), each
bounded by a third of `ttl - safety` (2.67 s), the lease valid 8 s after
the send of the last acknowledged write. After a write acknowledged at
0, the renewal at 3 s times out at 5.67 s; the next goes at 6 s and may
take until 8.67 s, past the 8 s of validity. One timeout, and the lease
runs out about 2.3 s later whenever the retry is slow too. And a renewal
that landed with its answer lost is adopted by the next one's conflict at
its stored date, which is older than that next send: that left less
again.

- **The spacing counts from the last acknowledged write**, not from the
  last send: the next renewal is due a spacing after the `written_at` of
  the write the lease's validity counts from. After an adopted write of
  this process that landed late, that date is older, so the next renewal
  goes at once.
- **A failed renewal is followed at once** once its attempt ended (a
  timeout), and a quarter of a spacing after its send otherwise (a quick
  error), never in a tighter loop. The next renewal is never more than a
  spacing from now, so a wall clock stepped back does not hold it back.
- **Adoption is progress only when it is newer.** A conflict whose re-read
  shows this process's own write adopts it only if it is newer than the
  write held (another version and a later date). Otherwise the next write
  is conditioned on what is stored, the validity stays the held one's, and
  it counts as a failed renewal (tried again soon), not as a success that
  would be followed at once again and again.
- **The first write** is bounded by the same attempt (it was bounded by
  2.67 s), and the read of the upgrade floor that follows it never holds a
  due renewal back: it is dropped when the renewal is due, and made again
  after it.
- **The budget.** The spacing and the attempt are each a quarter of
  `ttl - safety` (2 s at the defaults; the spacing never above a
  heartbeat period), so `spacing + 2 * attempt < ttl - safety`: after a
  renewal that times out, another may take its whole attempt and still
  land 2 s before the lease runs out. A lease write every 2 s instead of
  every 3 s: half again as many writes to `nodes/<id>`.
- **The last attempt that fits.** A renewal sent when no whole attempt
  would fit after it before the lease runs out may take the rest of the
  validity instead of the quarter (from 4 s left, at the defaults): a slow
  bucket answering in 2.0 to 2.67 s, which the attempt of 2.67 s used to
  wait for, can still renew the lease with that last write. The other
  renewals keep the quarter, so a write that hangs is given up in time
  for the next one.
- Unchanged: the validity of a write (`written_at + ttl - safety` on the
  node's own clock, so a lease that cannot be renewed still runs out and
  every hold ends, fail-closed), the heartbeat period, the horizon and
  every other read's attempt (`lease_attempt`, 2.67 s), which judge
  peers.

Tests: `node_lease::tests::a_timeout_then_a_slow_retry_keeps_the_lease`,
`a_timeout_then_a_conflict_that_adopts_keeps_the_lease` and
`a_slow_first_write_then_a_timeout_keeps_the_lease` (a first write answered
2.6 s after its send) run a lease through those renewals with this schedule
(kept) and with the one before (it runs out);
`an_adopted_write_that_is_not_newer_is_a_failure` and
`the_last_attempt_that_fits_runs_to_the_end_of_the_validity`. The
simulations' node renews on this schedule too. Its writes, closer
together, leave stale reads less room: three broken variants of the
amendment on lease reads are now caught rarely (a created fence judged by
date at seed 7548, a read back judged as read at 4046, an absent read
keeping the window at 87854, 127417 and 128996 of the first 130,000), and
a seed that showed each is checked first (since the amendment of
2026-11-30 the first two are 16838 and 6014: 7548 and 4046 reached two
owners only through the pruning that amendment removes). Two of those seeds, 87854 and
127417, also give two owners with the correct rules under the hot
operator: on 87854 the operator deletes a live lease, and a fence it
created earlier, whose create had timed out, lands after that delete with
its old date and frees the record the running process holds. That is the
limit this record keeps for a live lease deleted out of band ("What it
does not close", #303), now reached by the simulation; the known seed of
that variant is 128996, where the correct rules hold. Since the amendment
of 2026-11-28 both seeds hold with the correct rules.

## Amendment of 2026-11-28: a created fence dated ahead

`operator_fence` dated a fence it created over a missing `nodes/<id>` by
the operator's clock, read before it sent the create. `If-None-Match: *`
cannot tell one absence from another, and `object_store` (0.14.2) retries
a conditional create after a 5xx for up to 180 s, so a create could land
over a later absence: after a process of that id started over no object,
took actors, and had its lease deleted out of band. The free rule then
trusted the old date, and freed that process's records while its lease
was valid (#303). `cluster fence` moving a created fence it finds to the
bucket's time closed only the case it sees, not a create that lands after
the command has exited.

### The rule

A fence `operator_fence` creates is dated so that it lands, if at all,
before its date, whatever absence it lands over:

- **Bounded.** The create is given up when a timer started right before
  the clock that dates it is read ends (`OPERATOR_FENCE_BOUND_MS`, 10 s,
  for `cluster fence` and `app delete`; `FenceCreate` pairs the timer
  with the date ahead). A create the bucket client is still retrying is
  dropped then, and the command fails with an error that says a fence may
  have been written and to run it again (which finds it, `NotLive`). A
  fence over an object that is there (`If-Match`, keeping its date) is not
  bounded: it waits for the client's retries, as before.
- **Dated ahead.** Its `written_at` is the operator's clock, read right
  before the create is sent, plus at least as long as that create may take
  to land: the bound, plus as long as a write given up on may still take
  to land (`UNRESOLVED_WAIT_MS`, 30 s, as the resolver of an unresolved
  acquire assumes). `CREATED_FENCE_AHEAD_MS`, 40 s at the defaults.
- **Never moved back.** `cluster fence` still moves a created fence it
  leaves behind to the bucket's time plus a second and the skew when that
  is later (an operator's clock more than 38 s behind the bucket's at the
  defaults: 40 s less the second and the 1 s skew), never earlier. Its
  clock warnings judge the clock the fence was dated from, before the 40 s.

This replaces section 2's "its `written_at` set to the operator's clock"
and the first bullet of "What it does not close" for those fences. The
free rule, the ordering of a created fence (`older_than`, its window of
twice the skew), and the start check are unchanged.

### Why it is safe

A process whose records the fence frees made its last acknowledged write
before the fence landed (any later write is conditioned on the version the
fence replaced, or creates over no object, and fails). The fence landed
before its date, so that write is dated before the fence's `written_at`
within the skew bound, which is section 2's premise for the time bound:
the process's validity ended at that write's `written_at + ttl - safety`
on its own clock, before the reader frees at the fence's
`written_at + ttl + grace` on its own. A create that lands at once is
dated 40 s past its landing: safe, only later.

Ordering, while the fence stays: every body written before the fence
landed is dated before the fence, so older than it, as before (by 40 s
more). A process starting over the fence writes its first body no earlier
than the fence's date plus twice the skew (the start check already waits
out a created fence's date), so its bodies are newer. A fence that is
deleted before its date is the exception: see "What it does not close".

### Why the date is never moved back

Issue #303 proposed a second step: once the create is confirmed, move its
date back to the bucket's time with `If-Match` on the created version, so
the cost falls only on a create that was never confirmed. That is unsafe
under stale reads, which the amendment on lease reads covers: two created
fences are ordered by date alone, so a reader that read the fence dated
ahead keeps it as its newest. Moved back, the fence lets the node's next
process start up to 40 s earlier, and its bodies are dated before the
fence the reader holds, so older to it; served the first version again
once that date is ttl plus grace old, the reader frees the record that
process holds while its lease is valid
(`node_lease::tests::a_created_fence_is_never_moved_back`). Only a
forward move is safe: it never lets a process start sooner than a reader
expects.

### Why not reader-side dates

Readers judging a created fence by `max(written_at, last-modified + 1 s +
skew)` would need `Bucket::get` to return the last-modified time, and
nodes of 0.9 judge `written_at` alone: in a 0.10 cluster with 0.9 nodes
(ADR 0043, N±1), a 0.9 reader would still free on the old date. Dating
ahead is a writer change only. A 0.9 node reads the fence by the same
rules (its `frees`, `older_than` and start check are those of this
version), so it is covered as soon as the fence is written by this
version's command.

### Cost

- A node's actors are free 40 s later after a fence over a missing
  object: 55 s after the command instead of 15 s, at the defaults. A fence
  over an existing object keeps that object's `written_at`, unchanged.
- A process restarting under that id over the fence waits until the
  fence's date plus twice the skew on its clock (42 s after the command at
  the defaults: 40 s plus twice the 1 s skew, instead of the check's own
  wait).
- `cluster fence` over a missing object fails after 10 s against a bucket
  that keeps answering 5xx, where it waited for the client's retries
  before; over an existing object it still waits for them.

### What it does not close

- A fence created by an earlier version's command (0.9 or before) is
  dated when sent, as before; run the command of this version.
- A held create of a node's own first lease (`start` over no object),
  landing over a later absence, names another instance and can free the
  running process's records at once (the second bullet of "What it does
  not close" above). Deleting a live lease out of band stays outside the
  guarantee.
- A write given up on that lands more than 30 s later, as everywhere
  `UNRESOLVED_WAIT_MS` is assumed.
- **A created fence deleted before its date** (out of band, or by a
  delete held by the network and applied late), under stale reads. This
  limit is new with the date ahead. A reader that read the fence keeps it
  as its newest. The node then starts over the absence, and its start
  check waits ttl plus grace from that absence, not until the fence's
  date, so its bodies are dated before the fence and are older to that
  reader. Once the reader's unpin window (ttl plus grace) has passed on
  behind reads, the next older body replaces the newest held and is
  judged as read. If that body is a stale one, for example an older
  created fence that is ttl plus grace old, it frees the record the node
  holds. Two owners. It needs an out-of-band delete of the fence, a reader
  that read the fence before it went, and stale reads. #303 needed the
  delete of a live lease alone, and two owners followed on a bucket that
  never serves stale reads. Seed 62397 of `madsim_node_lease` reaches it
  under the hot operator, whose deletes the simulated bucket sometimes
  applies late. It is the one seed of the first 130,000 that gives two
  owners with the correct rules; dated when sent, two seeds did (87854
  and 127417). The seed is skipped there and checked to still fail. No
  date chosen by the writer alone avoids both cases. Ordering a fence
  that vanished needs its date bounded by about ttl plus grace less four
  times the skew past its landing (15 s less 4 s, 11 s at the defaults),
  while #303 needs
  at least the bound plus 30 s. A start check that waits out the date of
  a created fence it read and that then vanished, or a reader that does
  not unpin onto a body older than one it refused, would narrow it. Both
  are node changes, and nodes of 0.9 would not have them. The second is
  made in the amendment of 2026-11-30 (4); seed 62397 already holds since
  the continuous run of 2026-11-30 (2).

### Tests

- `node_lease::tests::a_created_fence_landing_late_frees_nothing_early`
  (the deterministic case of #303: sent at 100 s, b started at 108 s, the
  create landing at 109 s; held at 115.5 s and until the fence's date plus
  ttl and grace, free after), `a_created_fence_is_never_moved_back` and
  `only_the_create_of_an_operator_fence_is_given_up` (a create parked
  past its timer is given up and nothing is written; a fence over a live
  lease is not given up).
- `tests/cluster/node_leases.rs`:
  `a_fence_over_a_deleted_heartbeat_frees_its_actors`, dated 1 s ahead
  at its scaled timings, frees after that date plus ttl and grace.
- `sim/tests/madsim_node_lease.rs`: the operator dates its created
  fences ahead by the simulation's `UNRESOLVED_WAIT_MS` (3 s: its client
  gives up after 300 ms and its bucket applies a slow request up to 2.5 s
  after it arrives). Seeds 87854 and 127417, which gave two owners under
  the hot operator, hold and are no longer skipped; they run first in
  `stale_lease_reads_with_a_hot_operator_never_free_a_held_record`. The
  broken variant `StaleFenceDatedNow` (the fence dated when sent) is
  caught on 87854 (`a_created_fence_dated_when_sent_is_caught`).
  `StaleFenceByDate` keeps fences dated when sent: the window of a created
  fence matters only for one an older command wrote, since a body written
  before a fence dated ahead is dated well before it (seed 7548 showed
  it then; 16838 since the amendment of 2026-11-30). Dated ahead, the timings of `StaleAbsentKeepsWindow` moved:
  128996 no longer shows it, and its known seed is now 73281, where the
  correct rules hold (62397 shows it too, but fails with the correct
  rules, as said above).
- The same simulation over the first 130,000 seeds, the correct rules
  under the hot operator: two seeds give two owners with fences dated
  when sent (87854, 127417), one with fences dated ahead (62397, the
  limit above: `a_fence_deleted_before_its_date_is_reached_on_its_known_seeds`).

## Amendment of 2026-11-29: an instance is never live after its own end

Readers order two bodies of one instance by state, not by date: a
`fenced` or `released` body is newer than any `live` one
(`older_than`), and a peer whose view holds a `fenced` body refuses later
`live` bodies of that instance. Both rest on one premise: an instance
never writes `live` after its end. The start broke it (#354):

1. The start check finds the key absent, or a stopped predecessor's
   body, and sends the first write, `live X`. The bucket applies it, but
   the reply is lost or times out.
2. No retry gets through for ttl plus grace (15 s at the defaults). The
   orphan `live X` is not renewed, and a peer fences it, correctly:
   `fenced X`. An operator's `cluster fence` on a node stuck starting
   does the same sooner.
3. The next retry fails its condition and the re-read finds `fenced X`:
   the write is lost, and the node goes back to the start check, with the
   same instance (section 1).
4. The check read `fenced X` as any fence, a stopped predecessor's, waited
   out its date, and wrote `live X` over it.

On a read-after-write consistent bucket this costs availability only:
each peer that read the fence keeps the node fenced in its view for as
long as that process lives, so it routes nothing to it and never fences
it again if it dies, and its judging reads of the node's records are
refused as stale until the unpin window passes. A restart clears it. Under
stale reads of `nodes/` (outside the supported bucket contract) it gives
two owners: a peer that holds `fenced X` as its newest body ranks every
`live X` body below it, so a stale read of the fence is not behind
anything, is judged, and frees the record the node holds.

### The rule

- **The first write.** It is tried again while it gets no answer, as
  before. A try whose condition fails after one that got no answer stops
  the start, whatever the re-read found (a fence of this instance, a
  twin's or a successor's body, an absent object): the unanswered try may
  have landed, and been fenced or replaced since. The verdict is the one
  that body gives ("this node was fenced", "another process runs with
  this node id", ...), with a reason saying the first write got no answer
  and a later try found the object changed. A first write whose condition
  fails on its first try still goes back to the start check (a peer
  fenced a stopped predecessor meanwhile, or a twin started), since
  nothing of this instance can have landed.
- **The start check**, as a backstop: any of its reads, the first or a
  later one, that shows a `fenced` body naming this process's own
  instance stops the start with the fenced verdict. A `released` body of
  this instance is not looked for: only this process writes one, after
  its start.
- `wasmkeep serve` exits with that error (a non-zero status), as for any
  start verdict. The next process has a new instance, reads the fence as
  a stopped predecessor's, waits out its date and replaces it. Nothing was
  acquired under the old instance, so nothing is stranded. A supervisor
  restarts it: systemd's `Restart=on-failure` (the deployment guides'
  unit) restarts on that status. With several apps in one process
  (`serve --node-file`), the app's runtime is started again in place after
  the supervisor's backoff, under a new instance, as after any verdict. A
  node run with no supervisor now stays down where it used to go on.
- Readers, `older_than` and the view's rule are unchanged. A `live` body
  after a fence cannot be told from a stale one by date (a fence keeps the
  `written_at` of the last `live` write, and the rule ignores dates on
  purpose, since that clock may have stepped back), so the fix is on the
  writer, which restores the premise the readers rely on. (The amendment
  of 2026-11-30 (3) then orders the two by date after all. A stale
  `live` body is dated at or before the end. An instance whose clock
  stepped back then holds a reader back from its true end until a dense
  run of judging reads, or longer: see there.)

Not chosen: taking a new instance in place inside the process (the
instance is in the membership payload, the transport and every `Owners`
of the process), and changing the readers (above). The amendment of
2026-11-30 (3) keeps that choice for the start loop's return to the
check, since no write of the instance can have landed there.

### What it does not close

- **A fenced lease deleted out of band, then the unanswered create
  landing.** It needs both: a start whose first write creates the
  object (none existed) and gets no answer, its body fenced and the
  fence deleted (by hand, or by a tool that deletes `nodes/` objects;
  `cluster forget` refuses a fenced lease, and the live nodes remove only
  `released` ones), and then a retry of that create landing over the
  absence. The retry succeeds, so nothing tells the start that its
  instance was ended. Deleting a fenced lease is outside supported
  operation, as deleting a live one is. (From 0.15 the live nodes also
  remove a `fenced` lease, ADR 0054 section 8, but only once it is older
  than the removal period, a day by default: far past any retry of a
  start's create, which ends within its attempts.)
- Nodes of 0.10.0 and before keep the old start and can still break the
  premise in a cluster beside 0.10.1 nodes: it needs a first write that
  landed without an answer and then ttl plus grace without the bucket on
  that starting node. Upgrading every node closes it.

### Tests

- `sim/tests/support/bucket.rs` keeps, per key, the instances its writes
  ended (`fenced X`, `released X`), and counts every later `live X`
  written under that key, through other writes or not; one after a delete
  of the key is counted apart (the limit above). `madsim_node_lease`
  asserts the first count is zero in every variant but the one that
  breaks the start. Over the first 40,000 seeds:
  - On 0.10.0's start, counting only a `live X` written over the body
    `fenced X` or `released X` it replaced: 1,884 seeds of the correct
    rules (4.7 %), 1,827 of `StaleReads`, 76 of `StaleHotOperator` and 50
    of `StalePeersHotOperator`.
  - With the start check's backstop alone, the per-key count still found
    9 seeds of the correct rules (5 of them with no delete of the key), 2
    of `StaleReads`, and 8 and 10 of the two hot-operator variants (all
    after a delete). In the cases with no delete, a retry whose condition
    failed on a twin's body went back to the check, which then read the
    twin's body and let the instance write `live` again.
  - With this amendment: none in any of the four. 2,415, 2,443, 2,068 and
    2,787 starts stopped instead. After a delete of the key (the
    documented limit): none in the correct rules or `StaleReads`, and 8
    and 9 seeds in the two hot-operator variants, whose operator deletes
    leases out of band.
- `StartOverOwnEnd`, the server's start before this amendment (the first
  write still tried again while it gets no answer, but a failed condition
  after it goes back to the check, which takes its own fence for a
  predecessor's), is caught by that count from seed 19 (213 seeds of the
  first 40,000; `a_start_over_its_own_end_is_caught`).
- The simulated start follows the server's (`LeaseNode::try_start`).
  `run_node` then starts the process again under a new instance, and so
  do the other simulations whose nodes restart: `madsim_lease_removal`,
  `madsim_socket_home`, `madsim_expiry`, `madsim_early_release`,
  `madsim_replication` and `madsim_alarm_index` (the last three reach it
  within 2,000 seeds).
- `StalePeersHotOperator` (the hot operator's stale reads, with the
  peers' reads stale too: heartbeat rounds, the fence watch and the start
  check) is a gate,
  `stale_peer_reads_with_a_hot_operator_never_free_a_held_record`, with
  seed 34915 run first. That seed gave two owners through this path
  before the fix, and so did seed 37507 of `StaleReads`, now run first in
  `stale_lease_reads_never_free_a_held_record`.
- `tests/cluster/node_leases.rs`:
  - `a_first_write_fenced_before_its_reply_stops_the_start`: the first PUT
    lands, is fenced, and its reply is lost. The start stops with the
    fenced verdict, nothing is written over the fence, and the next
    process starts under a new instance.
  - `a_first_write_replaced_before_its_reply_stops_the_start`: the same,
    with the first PUT replaced by a twin's body. The start stops as for a
    twin.
## Amendment of 2026-11-30: gone leases kept in the newest reads

The amendment of 2026-11-27 made a process's newest-reads table drop a
node's entry once every answer for ttl plus grace said the node's lease
was gone. Seed 10077 of `madsim_node_lease`, under the plain stale reads,
gives two owners with that rule. n1 fenced n2's process, and the
operator's delete of the lease (its answer lost) landed. The key stayed
absent past ttl plus grace, and n1 dropped its entry for n2. n2 then
started again, created its lease and acquired an actor. n1's next judging
read was served the `live` body of n2's predecessor by a stale replica.
With no entry, that body was a first read, judged as read, and it freed
the record n2's new process held.

### The rule

- An entry is never dropped for being gone. Every answer saying the lease
  is gone still marks it (`gone_since_ms`), and a body read or a listing
  that shows the key still clears that mark, but the entry stays, with
  its newest body, however long the lease stays gone. This is the rule of
  0.9.2: the table holds one entry per node id the process ever read,
  about 100 to 200 bytes each, for the life of the process.
- No bound on gone entries. A first form of this fix evicted the longest
  gone past 1,024 of them. Once more released leases than that are
  removed (a cluster whose nodes start under new ids), eviction reopens
  the hole above for an id that starts again.
- The broken variant `ReadFault::GoneDropped` keeps the rule of
  2026-11-27 for the tests.

### What it does not close

- **The same last body, served stale after a removal and a restart.** A
  reader holds the last body of a lease that is then removed: `released
  i1` of a day-old lease the remover deleted, or the `fenced` body of a
  lease deleted out of band. The node starts again as i2 and acquires.
  A stale replica then serves that same last body, before the reader has
  read any body of i2 (once it has, the old body is behind). It is not
  older than the one held, so `behind()` is false, and a `released` or
  `fenced` body that old frees, so it frees i2's record. Two owners. Only bodies older than the
  one held (seed 10077's `live` body of i1) are closed by keeping the
  entry. This is the class "a first read that is stale" of the amendment
  of 2026-11-24, present in 0.9.2 with `cluster forget`; the removal by
  the live nodes (amendment of 2026-11-27) makes the removal routine
  rather than an operator's act. It needs stale reads that serve a body
  of the deleted lease after the new process's start check (45 s over
  the absent key after a removal) and its acquire. Known, not closed in
  0.10.0, and a follow-up for 0.10.1. The ownership record carrying the
  date of its holder's lease when it acquired, so a reader refuses a body
  dated before it, would close it (a format change, as said there).
- The table grows by one entry per node id ever read, as in 0.9.2.

### Tests

- `node_lease::tests::a_lease_gone_for_the_window_is_kept`: a `fenced`
  body, gone for the window, stays held, and i1's earlier `live` body is
  behind; with `GoneDropped` the entry goes and that body is not behind.
  `absent_answers_between_stale_bodies_never_drop_the_newest` ends on a
  whole window of absent answers with i1's body still behind.
- `sim/tests/madsim_node_lease.rs`: `StaleGoneDropped` is caught on seed
  10077 (`a_gone_lease_dropped_from_the_newest_reads_is_caught`), where
  the correct rules hold. The pruning hole had given two owners on the
  known seeds of two other broken variants, so they have new ones where
  the correct rules hold: `StaleFenceByDate` on 16838 (was 7548) and the
  read-back variant on 6014 (was 4046), found by a 20,000-seed search.

## Amendment of 2026-11-30 (2): the unpin window opens only on a continuous run

Seed 10239 of `madsim_node_lease`, under the plain stale reads, gives two
owners with the unpin window of the amendment of 2026-11-24. n3 held n1's
`live` body of one instance, and a stale replica served it the `fenced`
body of n1's earlier instance three times: behind, so the window started.
n3 then read n1 no more for longer than ttl plus grace (its own renewals
timing out). Meanwhile n1 started again and acquired an actor. n3's next
judging read was served that same `fenced` body. The window counted the
time with no reads, so it had run: the body was unpinned, judged as read,
and it freed the record n1's new process held.

### The rule

- **Superseded instances.** Each entry of the newest-reads table keeps
  every instance whose bodies it held and then replaced with a body of
  another instance. A process that was succeeded never writes again, so
  a body naming one of them is a stale read: the unpin window never makes
  it the newest, however long it is read. The list has no bound, one
  short string per instance ever seen, for the life of the process, as the
  entries themselves. A bound (a first form kept the last 8) is passed by
  a crash-looping node within minutes, and an instance evicted from it
  could be unpinned again.
- **A continuous run.** The window counts from the first behind read of
  a run, and the run starts again at a behind read that comes more than
  ttl after the behind read before it (or before it on a clock that
  stepped back). An open window so needs at least three behind read
  times, none more than ttl after the one before, spanning ttl plus grace
  (with a grace of 0, which `LeaseConfig::new` allows when safety covers
  twice the skew, two reads exactly ttl apart open it), with no read
  confirming the newest held. This closes the windowed form of seed
  10239, stale reads on either side of a gap in reads longer than ttl,
  for every body, not only a superseded instance's: a created fence (no
  instance), the same instance's `fenced` or `released` body read behind
  its `live` one through a window (the immediate form is not closed:
  below), and a predecessor the reader never held.
- **Why ttl.** ttl is a heuristic on how dense the behind reads must be,
  not a bound tied to the start check: a start check over an ended body
  already ttl plus grace old returns after one more read
  (`the_start_check_shortcut_keeps_its_bound`), so a restart and its
  acquire fit in a second or two, well inside one gap of ttl (the
  counterexample below). What the rule gives is the read density above:
  a reader that read the lease behind only around an outage longer than
  ttl never unpins. A reader that wants a record judges it again far
  more often than every ttl (a waiter asks again within a second), so a
  body dated ahead, with the same instance's or a successor's current
  bodies served continuously, still unpins after the window.
- The broken variants keep the rules before for the tests:
  `ReadFault::UnpinsSuperseded` ignores the superseded instances (the
  continuous run kept), and `ReadFault::UnpinAcrossGap` counts the window
  from the first behind read however long no read came since, with the
  superseded instances ignored too, so the gap is what it tests.

### What it does not close (for 0.10.1)

- **A store serving the stale body continuously** for ttl plus grace
  (behind reads none more than ttl apart) still unpins it, as the rule of
  2026-11-24 says: only a superseded instance's body stays behind.
- **Behind reads straddling a restart within the density.** At the
  defaults (ttl 10 s, grace 5 s), behind reads at 0, 10 and 15 s open the
  window. A restart and its acquire fit between two of them (the start
  check's shortcut above), and the read at 15 s, served a body of the
  predecessor the reader never saw succeeded (or a created fence), is
  unpinned, judged as read, and frees the new process's record.
- **After a reader restarts**, its table is empty. A predecessor it never
  held, so never saw succeeded, can be unpinned only through such a
  continuous run; a first read that is stale stays open, as said in the
  amendment of 2026-11-24.
- **Re-pinned by date: a safety limit.** A predecessor's body dated after
  its successor's (a clock that ran ahead and was then corrected), served
  by one stale judging read, is not older by date: it replaces the body
  held and is judged as read, and it frees the records naming the
  successor. `replace()` then also records the live successor as
  superseded, so its true bodies never unpin until their dates catch up.
  This order-by-date hole predates this amendment (the amendment of
  2026-11-24 orders bodies of different instances by date, a clock beyond
  the skew allowed voiding the bound). Narrowed in 0.10.1: once the
  successor is read writing again, the predecessor is superseded and its
  bodies stay behind; before that, and for a predecessor the reader never
  held, it remains (amendment of 2026-11-30 (3)).
- **The same instance, ended after live, at once.** A limit of 0.10.0.
  In 0.10.1 the end is behind a later-dated `live` body of its instance,
  for a reader that has read that body. The start never re-enters the
  check after a write that may have landed (amendment of 2026-11-30 (3)).
- **Created fences** (`fenced`, no instance) were not in the superseded
  list. A limit of 0.10.0. In 0.10.1 one is superseded once the process
  that replaced it is read writing again (amendment of 2026-11-30 (3)).
- **The deleted-fence limit** of the amendment of 2026-11-28 (a created
  fence deleted out of band before its date) is narrowed to a continuous
  run, not closed: its known seed, 62397, now holds with the correct
  rules (kept as a seed that must hold, below), and no other seed is
  known. The CHANGELOG keeps it as a known limit.
- **Sparse judging reads.** Judging reads of a node more than ttl apart
  never open the window, so a body dated ahead can hold that node's
  records unfreed on that process for as long as that lasts. Liveness
  only; a waiter's retries are far closer than ttl.

Follow-ups for 0.10.1, besides the fixes above: count the run on a
monotonic clock rather than the wall clock; a sim variant whose store
keeps serving one stale body (sticky-stale), so the superseded list has
simulation evidence; and a sim liveness case for the unpin (a body dated
ahead, then taken over within a bound). All three are done in 0.10.1
(amendment of 2026-11-30 (3)).

### Tests

- `node_lease::tests::a_superseded_instance_is_never_unpinned`: i1's
  `fenced` body read behind every 5 s for the window stays behind; with
  `UnpinsSuperseded` it is unpinned. The same instance's older bodies
  still unpin.
- `node_lease::tests::behind_reads_across_a_gap_never_unpin`: a created
  fence read behind every ttl plus 1 ms never unpins; with
  `UnpinAcrossGap` it does once the window from the first read passed; a
  run with reads every ttl unpins after the window.
- `a_body_dated_ahead_holds_the_newest_for_a_window_only` reads within
  ttl of each other through the window, and still unpins after it.
- `sim/tests/madsim_node_lease.rs`: `StaleUnpinAcrossGap` is caught on
  seed 10239 (`an_unpin_across_a_gap_is_caught`), where the correct rules
  hold.
- `StaleUnpinsSuperseded` (the superseded instances ignored, the
  continuous run kept) was dropped from the simulation: it had caught seed 10239 with the window of
  2026-11-24, and with the continuous run it is caught on no seed below
  2,000. The superseded list so has unit-test evidence only; a
  sticky-stale sim variant is due in 0.10.1.
- `StaleAbsentKeepsWindow` was no longer caught on 73281 either, nor on
  any seed below 20,000, as the continuous run hides it there: its fault
  now also counts the window across gaps (the rule before), so the absent
  answer is what it tests, and 73281 stays its known seed.
- `a_killed_holder_is_taken_over_under_stale_reads_and_a_clock_step`
  still takes over within its bound.
- Seed 62397 holds under the hot operator: its skip and
  `a_fence_deleted_before_its_date_is_reached_on_its_known_seeds` are
  gone, and it runs first in
  `stale_lease_reads_with_a_hot_operator_never_free_a_held_record`, so
  the deleted-fence limit keeps a witness that must hold.

## Amendment of 2026-11-30 (3): superseded bodies, the same instance's end, a monotonic run

The amendment of 2026-11-30 (2) left four reader holes for 0.10.1 and
three follow-ups. This one narrows the holes and does the follow-ups.
The writer stays as the amendment of 2026-11-29 left it.

### The rule

- **Succeeded, then superseded.** A body of another instance (or a fence
  an operator created over a deleted object, `fenced` with no instance)
  can replace the newest body held: by the order of bodies, or through the
  unpin window. What it replaced is then pending, not yet superseded, and
  ordered by date like any body. It becomes superseded once the instance
  now held is read writing again: a `live` body of it, dated strictly
  after the body held and after the pending one, and current on the
  reader's wall clock (no later than twice the skew allowed after it, no
  earlier than ttl plus grace before it). A `fenced` or `released` body of
  the holder never confirms it, since an end keeps the date of its last
  `live` body. A renewal or a heartbeat round read a few seconds later
  does it. A stale body never held, dated ahead, can so replace the
  running instance by its date, as in 0.10.0. The running instance is not
  buried by it: once its dates pass the stale body's, it takes the entry
  back, as in 0.10.0. A dead instance's stale body cannot confirm itself
  once it is older than ttl plus grace (it is no longer current). Before
  that it can, through a replica that lags: see "A confirmation from a
  lagging replica" below.
- **A superseded body is behind whatever its date.** In `behind()` and
  `observe()` the check comes before the date order. It never replaces
  the newest held and never confirms it. It neither starts nor extends the
  run of behind reads. Before, it was checked only before the unpin, and
  in a first form of this amendment it still counted toward the run: a
  lagging replica serving a superseded body through the window, then the
  running instance's earlier end, unpinned that end at its first read.
  Superseded instances are kept by name, one short string each, for the
  life of the process. Superseded created fences are kept as one date,
  the latest: any created fence dated at or before it is superseded, since
  an earlier fence, raised or created again since, is dated before it
  (the skew allowed orders them).
- **Displaced by an unpin.** An unpin may go to a stale body: a store
  serving one continuously, a limit kept below. What it displaced is
  pending like any replaced body, so the running instance takes the entry
  back at its first current read dated after the unpinned body, whatever
  stale reads come between (as in 0.10.0). One exception: a body of a
  displaced instance dated beyond the reader's clock plus twice the skew
  is behind and does not touch the run. That is a node whose clock ran
  ahead and was unpinned away from: its stale body does not come back at
  once by its date, until the reader's clock nears that date. A
  displaced instance is superseded by the rule above, once a newer
  current body of the holder dated after it is read.
- **The same instance's end, by date.** Of two bodies of one instance,
  an end (`fenced` or `released`) is newer than a `live` body dated the
  same or earlier, and older than one dated later. Before, it was newer
  whatever the dates. An end is dated at or after the last `live` body it
  replaced. `fence` copies that body's `written_at`. `release` keeps the
  date of the last write it acknowledged or adopted. After a settle that
  adopted a write of its own no newer than the one held, it keeps the
  held date, which is not earlier than the body stored. So under the rule
  of 2026-11-29 (an instance never writes `live` after its end), a true
  end is never older than a `live` body of its instance read before it,
  and nothing changes for a reader. A `live` body dated after the end was
  written after it, by an instance that broke that rule: a node of 0.10.0
  or before, or an unanswered create landing after a fenced lease was
  deleted out of band (the limit of 2026-11-29). A reader that has read
  that later body holds it. A stale read of the earlier end is then
  behind and goes through the unpin window like any body. Before, the end
  was judged at once and freed the running process's records. A reader
  that never read a body of the instance after its end still judges the
  end: the class "a first read that is stale" (amendment of 2026-11-24).
  The costs are below.
- **A monotonic run.** The run of behind reads (its first and last read)
  is timed on a monotonic clock of the newest-reads table
  (`NewestReads::monotonic_ms`: an `Instant` taken when the table is
  made). `Owners` passes it to `behind_at()`, as the start check waits on
  the monotonic clock. Before, it ran on the reader's wall clock: a step
  back started the run again, and jumps ahead between judgements a moment
  apart could run the whole window. The wall clock now only judges whether
  a body is current, as above. The gone mark (`gone_since_ms`) stays on
  the wall clock: nothing is dropped by it any more.
- **No fresh instance in place.** The start loop goes back to the start
  check only after a first write whose condition failed on its first try
  (the amendment of 2026-11-29). A failed condition after a try with no
  answer stops the start. So no write of the instance can have landed,
  and no end of it can exist, with one exception. The bucket client
  (`object_store`) retries a conditional write that got a 5xx answer (not
  one that timed out: it is not marked idempotent), and the first send
  may have been applied. The retry then fails its condition with an
  answer. If the object was fenced since, the write's re-read shows that,
  the start goes back to the check, and the check's first read stops the
  start (the backstop). A new instance there would buy nothing. Taking one
  in place would also have to change, at once, the membership payload,
  the transport and every `Owners` of the process. If `NodeLease` wrote a
  new instance while they kept the old one, peers would read `live`
  naming another instance and free this node's records at once. The
  amendment of 2026-11-29 did not choose it for that reason, and neither
  does this one. The next process is the fresh instance, as before.

### What it does not close

- **Before the successor is read writing again.** A predecessor's body
  dated after its successor's (a clock that ran ahead, then was
  corrected) still replaces the successor by date and is judged ("Re-pinned
  by date" in the amendment before), as in 0.10.0. That holds until a
  newer current body of the successor is read, a few seconds at most for a
  reader whose heartbeat rounds read that node, or for good for a reader
  that never sees one. A reader whose first body of the node is the
  successor's never held the predecessor at all, so nothing marks it.
- **A confirmation from a lagging replica.** Take a predecessor whose
  clock ran ahead, never held by the reader. A replica serves one of its
  old bodies dated after the running instance's, and then a later `live`
  body of it, dated strictly after the first and current on the reader's
  clock. Both bodies must come before the running instance's dates pass
  them. A fence or a release of the predecessor after its `live` body
  does not do it. The
  running instance is then superseded wrongly and stays behind for the
  life of the reader, and stale reads of the predecessor are judged
  against its records. It needs a clock beyond the skew allowed, and a
  replica lagging by about that clock's lead, within about twice the skew.
- **A displaced body dated ahead, near its date.** Within twice the skew
  of the date of a displaced instance's stale body, that body is no longer
  held back. While the holder's own dates are still before it, it takes
  the entry back and is judged, as in 0.10.0.
- **A displaced instance running on a clock ahead.** A displaced instance
  that really runs on a clock more than twice the skew ahead of the
  reader writes only bodies dated beyond the reader's clock plus twice the
  skew. They are behind and do not touch the run, so it never comes back
  through the window, and its records stay unfreed on that reader by its
  current bodies. Liveness only, and outside the skew allowed.
- **After a clock step back, the same instance's end.** An instance whose
  clock stepped back writes `live` bodies dated before ones it wrote
  earlier, and its end keeps such a date. A reader that holds an earlier
  body dated later holds that end as behind. It frees on that reader only
  through a continuous run of judging reads, each within ttl of the one
  before, spanning the unpin window. A reader whose asks of those records
  come more than ttl apart never frees them, until it reads a later body
  of that node or restarts. This is not liveness only. If the step back
  was longer than ttl plus grace, the successor's start check can end
  before the reader's clock reaches the instance's last body dated before
  the step. The successor's bodies are then dated before that body. A
  stale read of it is not older, so it is judged and frees the successor's
  records, as in 0.10.0.
- Kept from the amendment before:
  - **A store serving one stale body continuously** for ttl plus grace,
    with no current read meanwhile, still unpins it unless it is
    superseded. That covers the same instance's older bodies, its end
    dated before the body held, a pending body, and a predecessor the
    reader never held.
  - **Behind reads straddling a restart** within the density.
  - **After a reader restarts**, its table is empty.
  - **The deleted-fence limit** of the amendment of 2026-11-28.
  - **Sparse judging reads.**
  - **A first read that is stale.**

### Tests

- `node_lease::tests`:
  - `a_superseded_read_never_runs_the_window`: i1 superseded, read behind
    at 30, 35 and 40 s, then i2's earlier `fenced` body at 45 s, which is
    behind and not unpinned.
  - `a_replaced_instance_is_superseded_once_its_successor_writes_again`:
    i1's body dated after i2's replaces i2 by date until i2 is read
    writing again, and is behind after that.
  - `a_stale_body_dated_ahead_never_buries_the_running_instance`: one
    stale body of a never-held instance dated 30 s ahead, or a created
    fence dated ahead, replaces the running instance, which takes the
    entry back once its dates pass it.
  - `a_displaced_instance_takes_the_entry_back_at_its_first_current_read`:
    after an unpin to a never-held predecessor's body, with stale reads of
    that body between current ones.
  - `a_fence_of_the_holder_never_confirms_it`: a replica replays a
    crashed predecessor's `live` body dated after the running instance's,
    then its `fenced` body with the same date; the running instance is not
    superseded and takes the entry back once its dates pass them.
  - `a_displaced_body_dated_ahead_is_held_back`: k on a clock 50 s ahead,
    unpinned away from; its stale body stays behind, and is superseded once
    the holder writes past its date.
  - `a_superseded_body_dated_later_stays_behind`,
    `a_superseded_instance_is_never_unpinned`,
    `a_created_fence_replaced_is_never_unpinned` (with
    `FencesNotSuperseded`, the rule before, it is unpinned) and
    `an_earlier_created_fence_than_one_replaced_is_superseded`, each once
    the successor was read writing again.
  - `an_end_before_a_later_live_body_of_its_instance_is_behind` and
    `which_body_of_a_lease_is_older`: the same instance's end against
    `live` bodies dated before, at and after it.
  - `a_fence_after_a_clock_step_back_frees_after_ttl_and_grace`: the cost
    above. The fence dated before the body held is behind for one window
    of dense behind reads, then judged.
  - `a_wall_clock_jump_never_opens_the_unpin_window`: the reader's wall
    clock jumps 9 s ahead twice between judgements 100 ms apart on the
    monotonic clock. A predecessor's stale `released` body stays behind.
  - Each of these failed before its fix.
- `sim/tests/madsim_node_lease.rs`:
  - **Sticky stale reads.** A replica keeps serving a process one old
    body to every read of the process, its heartbeat rounds included, for
    600 ms to 3 s. That is up to twice the unpin window, and nothing
    confirms the newest held meanwhile. The body is one the table holds
    as superseded: a predecessor instance or a created fence that a body
    of another instance replaced, that instance then served again with a
    later `live` body, dated as a current one. All of these are served to
    the record clients, whose answers the table judges. Other stuck
    bodies are left out of the model: they still unpin, a limit above.
  - In the sticky runs the operator never deletes a fence it created
    before that fence's date plus twice the skew. Such a delete is the
    deleted-fence limit of the amendment of 2026-11-28: out of supported
    operation, still open, and in 0.10.0 too. The plain hot operator's
    gate keeps it, with seed 62397 run first. Over the sticky runs, twice as
    long, the 20,000-seed nightly found it on seed 14951 of
    `StaleStickyHotOperator`, with no sticky body involved:
    - A reader held a created fence dated ahead.
    - The operator deleted it before its date.
    - The node started over the absence with a body dated less than
      twice the skew after the fence, which is older than the fence by the
      order of 2026-11-24.
    - An ordinary stale read of the deleted fence, the body held, was
      judged and freed the new process's record.
  - `sticky_stale_reads_never_free_a_held_record`: `StaleSticky` and
    `StaleStickyHotOperator` hold over 60 s runs on the default seeds, on
    the first 2,000, and on seeds 14,000 to 16,000.
  - `a_superseded_instance_unpinned_is_caught`:
    `StaleStickyUnpinsSuperseded` (the `StaleUnpinsSuperseded` the
    amendment before dropped) is caught on seed 60 (60 s runs), where the
    correct rules hold.
  - `a_created_fence_not_superseded_is_caught`:
    `StaleStickyFencesNotSuperseded`, under the hot operator, is caught on
    seed 92 (120 s runs, 2,000-seed search), where the correct rules
    hold.
  - `a_body_dated_ahead_is_unpinned_and_taken_over_within_a_bound`: a
    liveness case for the unpin path. A node holding the actor on a clock
    4 s ahead crashes and starts again at once, on a clock that is right.
    The other node asks every 100 to 300 ms and holds the actor within
    2.5 s of the successor's first body: the window, two waits between
    asks and the requests of one ask. It never takes over before that
    body. The worst over 2,000 seeds is 2.1 s.
  - The seeds searched were 2,000 at most. The known seeds of the other
    variants are unchanged.

## Amendment of 2026-11-30 (4): the reader narrowed, a suspend, an operator's clock behind

Three follow-ups to the created fence dated ahead (#344), after 0.10.1.
None changes a format in the bucket, so none is gated: each holds for
the process that runs it, and processes of 0.10.1 and before keep the
rules above. The reader's rule is built on the rules of 0.10.1 (amendment
of 2026-11-30 (3)), which it keeps: "With the rules of 0.10.1" below says
how the two compose.

### The reader narrowed

`NewestReads` keeps the newest body of each node's lease. Once older
bodies had been read through a continuous run spanning the unpin window
(ttl plus grace) with no read confirming it, it replaced it by whichever
body the read at that moment returned. That body may be the stalest one
a replica serves: the deleted-fence limit of the amendment of
2026-11-28 is that read.

The table now also keeps, for each node, the newest body older than the
one held that any of the process's reads returned since the held one was
last confirmed: a judging read that refused it, a heartbeat round or a
listing. When the window has run, the held body is replaced by that
one, not by the body just read, and the body just read is judged against
it: if refused, it is behind, and a run of its own starts at that read,
with that body the only one kept. A read returning a body not refused
against the one held confirms it and forgets the older one kept. A run
that starts again (a behind read more than ttl after the one before, or
a read finding the lease absent) keeps it.

The issue asked for the newest body *refused* during the window. That
alone did not close seed 62397 under the rules of 0.10.0: there the
reader's judging reads of the node returned only the stale created
fence, twice, 2 s apart (the simulation's window is 1.5 s), while its
heartbeat rounds read the node's new live bodies, which are older than
the fence held and so were kept by no judging read. Counting every read,
the node's live body replaces the fence held, and it frees no record
that names its instance. Since 0.10.1 the continuous run alone holds
that seed: the gap between those two reads is longer than ttl, so no
unpin happens on it at all. The simulation therefore shows the rule with
the window counted across gaps on both sides (Tests, below). No seed is
known where the rule alone matters with the continuous run; none was
searched for this amendment.

**A stale fence dated close to the live body.** `older_than` ranks a named
body below a created fence unless it is dated twice the skew after it, so
that a predecessor's bodies stay older than the fence that ended them. A
created fence deleted before its date breaks that premise: the node's
next process starts over the absence, and its live bodies may be dated
within that window after an earlier created fence of the same node. Kept
by `older_than` alone, such a stale fence would displace the live body
as the one to unpin onto, or, read after the unpin, be judged against it,
and free the record that process holds (two delete-and-fence cycles on
one node, then a window with no current read of it). So the table also
uses a strict order (`refused_against`):

- To choose the body to unpin onto, a created fence and a named body
  dated after it are each refused against the other; the named body is
  kept.
- Once an unpin chose the body held, and while the bodies held since are
  named (the node's live process keeps writing newer ones), a created
  fence dated before the named body held is refused, whatever
  `older_than` says. A newer created fence held by the order of bodies
  ends this.
- A body held from current reads alone keeps `older_than`, so a fence
  that an older command dated within the window before a body is judged
  at once, as before. The strict order only refuses more; where the fence
  is in fact the newer, the cost is one more unpin window, that is, one
  more continuous run of behind reads with no read returning the held body
  (or one not refused against it).
- A created fence dated after the named body held is newer by the order of
  bodies, so it becomes the held body and ends the strict order, even when
  it is a stale read of a fence deleted since. The strict order covers only
  fences dated before the named body held.

Why it is safe at the unpin, as an argument: what is judged is still only
the body a read just returned, never the body kept. At the unpin, the rule
before judged the body read whatever it was; the rule now judges it only
when it is not refused against the body kept, the newest older body (in
the strict order) the process was served since its newest held. So at
that read it judges a subset of what the rule before judged, and the body
it then holds is never older than the one the rule before would have
held. That is one step, not an induction: after the unpin the two rules
hold different bodies and record different things as replaced, displaced
and superseded, so nothing here says that every later judgement is a
subset of the rule before's. The decisions in "With the rules of 0.10.1"
below are what keeps the later steps in line with 0.10.1's records. The
step needs the order to be consistent. Before 0.10.1 it was not
quite: of two bodies of one instance, an ended body was newer than any
live one whatever their dates. Since the amendment of 2026-11-30 (3) the
same instance is ordered by date, ties by state, so that exception is
gone, and no cycle among three bodies is known; transitivity is not
proved here. What is left outside a plain order is deliberate: the strict pair
above (each refused against the other, the named body kept), and the
superseded and displaced bodies of 0.10.1, which are behind before any
order is applied. Its cost is liveness only: a body read after the unpin
that is refused against the one kept waits another window.

### With the rules of 0.10.1

Where the two rules meet, the choices below. Each keeps what 0.10.1
refuses, except where it says it falls back to the body read, which is
what 0.10.1 does at every unpin:

- **What confirms.** For this rule, the held body is confirmed by any read
  not refused against it: the read that also ends the run of behind reads,
  and it forgets the body kept. This is not 0.10.1's confirmation of a
  succession (a later current `live` body of the instance held, which
  makes what it replaced superseded). Such a read is also not refused, so
  it forgets the body kept too. Forgetting is safe: a confirmation ends
  the run, so the next unpin needs a whole new continuous run, through
  which the body kept is collected again. A replica serving the held body
  itself stale does the same, and is the limit below.
- **Superseded bodies are never kept.** A body naming an instance the
  entry saw succeeded, or a created fence dated at or before one it saw
  superseded, is behind before the order is applied, by every read, and is
  never kept to unpin onto. So is a body of a displaced instance dated
  beyond the reader's clock plus twice the skew. Both are checked again at
  the unpin: an instance becomes superseded only at a read that confirms
  the held body, which forgets the body kept, so the first check is a
  guard; the second depends on the reader's wall clock, which has moved
  since the body was kept. A body kept that fails either is dropped, and
  the unpin goes onto the body just read, which passed both, as in 0.10.1.
  The body just read is then judged against the body unpinned onto. If it
  is refused and is now a body of what this unpin displaced, dated beyond
  the reader's clock plus twice the skew, it is behind, it is not kept and
  it starts no run, as 0.10.1 holds such a body back; otherwise it starts
  a run of its own and is kept, if it may be (next item).
- **Bodies dated ahead are never kept.** A body of a named instance dated
  beyond the reader's clock plus twice the skew (a clock that ran ahead)
  is never kept to unpin onto, nor unpinned onto at the unpin on the clock
  of then: the unpin goes onto the body read instead, as in 0.10.1, which
  displaces the instance held. Kept, such a body of the instance held
  would be unpinned onto with nothing displaced, and the instance's later
  stale bodies, dated further ahead, would take the entry back at once.
  Created fences are dated ahead on purpose and are not affected.
- **Pending and displaced bodies.** A body replaced and not yet
  superseded is ordered by date like any body, so it can be kept and
  unpinned onto, as 0.10.1 unpins onto it when read. The unpin records
  what it displaced as 0.10.1 does, whichever body it goes onto. The body
  read at the unpin, if of another instance than the body unpinned onto
  (or a created fence, the body unpinned onto being named), is recorded as
  pending too, as if it had been held and then replaced: 0.10.1 would have
  held it, and the instance unpinned onto, once read writing again after
  it, supersedes it. Without this, that instance's later end, dated after
  the body unpinned onto, could become the held body by date and free its
  records.
- **The strict order and superseded fences.** 0.10.1 makes a created fence
  superseded once the instance that replaced it is read writing again,
  dated after the fence. The strict order refuses, after an unpin, any
  created fence dated before the named body held, superseded or not. The
  two overlap; neither lets through what the other refuses. A superseded
  fence never becomes the held body, so it never ends the strict order.
- **The run.** The run of behind reads is 0.10.1's: continuous (no behind
  read more than ttl after the one before) and timed on the table's
  monotonic clock. A reader's wall clock stepping back neither starts it
  again nor touches the body kept.
- **The broken variants.** `ReadFault::UnpinOntoRead` keeps the unpin onto
  the body read and no strict order, and counts the window across gaps, as
  `AbsentKeepsWindow` does since the amendment of 2026-11-30 (2): with the
  continuous run, no unpin happens on its known seed. Its pair,
  `ReadFault::RunAcrossGap`, counts the window across gaps with every
  other rule kept, so the unpin rule is what the pair tests.
  `ReadFault::UnpinOntoReadInRun` is the rule of 0.10.1 exactly (the unpin
  onto the body read, no strict order, the continuous run kept), for a
  directed test.

What it narrows, not closes:

- The rule covers a stale created fence read at the unpin that is
  already past its date plus ttl plus grace (one that would free at once):
  the node's live body read meanwhile is unpinned onto instead. It does
  not cover a stale created fence still before that, dated ahead. Take an
  earlier fence F0 of the node, deleted before its date and dated 40 s
  ahead: a stale read of it, even by a heartbeat round, outranks the
  node's current bodies (they are dated less than twice the skew after
  it), so it is kept and unpinned onto, or held by the order of bodies.
  Once F0's date plus ttl plus grace has passed, one stale read of F0 is
  judged and frees the node's records, unless a current body of the node
  dated at or after F0's date plus twice the skew was read before then
  (about 13 s at the defaults). No further run is needed once F0 is held.
  0.10.1 has the same exposure.
- A reader that reads nothing of the node but stale bodies for a whole
  continuous run: after the fence it holds was deleted (no heartbeat
  round, listing or judging read returning a current body), the stale
  body is judged at the first unpin; and after an unpin, a stale body
  refused then is the only one kept, so if no read returns a current body
  for a second whole run, it is judged at the next one. The live process's
  own bodies, read by any read, confirm the body held and stop both.
- A replica serving the held body itself (a stale read equal to it)
  confirms it and forgets the body kept, a limit kept; the next unpin needs a new
  continuous run, and the limit above applies to it.
- A current created fence dated before the named body held (a 0.9 CLI,
  or an operator's clock behind by more than the skew), read at the unpin
  and refused by the strict order, is recorded as pending like any body
  read there. A stale but still current live body of the node read after
  it then supersedes it, and that reader holds the fence behind for the
  rest of its life: the node's records are not freed by that reader. A
  liveness limit only; in 0.10.1 such a fence was never superseded.
- Nodes of 0.10.1 and before keep the limit as described in the
  amendment of 2026-11-28, narrowed by the continuous run.

### A suspend

`cluster fence` and `app delete` gave a create up with a monotonic sleep
of its bound (`tokio::time::sleep`). That clock does not advance while
the machine is suspended, so a process resumed past the fence's date
could still have its create in flight, and the client could send a retry
then, landing after that date. The timer (`give_up_after`) now sleeps in
steps of at most `GIVE_UP_STEP_MS` (100 ms) and reads the wall clock,
read before the clock that dates the fence, after each: it ends at the
bound by whichever clock passes it first. A wall clock stepped back
leaves the monotonic bound, counted as the sum of its steps, so it may
end later than a single sleep would by each step's timer overshoot (a
millisecond or so per step at most, on a loaded machine more).

What it narrows, not closes: after a resume, the client's own retry timer
and this one race, so a retry may still be sent up to one step (100 ms)
past the bound on the wall clock. The date ahead assumes a create lands
within `UNRESOLVED_WAIT_MS` (30 s) of the bound, so such a retry must
land within 29.9 s of being sent. A request already on its way before
the suspend is recalled by no timer, as before.

### An operator's clock behind

A created fence is dated by the operator's clock plus the date ahead. An
operator clock behind the bucket's by X dates it X less ahead of its
landing: a create landing late is protected X less. `cluster fence`
moves a fence it created to the bucket's time when that is later
(`raise_created_fence`), which happens only once X passes the date ahead
less a second and the skew (38 s at the defaults); below that the date
stays.

`cluster fence` already read the fence's last-modified time after a
confirmed create, and already warned when that time was more than the
skew after the clock read that dated the fence; the threshold is
unchanged (`operator_clock_behind_ms` now computes it). What changed is
the warning. The figure it gives, that time plus its second of
resolution less the clock read, is an upper bound: it also counts the time the create took
to land, so a slow create warns too, and the warning says "up to X s
behind, or the create took that long". It says, from the result of the
raise, whether the fence was moved to the bucket's time, already had a
later date, or may be dated up to X s less ahead than intended; if the
raise fails, the command fails with the warning in its error.

Not detected, and documented only:

- A create given up on (the command fails, asking to run it again): it
  reads nothing back, and a create landing later is never checked. The
  run that finds it (`NotLive`) moves it up as before, but warns about the
  clock only for a fence it created itself.
- `app delete` (and the restore that fences an app's nodes with it): it
  reads no time back from the bucket. It creates a fence only when a
  node's lease, listed live, is deleted before the fence is sent.

### Tests

- `node_lease::tests`:
  - `an_unpin_goes_onto_the_newest_older_body_read`: a created fence
    held, the node's live body read by a heartbeat round before any
    judging read, then stale reads of an older created fence; after the
    window the live body replaces the fence and the stale fence stays
    behind, freeing nothing. With `ReadFault::UnpinOntoRead` the stale
    fence replaces it and frees the record.
  - `a_stale_fence_dated_just_before_a_live_body_is_refused_against_it`:
    the same with the stale fence dated 98 s, the live body 99.5 s (so
    `older_than` ranks the fence above it), in both orders of arrival:
    the live body is kept, the stale fence is refused against it at the
    unpin and on every read while current reads of the node come, and
    judged only after a second whole run of stale reads alone (the limit
    kept); with the rule before, it frees at the first unpin.
  - `a_superseded_body_is_never_kept_to_unpin_onto`: i1, superseded, read
    mid-window with an end dated after i2's older bodies; the unpin goes
    onto i2's newest older body read, and i1's end stays behind.
  - `the_body_read_at_an_unpin_is_recorded_as_replaced`: a created fence
    held, p's body read by a heartbeat round, q's older bodies judged
    through the window; the unpin goes onto p, p is read writing again,
    and q's end dated after p's body stays behind and frees nothing.
  - `a_body_dated_ahead_is_never_unpinned_onto`: x held on a clock far
    ahead, a stale earlier body of x read by a heartbeat round; the unpin
    goes onto y's body read and displaces x, so x's newest body read stale
    stays behind.
  - `a_displaced_body_read_at_the_unpin_starts_no_run`: the reader's clock
    reads earlier than when it kept a created fence; the unpin goes onto
    that fence and displaces k, and k's body read then, dated ahead of the
    clock, is behind and starts no run.
  - `the_unpin_rule_over_the_rule_of_0_10_1`: a created fence held, the
    node's current bodies judged behind, a stale earlier fence read when
    the window opens. With `ReadFault::UnpinOntoReadInRun` (0.10.1) the
    stale fence is unpinned onto and frees the record; with the rule the
    node's newest body read is, and the stale fence stays behind.
  - `a_body_dated_ahead_holds_the_newest_for_a_window_only`: after the
    time passed to the table goes back, the newest older body read before
    is kept and unpinned onto.
  - `a_create_is_given_up_by_the_wall_clock_after_a_suspend` and
    `an_operator_clock_behind_is_detected_past_the_skew`.
- `cluster_cmd::fence_tests::a_clock_behind_the_bucket_is_reported` (the
  CLI): in step, nothing; 20 s behind, reported and left; an hour
  behind, reported and moved to the bucket's time.
- `sim/tests/madsim_node_lease.rs`:
  `a_fence_deleted_before_its_date_unpins_onto_the_newest_older_body`
  asserts the mechanism on seed 62397, with the window counted across
  gaps on both sides. With `StaleUnpinOntoRead` the run gives two owners,
  and a created fence held for one of the owners' nodes is replaced by an
  older created fence. With `StaleRunAcrossGap` (the rule, the same
  window) the run holds, and the same fence of the same node is replaced
  by a named body, never by an older created fence. With the correct
  rules the run holds and that fence is never unpinned (the continuous
  run keeps it held). Should 62397 stop showing the mechanism, the test
  takes the first seed below `WASMKEEP_SIM_SEEDS` that does. The seed
  keeps running first in
  `stale_lease_reads_with_a_hot_operator_never_free_a_held_record`.
- The peers' reads: `StalePeersHotOperator` (amendment of 2026-11-29)
  serves the heartbeat rounds, fence watch and start check stale too, and
  holds with these rules on its gate seeds. Nothing in the simulation
  calls `NewestReads::listed`.
- Before the rules of 0.10.1 were merged in, the hot operator over the
  first 130,000 seeds (the known seeds first) held with this rule: no
  two owners, no generation for two holds. That search was not run again
  on the merged rules.

## Amendment of 2026-12-07: a clean stop during the start

Section 4 describes a clean stop of a running node: a renewal in flight
finishes, then `released` is written. A stop can also reach the lease
task while the node is still starting (`serve` stopped during its start
check), before or during the node lease's first `live` write. Until
this amendment the task dropped the whole start on a stop, the first
write included, so a write that had landed, its answer still due, stayed
live and nothing released it.

### The rule

- A stop during the checks before the first write (the bucket check, the
  floors, the version guard, the identity check) ends the start, and
  nothing is written.
- A first write already sent is not cut: it finishes or times out, as a
  renewal in flight does. If it is acknowledged, or a later try adopts
  it, the node lease is released as in section 4. A first write
  acknowledged under a stop publishes no validity: nothing may act on a
  lease that is about to be released.
- After a stop, a first-write try that got no answer is followed by
  exactly one more, at once (no wait), to learn whether it landed (a
  conflict whose re-read shows this instance's own `live` object adopts
  it). Then no more `live` writes: if that try gets no answer either,
  the start ends and the lease, if it landed, is left to a fence.
- A stop asked before the first try is sent sends nothing.

### The stop's limit

The limit covers what is in flight, then the release (one attempt
timeout and 1 s more): in flight is a renewal (one attempt timeout,
`lease_attempt`) or, during the start, the first write and its one more
try (two renewal attempts, `2 * attempt_ms`). It is the larger of the
two plus the release: at the defaults 4 s + 2.67 s + 1 s, about 7.7 s
(6.3 s before). The larger bound also covers a running node's last
renewal that fits before its lease runs out, which `attempt_for` allows
to take up to about 4 s and which the old limit did not.

### What it leaves

Two narrow cases leave a live lease that peers free only by fencing it
(ttl plus grace after its write), as after a crash:

- A first try fails at once (nothing landed), the stop arrives in the
  wait, and the one more try lands but gets no answer: a live lease of a
  node that never served, where the old code sent nothing after the
  stop.
- Both tries get no answer: the lease that may have landed is dated up
  to one attempt later than the first try, so peers free the id that
  much later.

A start over its own id's `released` lease waits until that lease's
`written_at` plus ttl plus grace; a try that lands after the stop dates
it now, which costs the next start the same wait a landed-and-dropped
write cost before.

### Tests

In `cluster::tests`: `a_stop_while_the_first_lease_write_answers_releases_it`,
`a_stop_after_the_first_lease_write_timed_out_releases_it`,
`a_stop_after_a_failed_first_try_creates_and_releases_the_lease`,
`a_stop_while_the_first_lease_write_gets_no_answer_makes_one_more_try`,
`a_stop_waits_for_two_slow_first_tries_and_a_slow_release`,
`the_stop_limit_covers_two_first_tries_and_the_release`,
`a_stop_before_the_first_try_sends_nothing`, and
`a_stop_during_the_start_check_writes_no_lease`.

## Amendment of 2026-12-12: the records the lease remover reads

[ADR 0054](0054-ownership-records-that-are-removed.md), sections 4 and 8:
the remover's sweep reads the records in pages with a cursor (built in
`0.15`), and from `0.15` the records of ended actors are removed, so it
reads what exists, not every actor ever created. A removal's mark
(`wasmkeep-owner-removed 1`) under `owners/` names nobody, as a
migration tombstone does.

## Amendment of 2026-12-15: a stopped runtime judges no successor

A node stopped cleanly and started again on its data directory logged
"another process runs with this node id" about 100 ms after the new
process started, while the new process went on serving (issue #642). The
line came from the stopped runtime. Its lease task had written
`released` and ended, but its other tasks (the heartbeat reads, the
listing) live as long as something still holds its cluster, which a task
outliving its server can do for a moment. Their next read found the
successor's first `live` write under its id, naming another instance that
no transport of the stopped runtime knew (the successor ran in another
process), and the running
check judged it a twin. Nothing was lost (the stopped runtime holds and
writes nothing; the verdict only invalidated a lease already released),
but the log named a twin that did not exist, and the same check, run by a
runtime that no longer writes, could only ever be wrong.

### The rule

Once a runtime's node lease task has ended, whatever the way out, its
running twin check judges nothing. Until then it runs as before,
including during a clean stop's release, so a twin that appears while a
node stops is still caught, by the listing or by the condition of the
`released` write.

### Why this hides no twin

- A runtime whose lease task ended holds no lease: the task marks the
  lease invalid on every way out before it says it ended, so it starts no
  hold and renews no node lease. A write already under way (a release
  holding its `Hold`) can still land after that, but it is conditional on
  the record version it read, so it cannot overwrite a successor's
  record. A twin's harm is two writers acting on one id with valid
  leases; a runtime with none is not one of them.
- The process that is still running under the id keeps its own check,
  which judges every other instance's body as before.

### Tests

In `cluster::tests`: `a_stopped_runtime_does_not_judge_its_successor_a_twin`
(a runtime stopped cleanly, its cluster kept alive, reads the successor's
first write under its id: not a twin, and the successor stays unique;
before, the stopped runtime took it for a twin).

## Amendment of 2026-12-18: peer bodies read once per process

A process that serves several apps (ADR 0038) runs one runtime per app,
each with its own node id. Each runtime read every node's heartbeat once
a period, its own app's nodes and the others' alike, so the reads of a
round grew with the square of the apps: with two apps on three
processes, 4 GET/s of `nodes/*` per process instead of 1, and about 9
with three apps. The newest-reads rule was already stated per process
(the newest body "this process has already read"), and the heartbeats
as last read were already the process's table: only the reading was
done once per runtime.

### The rule

- **One reader per process.** A task of the process's transport, held
  by no runtime, reads each node that may still write (the nodes as last
  read, less those `released` or `fenced`) and each runtime's own object
  once a round, all at once, each within one read attempt, as a
  runtime's round did. The round's period is the shortest of its
  runtimes' heartbeat periods, so no runtime is read for less often than
  when it read alone; a runtime with a shorter period that joins between
  two rounds brings the next one forward to its period.
- **A runtime joins after its first round.** Its start check and its
  first round (a listing, or one read by key of each node the process
  already holds) are its own, as before. From its second period on, it
  reads no node itself in a round.
- **Every read of the process is applied to every runtime as it lands**,
  under the lock of the table of heartbeats as last read: a round's
  reads, an early read, a read for a node that called first, a listing,
  whichever runtime or task issued it. Each runtime applies the same
  bodies, with the same reads marked as just read, to its own view, its
  own trust, its own fence watch and its own failover wait. So each
  verdict is still a runtime's own. Each apply hands the runtimes joined
  when it began the whole table as the process holds it under the lock,
  and a read issued before one already applied changes nothing: **at
  each apply, no runtime is given a body older than the newest the
  process has**. A runtime that joins while a read is being applied
  misses that apply and gets the whole table at the next one, at most a
  round later; until then it judges on its own first round, as it did
  alone.
- **A runtime that stops leaves the reads**, and they go on for the
  others: a runtime is dropped from them when its cluster is gone, when
  it left the process, or when another process was found running as its
  node. With no runtime joined, the reader waits for one; it ends with
  the process's transport.
- **A runtime reads alone when the rounds are quiet.** Should the
  reader's task end otherwise (a panic while applying a read to some
  runtime) or be stuck, no round is issued or lands any more. Each
  runtime checks at each of its periods: when no round was issued or
  landed for more than its period and a quarter, it reads every node
  itself that period, as it did before this amendment, and logs it once.
  Its view, its failovers and its twin check are then at most a period
  and a quarter later than when it read alone, never the listing's
  interval (ADR 0038, section 3: a fault in one app's runtime costs that
  app at most).
- **Early reads once per heartbeat for the process.** A runtime whose
  trust in a peer would end before the process's next round could land
  reads it early, as before (amendment of 2026-11-20), planned against
  the process's next round each time a round lands, as a runtime planned
  them after its own round. A peer whose early read by another runtime
  of the process for the same heartbeat landed is not read again: that
  read was applied to every runtime as it landed. While that read is
  under way, the other runtimes wait for it to end; if it failed or
  timed out, it counts as no read, and the next runtime due reads the
  peer itself. A read's slowest answer plans the lead of the early reads
  of the runtime that made it; a round's, every runtime's.
- **Listings.** Each runtime keeps its listing task and its schedule
  (discovery, and the listings asked by a hello or an unknown pin), as
  before; each listing is applied to every runtime. Sharing the
  schedule is left to a change of its own, measured on a bucket with
  latency.

### What does not change

- **Ages.** A body is applied to every runtime when it lands, as a
  runtime's own read was: the trust horizon, the fence watch's window,
  the failover wait and ADR 0046's standing of a witness's node (the
  words its node announces, and the 120 s a witness may stay away or
  silent before another is named) are judged from bodies of the same age
  as before. The fence watch and the failover times in the cluster tests
  are unchanged.
- **Formats and protocol.** Nothing new is written, read or announced.
  A process with one app reads the same nodes at the same period, with
  one more round as it starts: its first round is its own, and the
  process's first round follows when it joins.
- **Metrics.** `wasmkeep_listing_seconds` times each round of the
  process (and each runtime's own first round, and the rounds of a
  runtime reading alone). `wasmkeep_heartbeat_age_milliseconds` is
  observed once per read applied in the process, for the peers' bodies
  just read, leaving out every node id the process runs; before, each
  runtime observed every body it read, its siblings' included.
- **What reads judge ownership.** The reads an acquisition makes of a
  record holder's lease are the acquisition's own, unchanged.

### Measured

`nodes/*` reads per process with two apps on three processes go from
apps² × nodes a round to apps × nodes: 4.0 to 2.0 GET/s with 3 s
periods, by the model of [the requests at rest](../benchmarks.md#bucket-requests-at-rest).
The unit test below counts 96 reads of `nodes/` in 20 rounds of two
runtimes of one process with four nodes (80 for the rounds, 16 for each
runtime's scheduled listing), against 176 before. The simulation counts 3.2 reads a round
for process P's four nodes, against 7.9 when its runtimes read apart.
The fence and failover tests of the cluster suite (`node_leases`,
`failover`, `failover_wait`) pass with their timing bounds unchanged.

### Tests

- In `cluster::tests`:
  `the_runtimes_of_a_process_share_one_read_of_each_heartbeat` (two
  runtimes of one process read each of four nodes once a round between
  them; the runtime whose cluster made the transport stops, and the
  other's trust is still renewed each round);
  `a_read_of_one_runtime_reaches_the_others_and_an_older_one_none` (a
  read applied by one runtime renews the other's trust, and a read issued
  before it, landing later through either runtime, moves neither back);
  `a_trust_ending_between_two_rounds_is_read_early_in_time` (a trust
  that ends half a period after a round is renewed by an early read
  before it ends).
  `a_process_whose_rounds_ended_still_reads_each_node_every_period` (the
  reader's task aborted, the listings held up: a node is still read about
  once a period); `a_shorter_period_joining_between_two_rounds_is_read_at_once`;
  `each_round_of_the_process_is_timed`;
  `the_heartbeat_age_leaves_out_every_node_id_of_the_process`.
- In `membership`: `one_round_reads_each_node_once_for_every_runtime`,
  `a_node_is_read_early_once_a_heartbeat_for_the_process`,
  `an_early_read_that_failed_is_read_by_another_runtime`,
  `a_runtime_reads_itself_once_the_rounds_are_quiet_past_its_period`,
  `the_broken_reader_ends_with_its_first_runtime`.
- `sim/tests/madsim_shared_process.rs` runs both processes on one reader
  each (`ProcessReads` in `sim/src/node.rs`, on the same
  `SharedReads` as the server): never two owners, each app's records
  only its own node ids, and no running runtime more than 600 ms (a
  period and most of an attempt) without a round of peer reads, when a
  process dies, when one runtime stops and starts again, and when the
  runtime that joined first stops for good. When process P's reader is
  aborted, each of its runtimes reads alone, none goes without peer reads
  longer than that bound plus a period and a quarter, and both keep their
  actors. One more test counts process P's reads of `nodes/`
  against its runtimes reading apart. Two broken variants are caught:
  reads that end with the first runtime that joined
  (`ReaderFault::EndsWithFirst`), and runtimes that never read alone once
  the reader ended (`ReaderFault::NoFallback`).
- What the simulation does not exercise: `ProcessReads` shares the rule
  (`SharedReads`) with the server, not the server's task of the rounds;
  it reads one node after another, hands each read to the runtimes in
  order, under no shared lock, and has no early reads. The fan-out under
  the lock, reads landing out of order and the early reads are covered
  by the server's unit tests above.

## Amendment of 2026-12-24: an acquisition waits for this node's own release

A hold is dropped when a write of its actor is cut or fails, or its lease
lapsed: its release goes to the bucket in the background, and the actor's
next event acquires at once. That acquisition could read the record just
before the release landed. Its own conditional write then conflicted, the
record read back named nobody, and nothing there says that the write is
settled: an unresolved acquire, answered `503` with `Retry-After: 1`. Safe,
as nothing ran, and common: with a bucket that answers in 30 ms, 30 of 100
requests sent right after a cut write got it; in 90 ms, 41 of 100.

The release of a dropped hold now takes the actor's lock, which an
acquisition holds from its read to the end of its write, before the hold
leaves the live set. So the next acquisition here waits for that release,
and reads the record after it. None of the 100 is refused, at either delay.

- The lock is held for at most one try of a release (a lease attempt, at
  most 1 s). A release with no answer by then goes on without it, and the
  acquisition goes on as before.
- A lock another has (the resolver of an unresolved acquire, a second
  write of the record, ADR 0046) is not waited for: the release goes on
  beside it, as before.
- The acquisition reads the lease's epoch after the lock, so a lapse
  meanwhile refuses it, and another node that took the actor is read in the
  record. What the wait adds is an order that was possible already: a
  release that lands before the next acquisition begins.
- So the next hold takes the head to reach from the record, which the release
  wrote, and no longer from what this node kept of a release on its way
  ([ADR 0035](0035-a-recorded-head-on-hand-over.md), section 2). In an app
  whose records carry no head, the release would leave it none: there the node
  keeps the head of a dropped hold for 30 s, past the release, and the next
  acquisition on that node carries it as before. Another node's hold since
  retires it, as it did. The 30 s are a convenience, not a bound that safety
  rests on: after them the next hold has no head to reach, as after any
  hibernation in such an app.

`sim/tests/madsim_early_release.rs` asks for the actor at once after a hold
is given up, with releases that land, land late, lose their answer or meet
another node's hold, and lapses. On 200 seeds, 1,179 of 3,251 acquisitions
beside the release ended unsettled; 92 of 3,492 that waited did.

## Amendment of 2026-12-24: a restart after a complete stop waits for nothing

A node that is stopped cleanly and started again at once waited until its earlier lease's
last write was 15 s old. That was most of an ordinary restart or upgrade.

### What the 15 s protect after a clean stop

A `released` lease is written by the instance it names, over its own last write, after it
made itself invalid. So that process acknowledges nothing more, and no twin hides behind it: a
process that wrote the lease since would have made the release fail. But the lease does not say
that the process has **finished**:

- A clean stop ends at its limit. A step that runs past it may have an upload on the wire, and
  the DELETE of an old alarm entry or of a compacted object may be under way.
- `released` frees the records that name the instance 15 s after its last write. A new `live`
  body in its place frees **all of them at once, for every node** (`frees`). Without the wait,
  a successor could take an actor, restore it without that upload and acknowledge new writes,
  and only then would the upload land beside them. A DELETE could take what the successor just
  wrote. What [ADR 0007](0007-replication-protocol.md) says of a release holds for an actor that
  was released by itself, after its last upload ended; not for one that the node's lease frees.

### The mark of a complete stop

A stopping node says in its `released` lease that the stop was complete if nothing it runs can
write under the app's state (`state/<tenant>/<app>/`) any more. Two conditions, both needed:

1. **What the stop waits for has ended, within its limit:** no actor is resident and no step
   runs, every actor's release landed, the alarm entries' DELETEs and the ended entries are
   done, the pools are closed.
2. **The bucket client says the same.** Every request of an app's runtime goes through one
   wrapper (`counted_store`): histories, records, the alarm index, the actors' files, the data
   keys. So nobody has to remember a task that was started on the side. At the end of the stop
   it **first** refuses every new PUT, copy and DELETE but those of this node's own lease (a
   fence of a peer, or the removal of another's lease, is refused like the rest), and only
   **then** is asked. No request may be under way, a multipart upload being under way from its
   start to the answer of its complete or abort. And none may have ended without an answer (cut,
   timed out, a connection lost) in the last 40 s of the process's monotonic clock: as long as a
   removal and a restore wait for such a request (`LATE_REQUEST_MS`). The attempts below the
   client's own retries count too (`settle`): one without an answer may still land although it was
   sent again and that succeeded, over a key that is written in place. So does a 200 whose body
  names an error, as S3 may answer the completion of an upload, a copy or a DeleteObjects. A
  server embedded in another program that gives no record of the attempts never says the word.

What is outside the wrapper writes nothing under the app's state: presigned links are for
downloads only, a node that follows its app and its secrets only reads them (deploys, assets and
their collector write under `apps/`, from the command line), the check of the links writes under
`probe/`, and what a node does after its stop (metrics, traces) does not go to the bucket.

The word is `complete=<instance>`, among the heartbeat's words on the ninth line of the lease's
payload, where a reader skips what it does not know. The three lines a lease is judged by are as
before, so a node of 0.18 or 0.17 reads the same `released` lease. It counts only in a `released`
body, and only for the instance on that body's second line: a fence that carries the payload on
says nothing, and a successor writes a payload of its own.

One condition missing, and the lease is `released` without the word, as today. The word is
never written over a `fenced` lease. A node of an earlier version ignores it, and writes none.

**The rule at start.** Over a `released` body with the word, the first write waits until this
clock is past its `written_at` plus twice the skew (2 s), as over an operator's fence, so that
readers still order the two instances by date. That date is the last renewal's, up to 3 s before
the stop, so mostly nothing is left. **Without the word the 15 s stay:** a stop that was cut
short, and a node of 0.18 or before that is upgraded. The first upgrade to a version with this
rule waits as before.

- **Two processes started over one `released` lease** condition their first write on the same
  version. One lands. The other goes back to the check, finds a live lease and watches it for the
  15 s, as today.
- **A lease that the live nodes remove** meanwhile (a day after its release) is absent at the
  second read, or makes the first write fail. The check begins again over no object, with its
  whole wait.
- **Peers are unchanged:** a record that a `released` lease leaves behind is free after 15 s, or
  with the successor's first write. After a complete stop there is none.
- **The instance** is 64 random bits, drawn at each start and in no other way: without
  randomness a node does not start. A successor so never takes a word for its own.
- **What the successor deletes** does not rest on the wait: an owner's collection removes objects
  of earlier generations only once a snapshot of its own was acknowledged, which holds all they
  held, so also with a retention of 0.

### The data directory

The lease says nothing about the disk: a process that wrote `released` may still be ending. The
word covers what it runs. For the rest, a process takes a kernel lock on its app's part of the
data directory (`.locks/<tenant>/<app>`), before it reads or removes a local file and before its
first lease write, and never gives it back: the kernel does, when the process is gone. A successor
waits 5 s for it, then stops with a message that names the directory, as the witness store does
with its own. **The lock excludes; it never proves who owns an actor.** Where the file system has
no locks, that is said once, and **the node waits the 15 s**, whatever the lease says. Within one
process it excludes nothing: an app's runtime that is started again in place finds the lock its
own, and rests on the first condition, that no step runs. And NFS mounted with `nolock` grants it
to every machine.

### After a crash

The lease is still `live`, and the 15 s stay as they are, counted from the first read. Counting
them from the last write would let one machine's wall clock decide that a live twin has lapsed: a
clock 15 s ahead, as after a reboot before its time is set, would. It could be sound if the
bucket's own clock (the `Date` of its answers) agreed within the skew.

### Several apps

They already start side by side, and a second app whose components are in the cache costs 0.1 s.
But an app's check began only once its components were compiled, and the ports opened when the
last app had started.

- **The check's reads run beside the download and the compile.** The first lease write comes after
  both, so no node is seen live before it can serve. The first read is made before them, and the
  lease is read again after them: whoever wrote it meanwhile shows there, and the write is still
  conditional on the version read last. The wait counts **from the answer** to the first read:
  the question may hang for longer than a lease lasts, and then find one renewed just now.
- **An end seen later has a wait of its own.** Between those two reads the earlier process may
  renew its lease and stop, unseen. The wait that began with the first read is then over. The new
  one lasts until that process's last write is 15 s old, or is as short as after a complete stop
  if the lease says so, and never longer than 15 s from when the end was seen. Up to 0.18 the
  shorter of the two waits counted, which a renewal and a release between two reads, 1.5 s apart,
  could shorten in the same way.
- **A removal's mark that only the first read saw** makes the wait the longer one of a start
  after a removal, as one read later does.
- **The dates are the wall clock's, the waits are not.** A date becomes a wait once, the wall
  clock read before the one that nobody sets, so that a process that stands still between the
  two waits longer. A wall clock set back during the wait does not make it longer: as everywhere
  in this record, a clock is right within the skew allowed.
- **The ports open with the first app that is ready.** Another answers 503 until it is, as while
  its runtime restarts.

### What it gives

One node, a bucket 30 ms away, two cores of a busy machine; the second app has two Python
components of 19 MB
([`bench/results/2026-12-24-17d2f893-restart-one-node.csv`](../../bench/results/2026-12-24-17d2f893-restart-one-node.csv)):

| Stop to ready | 0.18.3 | This amendment |
| --- | --- | --- |
| One app | 19.6 s | 2.1 s |
| Two apps, components cached | 20.0 s | 2.1 s |
| Two apps, components compiled again | not run | 2.1 s for the first, 9.7 s for the other |
| Two apps, killed, components compiled again | not run | 15.9 s |

In a cluster of three with a bucket 90 ms away, the start takes 4.1 s and took 19.7 s
([benchmarks](../benchmarks.md#restarting-a-node-of-three)).

### Checked by

`sim/tests/madsim_restart_at_once.rs`: stops and starts of one id in a row, clocks up to twice
the skew apart, two starts over one lease, a lease removed while its successor starts, stops
without the word, uploads and DELETEs that land after `released`, first reads that hang before
the bucket looks or after, and a process that renews its lease and stops while another one, on a
directory of its own, compiles. Nothing a stopped process
sent lands after its successor's first write over the word. Caught: the word written with a
request under way, written after one was cut, or written whatever the stop did; a first write
that does not wait for the date; a wait counted from the question; and one that a later end only
shortens. On real nodes: `tests/cluster/restart_at_once.rs`, with a stop
whose upload hangs, which leaves no word. With the published binaries: 0.18.3 and 0.17.6 read the
lease as released, and a node of 0.18.3 stopped, this version started, waits as before.

## Amendment of 2026-12-25: a history clean-up does not count

A stop is complete although a clean-up of an actor's history still has DELETEs under way,
or had no answer to one. They take only objects below a snapshot. Every later owner starts
from that snapshot or a newer one, and writes under a higher generation. So nobody needs
such an object again, and nobody writes one of its name. Another node can take the actor
right after any stop, complete or not, so this is no new case. A restore of the whole app
does write such names again. It does not read the word of a complete stop, and waits for
late requests by itself. Any other write counts, the other DELETEs too.
