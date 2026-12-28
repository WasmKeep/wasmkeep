# 0020. One lease per node, not one per actor

- Status: accepted and built. **How it works now is in
  [Node leases and ownership records](../protocols/leases.md)**: the rules, the
  order of steps, the bytes, and each failure case with its test. This record
  keeps why it was decided, and what was measured then.
- Date: 2026-11-07
- Milestone: [M3](../../ROADMAP.md#m3-first-public-release)
- Amends: [ADR 0007](0007-replication-protocol.md),
  [0009](0009-alarms-in-a-cluster.md),
  [0012](0012-bucket-garbage-collection.md),
  [0014](0014-draining-a-node-and-moving-an-actor.md) and
  [0017](0017-moving-one-actor.md): ownership is a node lease plus an ownership
  record per actor.
- Amended by: [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md) (the
  records are under the app's root), [0024](0024-socket-home.md) (a sleep with
  open sockets keeps the record), [0034](0034-batched-plain-writes.md) (how a
  batched actor's hold ends), [0035](0035-a-recorded-head-on-hand-over.md) and
  [0046](0046-a-write-acknowledged-once-another-node-holds-it.md) (versions 2 and
  3 of the record), and [0054](0054-ownership-records-that-are-removed.md) (the
  records of ended actors are removed, and fenced leases too).

## Context

Before this record, every actor in memory held a lease of its own and renewed it
every 3.3 s with a conditional PUT.

In the 30-minute soak against R2
([benchmarks](../benchmarks.md#three-nodes-against-a-real-bucket)), Cloudflare
counted 47,083 PUTs
([requests](../../bench/results/2026-11-07-0f2986f-soak-r2-requests.csv)). About
23,000 of them were renewals of 60 busy actors: more than the 21,260 writes that
those actors made
([writes](../../bench/results/2026-11-07-0f2986f-soak-r2.csv)). The number of
renewals is derived: PUTs minus writes, snapshots, alarm entries and heartbeats.

On R2 and S3 every PUT is billed. So a cluster's bill grew with how long actors
stay in memory, not with what they do. On any store, 1,000 busy actors make about
300 renewals a second. A provider may throttle that, and each renewal is one more
chance of a stalled request on the path that keeps an actor owned.

Two things had to stay as they were:

- **One owner at a time** while clocks are within the allowed skew. An owner acts
  until `sent + ttl - safety` on its clock. Another node takes over only after
  `sent + ttl + grace` on its own. Validity comes only from writes that the bucket
  acknowledged.
- **A generation of its own for every hold.** Segment keys (ADR 0007), the tags of
  the alarm index (ADR 0009) and garbage collection (ADR 0012) rely on it.

Each node already wrote a heartbeat every 3 s, with its own time and a token
random per process.

## Decision

Validity moves from the actor to the node. The heartbeat becomes the **node
lease**, written conditionally. An actor's object becomes an **ownership record**,
written only when the actor changes hands. Only the renewals of actors disappear.
A hold still begins with an acquisition and ends with a release, and every hold
has a generation of its own.

Six parts were decided. Code and tests name them by these numbers:

| Part | Decision | Now in |
| --- | --- | --- |
| 1. The node lease | One conditional object per node, on a task of its own; a failed condition is read again before it counts as a loss | [Starting](../protocols/leases.md#starting-a-node), [renewing](../protocols/leases.md#renewing-the-lease) |
| 2. Fencing | A peer fences after a watch, and decides on one new read. A record is free only on the evidence of a lease read after it. A missing lease frees nothing. | [Fencing](../protocols/leases.md#fencing-a-node), [when a record is free](../protocols/leases.md#when-a-record-is-free) |
| <a id="3-the-ownership-record"></a>3. The ownership record | Acquired at generation + 1, released on the hold's own version; a lock per actor; unknown outcomes are resolved in the background | [Taking](../protocols/leases.md#taking-an-actor), [giving up](../protocols/leases.md#giving-an-actor-up), [finding the owner](../protocols/leases.md#finding-the-owner) |
| 4. A clean stop and a drain | Releases first, then the lease invalid here, then `released` | [Stopping](../protocols/leases.md#stopping-a-node) |
| 5. Timing | ttl 10 s, grace 5 s, safety 2 s, skew 1 s: the same as before | [Words and times](../protocols/leases.md#words-and-times), [renewing](../protocols/leases.md#renewing-the-lease) |
| 6. Upgrading from per-actor leases | One stop of the whole cluster, and a marker in each old lease. No version reads these markers now; `0.14` was the last that cleaned them ([ADR 0045](0045-the-generation-floor-of-a-restored-app.md)). | Nowhere: over |

## Later decisions

What each one changed is part of the page now. The date is the name that code and
tests use for it. The full texts are in Git, in this file at the tag `v0.19.0`.

| Date | Decision, and why | Now in |
| --- | --- | --- |
| 2026-11-14, section 1 | A hold dropped just after its lease ran out is released at once: safe, since the node stopped acting first | [Renewing](../protocols/leases.md#renewing-the-lease) |
| 2026-11-14, section 3 | The resolver waits 30 s for an unchanged record. It gave up at its first read, and a late write left the record naming a node that did not hold it. | [Taking](../protocols/leases.md#taking-an-actor) |
| 2026-11-14 | `nodes/` is listed every ten periods, not every period; a new node says hello | [Watching](../protocols/leases.md#watching-the-other-nodes) |
| 2026-11-20 | Reads of peers at once and bounded, and listings on a task of their own: one slow read ended the trust in healthy peers | [Watching](../protocols/leases.md#watching-the-other-nodes) |
| <a id="long-released-node-leases-cluster-forget"></a>2026-11-20, second part | `cluster forget` removes a released lease that no record names | [Removing](../protocols/leases.md#removing-old-leases) |
| 2026-11-23 | A copy of the lease that a restart replaced is not another process: one restart in 15 stopped itself | [Renewing](../protocols/leases.md#renewing-the-lease) |
| <a id="amendment-of-2026-11-24-lease-reads-and-the-upgrade-floor"></a><a id="nodes-of-080-beside-this-version"></a>2026-11-24, lease reads | A lease read to judge a record is never older than one read before. An old body freed a held record. | [Old answers](../protocols/leases.md#old-answers-from-the-bucket) |
| <a id="the-upgrade-floor-record"></a>2026-11-24, the floor | The app's upgrade floor, read twice at start | [The upgrade floor](../protocols/leases.md#the-upgrade-floor), [starting](../protocols/leases.md#starting-a-node) |
| <a id="amendment-of-2026-11-24-availability"></a>2026-11-24, availability | A body kept from before is no news; 32 reads at once; a node that is gone is forgotten | [Watching](../protocols/leases.md#watching-the-other-nodes), [failover](../failover-and-scaling.md) |
| <a id="amendment-of-2026-11-27-released-leases-removed-by-the-live-nodes"></a>2026-11-27 | The live nodes remove old leases, with a mark. Rejected on 2026-11-20, when there was no mark. | [Removing](../protocols/leases.md#removing-old-leases) |
| <a id="second-part-same-amendment-the-renewals-budget"></a>2026-11-27, second part | A renewal every 2 s: with 3 s, one timeout and one slow answer ran the lease out | [Renewing](../protocols/leases.md#renewing-the-lease) |
| <a id="amendment-of-2026-11-28-a-created-fence-dated-ahead"></a>2026-11-28 | A created fence is dated 40 s ahead: its create could land late, over a lease deleted since (#303) | [By an operator](../protocols/leases.md#by-an-operator) |
| <a id="amendment-of-2026-11-29-an-instance-is-never-live-after-its-own-end"></a>2026-11-29 | An instance never writes `live` after its own end (#354) | [The first write](../protocols/leases.md#the-first-write) |
| <a id="amendment-of-2026-11-30-gone-leases-kept-in-the-newest-reads"></a>2026-11-30 | A lease that is gone stays in the table of newest reads: dropped, an old body counted as a first read | [Old answers](../protocols/leases.md#old-answers-from-the-bucket) |
| <a id="amendment-of-2026-11-30-2-the-unpin-window-opens-only-on-a-continuous-run"></a>2026-11-30 (2) | The newest body is given up only after a run of old answers without a gap | [Old answers](../protocols/leases.md#old-answers-from-the-bucket) |
| <a id="amendment-of-2026-11-30-3-superseded-bodies-the-same-instances-end-a-monotonic-run"></a>2026-11-30 (3) | A replaced instance stays old whatever its dates; the end of an instance is ordered by date; the run is timed on a clock that nobody sets | [Old answers](../protocols/leases.md#old-answers-from-the-bucket) |
| <a id="amendment-of-2026-11-30-4-the-reader-narrowed-a-suspend-an-operators-clock-behind"></a>2026-11-30 (4) | The newest older body takes its place, not the last one read; a create is given up by the wall clock too; a warning for an operator's clock | [Old answers](../protocols/leases.md#old-answers-from-the-bucket), [by an operator](../protocols/leases.md#by-an-operator) |
| 2026-12-07 | A stop during the first lease write sees it through | [Stopping](../protocols/leases.md#stopping-a-node) |
| 2026-12-12 | The remover reads the records in pages (ADR 0054) | [Removing](../protocols/leases.md#removing-old-leases) |
| 2026-12-15 | A stopped runtime judges no successor (#642) | [Renewing](../protocols/leases.md#renewing-the-lease) |
| <a id="amendment-of-2026-12-18-peer-bodies-read-once-per-process"></a>2026-12-18 | One read of each peer for all apps of a process | [Several apps](../protocols/leases.md#several-apps-in-one-process) |
| 2026-12-23, twice | The read that routes waits a lease attempt, not 250 ms; an owner's answer keeps its name | [Finding the owner](../protocols/leases.md#finding-the-owner) |
| 2026-12-24, own release | An acquisition waits for this node's own release: 30 to 41 of 100 requests after a cut write got a `503` | [Giving up](../protocols/leases.md#giving-an-actor-up) |
| 2026-12-24, restart | After a complete stop a restart waits for nothing | [A complete stop](../protocols/leases.md#a-complete-stop), [starting](../protocols/leases.md#starting-a-node) |
| 2026-12-28 | A dead node is fenced when its lease and the grace end, not at the next round of reads. The rounds come every 3 s, and that wait gave nothing: the fence decides on a read of its own. | [Fencing](../protocols/leases.md#by-a-peer) |
| 2026-12-28, the steady clock | A node's own time runs on a clock that nobody sets too, and ends by the earlier one. Somebody who set the clock back while the bucket was away gave the node more than its 8 s, and another could take its actors meanwhile. The clock must go on while the machine sleeps, which Rust's `Instant` does not on Linux or macOS. | [The rule](../protocols/leases.md#the-rule-that-everything-serves), [which clock bounds what](../protocols/leases.md#which-clock-bounds-what) |
| 2026-12-28, clocks that are compared | Nothing told a node that its clock was wrong, and beyond safety plus grace two nodes could both be owner. Each now measures itself against the dates of the bucket's answers, says it in its heartbeat, and judges itself by the middle of all nodes. Not by the bucket alone: its clock may be the wrong one, and then every node would stop. Not by the others' dates alone: how long ago one was written cannot be told. A node beyond half of safety plus grace takes and fences nothing. It is not stopped, since what it holds is still safe there. | [A clock that is off](../protocols/leases.md#a-clock-that-is-off) |

## Alternatives

- **Longer leases per actor** (ttl 60 s): six times fewer renewals, and failovers
  six times slower. Rejected: failover time is a promise.
- **Ownership kept across a sleep:** saves a write on each sleep and wake-up. But a
  woken hold then shares its generation with the one before, which breaks the
  alarm fence and garbage collection. Drains and stops would have to hand over
  actors that are not in memory. Rejected: renewals are the cost that matters.
- **One object that lists every actor of a node:** one renewal per node, but a large
  object, rewritten every 3 s, that every acquisition on the node fights over.
- **Renewing only the actors that ran lately:** the busy ones, which cost most, still
  renew.

Rejected later:

- **A date in the ownership record,** of its holder's lease when it acquired. It would
  close the limit of a first read that is old. It is a change of format, and only a
  bucket that WasmKeep does not support needs it.
- **Trusting a body only if its instance matches the record's.** A body of another
  instance is the normal proof that a holder is gone. The actors of a restarted
  node could then never be freed.
- **Moving a created fence's date back** once its create is confirmed. A node that
  read the later date may be served it again, and it then frees a held record.
- **Readers that judge a created fence by the bucket's time.** Older nodes would go
  on judging by the date alone. Dating ahead changes only the writer.
- **A new instance inside a running process** after its own end. The instance is in
  the heartbeat, in the transport and in every hold. A mix of two would free the
  node's records at once. The next process is the new instance.
- **A shorter wait after a crash,** counted from the lease's own date. One wrong clock
  would then decide that a running process is gone. It could be sound with the
  bucket's own clock.

## Measured then

| What | Result |
| --- | --- |
| Per-actor leases, 12 hours on three VPS | 5,024,032 writes, none lost |
| Node leases, 12 hours on the same machines and bucket (build `82dab61`) | 3,659,687 writes and 35 kills; nothing lost or duplicated, every alarm fired |
| PUTs other than segments, per node and second | 0.80, before 3.1 to 7.4 |
| Failover, actor writable again | median 18.2 s, before 17.0 s; p99 24.4 s; worst 89.6 s, most of it one slow restore |
| Alternating blocks of 30 minutes, same night | Node leases made 27 % fewer writes than per-actor leases, and durable writes had a p99 about 1.7 times as high: a cost of that build, not of the bucket. Where it lies was left open. |

All are in [benchmarks](../benchmarks.md#three-nodes-against-a-real-bucket).

Later changes, each on its own:

| Change | Result |
| --- | --- |
| Fewer listings, three nodes | 0.033 LIST/s per node, before 0.33; GETs unchanged at 1.0 |
| One read per process, two apps on three processes | 2.0 GET/s, before 4.0 (by the model of [the requests at rest](../benchmarks.md#bucket-requests-at-rest)) |
| Restart after a complete stop, one app, bucket 30 ms away | 2.1 s, before 19.6 s ([file](../../bench/results/2026-12-24-17d2f893-restart-one-node.csv)) |
| The same in a cluster of three, bucket 90 ms away | 4.1 s, before 19.7 s ([benchmarks](../benchmarks.md#restarting-a-node-of-three)) |

## Consequences

- One lease covers every actor of a node. If the bucket cannot be reached from
  that node for longer than `ttl - safety`, it drops them all together. Before, the
  same outage dropped them one by one.
- A busy actor costs what it writes, and what its holds cost. How long it stays in
  memory costs nothing.
- A node writes its lease every 2 s and reads each peer every 3 s. The reads grow
  with the square of the number of nodes.
- An object under `nodes/` is state. A lease deleted by hand can strand actors, or
  worse.
- A node restarted under its id takes its actors back as they are next used.
- The change of format was one-way, and needed one stop of the whole cluster.
